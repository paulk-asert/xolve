/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package xolve.opendal

import xolve.Query
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.io.XolvePaths
import xolve.ops.ParquetScan
import xolve.sql.XolveSql
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/** Xolve over OpenDAL's memory and fs services: the same answers as from local files. */
class OpenDalTest {
    @TempDir
    static Path dir
    static Path tx, sales

    @BeforeAll
    static void data() {
        if (tx != null && Files.exists(tx)) return
        if (dir == null) dir = Files.createTempDirectory("xolve-opendal")
        tx = dir.resolve('tx')
        sales = dir.resolve('sales')
        TransactionData.write(tx, 20_000, 3, 5, 256 * 1024)   // several row groups a file
        SalesData.write(sales, 20_000, 2)
    }

    /** copies a local directory's files to a directory of another file system */
    static Path upload(Path local, Path remote) {
        Files.list(local).withCloseable { s -> s.toList() }.each { Path f -> Files.copy(f, remote.resolve(f.fileName.toString())) }
        remote
    }

    static List<Map<String, Object>> rows(Query q) { q.execute(new CpuBackend()).rows.sort { it.toString() } }

    static void sameAnswers(Path remoteTx, Path remoteSales) {
        def model = FraudModel.load()
        assert rows(model.byRegionQuery(remoteTx)) == rows(model.byRegionQuery(tx))
        def salesQuery = { Path p -> Query.parquet(p).filter('price > 20 && qty != null')
                .project(region: 'region', revenue: 'price * qty * (1 + tax)').aggregate(['region'], sum('revenue'), count()) }
        assert rows(salesQuery(remoteSales)) == rows(salesQuery(sales))
        // Xolve SQL, strings included
        String sql = "SELECT category, COUNT(*) AS n, SUM(price) AS s FROM sales WHERE qty > 10 GROUP BY category"
        def remote = new XolveSql().table('sales', remoteSales).execute(sql, new CpuBackend()).rows.sort { it.toString() }
        def local = new XolveSql().table('sales', sales).execute(sql, new CpuBackend()).rows.sort { it.toString() }
        assert remote == local
        // row groups for partitions, read through the store
        assert Query.parquet(remoteTx).files.collect { ParquetScan.rowGroupBytes(it).toList() } ==
                Query.parquet(tx).files.collect { ParquetScan.rowGroupBytes(it).toList() }
    }

    @Test
    void theMemoryServiceAsFiles() {
        Path root = XolvePaths.of('memory://test/')
        assert root.fileSystem.provider().scheme == 'memory'
        Path remoteTx = upload(tx, root.resolve('data/tx')), remoteSales = upload(sales, root.resolve('data/sales'))

        // the Path operations Xolve uses
        assert Files.isDirectory(remoteTx) && !Files.isDirectory(remoteTx.resolve('part-00000.parquet'))
        assert Files.list(remoteTx).withCloseable { it.toList() }.collect { it.fileName.toString() }.sort() ==
                Files.list(tx).withCloseable { it.toList() }.collect { it.fileName.toString() }.sort()
        assert Files.size(remoteTx.resolve('part-00000.parquet')) == Files.size(tx.resolve('part-00000.parquet'))
        assert XolvePaths.of(XolvePaths.string(remoteTx)) == remoteTx
        assert XolvePaths.string(remoteTx) == 'memory://test/data/tx'
        assert !Files.exists(remoteTx.resolve('nothing.parquet'))
        try {
            Files.size(remoteTx.resolve('nothing.parquet'))
            assert false
        } catch (NoSuchFileException expected) { }

        sameAnswers(remoteTx, remoteSales)

        // projection pushdown: two of seven columns cost far less than the files (with realistic
        // column chunks: small ones share 64 KB requests, which is the right trade on a store)
        def fs = (OpenDalFileSystem) remoteSales.fileSystem
        fs.bytesRead.set(0); fs.reads.set(0)
        Query.parquet(remoteSales).project(region: 'region', price: 'price').aggregate(['region'], sum('price')).execute(new CpuBackend())
        long files = Files.list(sales).withCloseable { it.toList() }.sum { Files.size(it) } as long
        assert fs.reads.get() > 0
        assert fs.bytesRead.get() < files / 2, "read ${fs.bytesRead.get()} of $files bytes"
    }

    @Test
    void theFsServiceOverALocalDirectory() {
        Path root = XolvePaths.of('opendalfs://' + dir.resolve('through-opendal').toAbsolutePath().toUri().rawPath)
        Files.createDirectories(dir.resolve('through-opendal'))
        Path remoteTx = upload(tx, root.resolve('tx')), remoteSales = upload(sales, root.resolve('sales'))
        assert Files.exists(dir.resolve('through-opendal/tx/part-00000.parquet')), 'written through OpenDAL to local disk'
        sameAnswers(remoteTx, remoteSales)
    }

    @Test
    void queryResultsWrittenToTheStore() {
        Path out = XolvePaths.of('memory://written/')
        def q = { Path p -> Query.parquet(p).filter('price > 100').project(id: 'id', revenue: 'price * qty', category: 'category') }
        // a directory of part files, written straight to the store (no local file)
        def w = q(sales).batchSize(4096).write(out.resolve('revenue'), rowsPerFile: 5000, new CpuBackend())
        assert w.files.size() > 1
        assert w.files.every { it.fileSystem.provider().scheme == 'memory' }
        assert rows(Query.parquet(out.resolve('revenue'))) == rows(q(sales))
        // and one file
        def file = out.resolve('all.parquet')
        q(sales).write(file, compression: 'zstd', new CpuBackend())
        assert rows(Query.parquet(file)) == rows(q(sales))
    }
}
