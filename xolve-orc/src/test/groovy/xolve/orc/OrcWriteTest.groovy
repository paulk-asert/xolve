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
package xolve.orc

import org.apache.orc.OrcFile
import xolve.Query
import xolve.exec.CpuBackend
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.*
import static org.junit.jupiter.api.Assertions.*

/** Query.write as ORC: what a query writes, read back (by Xolve and by ORC's reader), is what it returns. */
class OrcWriteTest {
    @TempDir
    static Path dir
    static Path sales

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, 20_000, 2, 42, 256 * 1024)
    }

    static List<Map<String, Object>> rows(Query q) { q.execute(new CpuBackend()).rows }

    @Test
    void parquetInOrcOut() {
        def file = dir.resolve('sales.orc')
        def w = Query.parquet(sales).write(file, format: OrcFormat.INSTANCE, new CpuBackend())
        assertEquals(40_000, w.rows)
        assertEquals(rows(Query.parquet(sales)), rows(OrcFormat.query(file)))
        def reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(file.toUri()), OrcFile.readerOptions(OrcScan.CONF))
        assertEquals('struct<id:int,region:int,price:float,qty:float,tax:float,category:string,review:string>', reader.schema.toString())
        assertEquals('ZSTD', reader.compressionKind.name())
        assertEquals(40_000L, reader.numberOfRows)
        assertEquals([], Files.list(dir).withCloseable { st -> st.filter { it.fileName.toString().endsWith('.crc') || it.fileName.toString().endsWith('.inprogress') }.toList() })
    }

    @Test
    void aggregatesWithBigintCounts() {
        def q = { Query.parquet(sales).filter('qty != null').aggregate(['region'], sum('price'), count()) }
        def file = dir.resolve('by-region.orc')
        q().write(file, format: OrcFormat.INSTANCE, compression: 'snappy', new CpuBackend())
        assertEquals(rows(q()).toSet(), rows(OrcFormat.query(file)).toSet())
    }

    @Test
    void partFilesInADirectory() {
        def out = dir.resolve('orc-parts')
        def w = Query.parquet(sales).batchSize(4096).filter('price > 50').project(id: 'id', v: 'price * 2', category: 'category')
                .write(out, format: OrcFormat.INSTANCE, rowsPerFile: 8000, new CpuBackend())
        assertTrue(w.files.size() > 1)
        assertTrue(w.files.every { it.fileName.toString() ==~ /part-\d{5}-\d{5}\.orc/ }, "${w.files}")
        assertEquals(rows(Query.parquet(sales).filter('price > 50').project(id: 'id', v: 'price * 2', category: 'category')), rows(OrcFormat.query(out)))
    }

    @Test
    void orcOptionsAreChecked() {
        assertThrows(IllegalArgumentException) { Query.parquet(sales).write(dir.resolve('x.orc'), format: OrcFormat.INSTANCE, rowGroupBytes: 1, new CpuBackend()) }
    }
}
