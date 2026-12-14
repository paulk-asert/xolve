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
package xolve

import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.io.LocalInputFile
import org.apache.parquet.schema.Type
import xolve.exec.CpuBackend
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.*
import static org.junit.jupiter.api.Assertions.*

/** Query.write: what a query writes, read back, is what the query returns. */
class WriteTest {
    @TempDir
    static Path dir
    static Path sales

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, 30_000, 2, 42, 256 * 1024)
    }

    static List<Map<String, Object>> rows(Query q) { q.execute(new CpuBackend()).rows }

    @Test
    void everyColumnRoundTrips() {
        def file = dir.resolve('copy.parquet')
        def w = Query.parquet(sales).write(file, new CpuBackend())
        assertEquals(60_000, w.rows)
        assertEquals([file], w.files)
        assertEquals(rows(Query.parquet(sales)), rows(Query.parquet(file)))
        assertFalse(Files.list(dir).withCloseable { it.anyMatch { it.fileName.toString().endsWith('.inprogress') } })
    }

    @Test
    void theSchemaKeepsTypesAndNullability() {
        def file = dir.resolve('schema.parquet')
        Query.parquet(sales).write(file, compression: 'zstd', new CpuBackend())
        def footer = ParquetFileReader.open(new LocalInputFile(file)).withCloseable { it.footer }
        def schema = footer.fileMetaData.schema
        assertEquals(['id', 'region', 'price', 'qty', 'tax', 'category', 'review'], schema.fields*.name)
        assertEquals(Type.Repetition.REQUIRED, schema.getType('price').repetition)
        assertEquals(Type.Repetition.OPTIONAL, schema.getType('qty').repetition)
        assertEquals('ZSTD', footer.blocks[0].columns[0].codec.name())
        assertEquals(60_000L, footer.blocks.sum { it.rowCount })
    }

    @Test
    void computedAndFilteredColumns() {
        def q = { Query.parquet(sales).filter('price > 100 && qty != null').project(id: 'id', revenue: 'price * qty * (1 + tax)', category: 'category') }
        def file = dir.resolve('revenue.parquet')
        def w = q().write(file, new CpuBackend())
        def expected = rows(q())
        assertEquals(expected.size(), w.rows)
        assertEquals(expected, rows(Query.parquet(file)))
    }

    @Test
    void aggregatesWithBigintCounts() {
        def q = { Query.parquet(sales).aggregate(['region'], sum('price'), count(), max('qty')) }
        def file = dir.resolve('by-region.parquet')
        q().write(file, new CpuBackend())
        assertEquals(rows(q()).toSet(), rows(Query.parquet(file)).toSet())
    }

    @Test
    void aDirectoryOfPartFiles() {
        def out = dir.resolve('parts')
        Files.createDirectories(out)
        Files.write(out.resolve('part-00099.parquet'), [1, 2, 3] as byte[])   // a stale file, replaced
        def w = Query.parquet(sales).batchSize(4096).write(out, rowsPerFile: 10_000, new CpuBackend())
        assertEquals(60_000, w.rows)
        assertEquals(w.files.size(), Files.list(out).withCloseable { it.count() })
        assertTrue(w.files.size() >= 5, "${w.files}")
        assertEquals(rows(Query.parquet(sales)), rows(Query.parquet(out)))
    }

    @Test
    void parallelWritersKeepTheQueryOrder() {
        def out = dir.resolve('parallel')
        def q = { Query.parquet(sales).filter('qty != null').project(id: 'id', v: 'price * qty', review: 'review') }
        def w = q().write(out, parallel: 4, new CpuBackend())
        assertEquals(4, w.files.size())
        assertTrue(w.files.every { it.fileName.toString() ==~ /part-\d{5}-\d{5}\.parquet/ }, "${w.files}")
        assertEquals(rows(q()), rows(Query.parquet(out)))
        // a GROUP BY is not split: one writer, whole groups
        assertEquals(1, Query.parquet(sales).aggregate(['region'], count()).write(dir.resolve('grouped'), parallel: 4, new CpuBackend()).files.size())
    }

    @Test
    void joinedRowsWithStrings() {
        def regions = dir.resolve('regions.parquet')
        def names = (0..<8).collect { [region: it, name: "region $it".toString()] }
        JoinTest.write(regions, 'message regions { required int32 region; required binary name (UTF8); }', names)
        def q = { Query.parquet(sales).filter('price > 150').join(Query.parquet(regions), on: 'region').project(id: 'id', name: 'name') }
        def file = dir.resolve('joined.parquet')
        q().write(file, new CpuBackend())
        def back = rows(Query.parquet(file))
        assertEquals(rows(q()), back)
        assertTrue(back.every { it.name.startsWith('region ') })
    }

    @Test
    void noRowsStillWritesTheSchema() {
        def file = dir.resolve('empty.parquet')
        def w = Query.parquet(sales).filter('price < 0').project(id: 'id', price: 'price').write(file, new CpuBackend())
        assertEquals(0, w.rows)
        assertTrue(Files.exists(file))
        def footer = ParquetFileReader.open(new LocalInputFile(file)).withCloseable { it.footer }
        assertEquals(['id', 'price'], footer.fileMetaData.schema.fields*.name)
    }

    @Test
    void unknownOptionsAreRefused() {
        def e = assertThrows(IllegalArgumentException) { Query.parquet(sales).write(dir.resolve('x.parquet'), compresion: 'zstd', new CpuBackend()) }
        assertTrue(e.message.contains('compresion'), e.message)
        assertThrows(IllegalArgumentException) { Query.parquet(sales).write(dir.resolve('y.parquet'), rowsPerFile: 10, new CpuBackend()) }
    }
}
