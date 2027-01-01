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
package xolve.hardwood

import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.exec.CpuBackend
import xolve.io.SalesData

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/** Parquet through Hardwood, when asked for: the same rows as Xolve's own scan reads and parquet-java's writer writes. */
class HardwoodTest {
    @TempDir
    static Path dir
    static Path sales

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, 40_000, 3, 42, 256 * 1024)          // several row groups a file
    }

    static List<Map<String, Object>> rows(Query q) { q.execute(new CpuBackend()).rows.sort { it.toString() } }

    @Test
    void readsWhatXolveReads() {
        assert HardwoodFormat.INSTANCE.unitBytes(sales.resolve('part-00000.parquet')).length > 3
        assert rows(HardwoodFormat.query(sales)) == rows(Query.parquet(sales))
        [{ Query q -> q.filter("price > 50 && category == 'books'").project(id: 'id', v: 'price * qty', review: 'review') },
         { Query q -> q.filter('qty != null').aggregate(['region'], count(), sum('tax', 'tax')) },
         { Query q -> q.project(id: 'id') }].each { Closure<Query> of ->
            def want = rows(of(Query.parquet(sales))), got = rows(of(HardwoodFormat.query(sales)))
            assert got.size() == want.size()
            want.eachWithIndex { Map w, int i -> w.each { k, v -> assert v instanceof Float || v instanceof Double ? Math.abs(v - got[i][k]) <= 1e-4 * Math.abs(v) : got[i][k] == v } }
        }
        // split by row groups, as parallel readers and writers split it: every row once
        def parts = HardwoodFormat.query(sales).partitions(5)
        assert parts.size() == 5
        assert parts.collectMany { it.execute(new CpuBackend()).rows*.id }.sort() == (0..<120_000).toList()
    }

    @Test
    void writesWhatXolveReads() {
        def want = rows(Query.parquet(sales))
        ['snappy', 'zstd', 'gzip', 'uncompressed'].each { String codec ->
            def out = dir.resolve("out-$codec")
            def done = Query.parquet(sales).write(out, format: HardwoodFormat.INSTANCE, compression: codec, parallel: 3)
            assert done.rows == 120_000
            assert rows(Query.parquet(out)) == want, codec          // by Xolve's scan and parquet-java's footers
            assert rows(HardwoodFormat.query(out)) == want, codec
        }
        // only the rows a filter keeps, and a computed column
        def q = { Query from -> from.filter('region == 3 && qty != null').project(id: 'id', total: 'price * qty', category: 'category', review: 'review') }
        def some = dir.resolve('some')
        q(Query.parquet(sales)).write(some, format: HardwoodFormat.INSTANCE, parallel: 1)
        assert rows(Query.parquet(some)) == rows(q(Query.parquet(sales)))
    }

    private static String by(Path dir) {
        def f = java.nio.file.Files.list(dir).withCloseable { it.filter { it.toString().endsWith('.parquet') }.findFirst().get() }
        HardwoodScan.open(f).withCloseable { it.fileMetaData.createdBy() }
    }

    private static void with(String parquet, Closure work) {
        String before = System.getProperty('xolve.parquet')
        if (parquet == null) System.clearProperty('xolve.parquet') else System.setProperty('xolve.parquet', parquet)
        try {
            work()
        } finally {
            if (before == null) System.clearProperty('xolve.parquet') else System.setProperty('xolve.parquet', before)
        }
    }

    /** a string's value is tested, and grouped by, once a distinct string: by the codes the scan gives beside it */
    @Test
    void stringsByTheirDictionaries() {
        [{ Query q -> q.aggregate(['category'], count(), sum('price', 'price')) },
         { Query q -> q.filter("category == 'books' || review != null").project(id: 'id', category: 'category', review: 'review') },
         { Query q -> q.filter("category != 'toys' && region == 2").aggregate(['category', 'region'], count()) }].each { Closure<Query> of ->
            def want = rows(of(Query.parquet(sales))), got = rows(of(HardwoodFormat.query(sales)))
            assert got.size() == want.size() && got.size() > 3
            want.eachWithIndex { Map w, int i -> w.each { k, v -> assert v instanceof Float || v instanceof Double ? Math.abs(v - got[i][k]) <= 1e-4 * Math.abs(v) : got[i][k] == v } }
        }
        def profile = HardwoodFormat.query(sales).filter("category == 'books'").aggregate([], count()).execute(new CpuBackend()).profile.join('\n')
        assert profile.contains('HardwoodScan') && profile =~ /by code/, profile
    }

    @Test
    void rowGroupsAFilterRulesOutAreNotRead() {
        def q = { Query from -> from.filter('id >= 41000 && id < 43000').project(id: 'id', price: 'price') }
        def result = q(HardwoodFormat.query(sales)).execute(new CpuBackend())
        assert result.rows*.id.sort() == (41000..<43000).toList()
        assert result.profile.join('\n') =~ /row group\(s\) pruned by statistics/, result.profile.join('\n')
        // and an INT key's range is known from the footers, as Xolve's scan knows it
        new org.apache.arrow.memory.RootAllocator().withCloseable { a ->
            new HardwoodScan(xolve.ops.ParquetScan.list(sales), null, a).withCloseable { assert it.intRange('region') == [0, 7] as int[] }
        }
    }

    /** with the module there, files are read and written by Hardwood, unless the process says not */
    @Test
    void theProcessChooses() {
        def scanOf = { Query q -> q.filter('price > 100').aggregate(['region'], count()).execute(new CpuBackend()).profile.join('\n') }
        def want = rows(Query.parquet(sales))
        with(null) {
            assert scanOf(Query.parquet(sales)).contains('HardwoodScan')
            Query.parquet(sales).write(dir.resolve('w1'), parallel: 2)
            assert by(dir.resolve('w1')).toLowerCase().contains('hardwood')
            // what Hardwood's writer here doesn't do is parquet-java's
            Query.parquet(sales).write(dir.resolve('w2'), dictionary: false, parallel: 2)
            assert by(dir.resolve('w2')).contains('parquet-mr')
            assert rows(Query.parquet(dir.resolve('w1'))) == want && rows(Query.parquet(dir.resolve('w2'))) == want
        }
        with('hardwood') {
            assert scanOf(Query.parquet(sales)).contains('HardwoodScan')
            assert rows(Query.parquet(sales)) == want
            def sql = new xolve.sql.XolveSql().table('sales', new xolve.sql.ParquetTable(sales))
            def plan = sql.execute("SELECT category, COUNT(*) FROM sales WHERE price > 100 GROUP BY category", new CpuBackend())
            assert plan.profile.join('\n').contains('HardwoodScan')
            assert plan.rows.sort() == want.findAll { it.price > 100f }.groupBy { it.category }.collect { k, v -> [k, (long) v.size()] }.sort()
        }
        with('xolve') {
            assert scanOf(Query.parquet(sales)).contains('ParquetScan')
            Query.parquet(sales).write(dir.resolve('w3'), parallel: 2)
            assert by(dir.resolve('w3')).contains('parquet-mr')
        }
        with('other') {
            assert org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException) { Query.parquet(sales).execute(new CpuBackend()) }.message.contains('xolve-hardwood')
        }
    }

    /** one table of a SQL session by Hardwood, whatever the process says */
    @Test
    void aSqlTableByHardwood() {
        with('xolve') {
            def sql = new xolve.sql.XolveSql().table('sales', new HardwoodTable(sales)).table('plain', new xolve.sql.ParquetTable(sales))
            def q = { String t -> sql.execute("SELECT region, COUNT(*), MAX(id) FROM $t WHERE category = 'music' AND qty IS NOT NULL GROUP BY region".toString(), new CpuBackend()) }
            assert q('sales').profile.join('\n').contains('HardwoodScan') && q('plain').profile.join('\n').contains('ParquetScan')
            assert q('sales').rows.sort() == q('plain').rows.sort() && q('sales').rows.size() == 8
        }
    }

    /** Hardwood's files as parquet-java's own column readers decode them, not Xolve's page decoder */
    @Test
    void parquetJavaReadsWhatHardwoodWrites() {
        def out = dir.resolve('for-parquet-java')
        Query.parquet(sales).write(out, format: HardwoodFormat.INSTANCE, compression: 'zstd', parallel: 2)
        long ids = 0, rows = 0, reviews = 0
        new org.apache.arrow.memory.RootAllocator().withCloseable { a ->
            def scan = new xolve.ops.ParquetScan(xolve.ops.ParquetScan.list(out), null, a)
            scan.fastDecoder = false
            scan.withCloseable {
                def b
                while ((b = scan.next()) != null) {
                    rows += b.rowCount
                    b.rowCount.times { int r -> ids += ((org.apache.arrow.vector.IntVector) b.vector('id')).get(r); if (!b.vector('review').isNull(r)) reviews++ }
                }
            }
        }
        def want = Query.parquet(sales).execute(new CpuBackend()).rows
        assert rows == 120_000 && ids == (want.sum(0L) { (long) it.id } as long) && reviews == want.count { it.review != null }
    }
}
