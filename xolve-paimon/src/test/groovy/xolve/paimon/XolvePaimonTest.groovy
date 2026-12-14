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
package xolve.paimon

import org.apache.paimon.catalog.Catalog
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.data.InternalRow
import org.apache.paimon.schema.SchemaChange
import org.apache.paimon.table.Table
import org.apache.paimon.types.DataTypes
import xolve.exec.CpuBackend
import xolve.expr.ExprParser
import xolve.sql.RexToXolve
import xolve.sql.XolveSql
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum
import static org.junit.jupiter.api.Assertions.assertThrows

/** Xolve over Paimon tables, against Paimon's own reader. */
class XolvePaimonTest {
    @TempDir static Path dir
    static Catalog catalog
    static Table sales

    @BeforeAll
    static void create() {
        catalog = PaimonSales.catalog(dir.resolve('warehouse').toString())
        sales = PaimonSales.appendTable(catalog, 'sales', 20_000)
    }

    /** the rows as Paimon's own reader returns them */
    static List<Map<String, Object>> paimonRows(Table t) {
        def read = t.newReadBuilder()
        List<Map<String, Object>> rows = []
        def names = t.rowType().fieldNames
        def getters = t.rowType().fields.withIndex().collect { f, int i -> InternalRow.createFieldGetter(f.type(), i) }
        read.newRead().createReader(read.newScan().plan()).forEachRemaining { InternalRow r ->
            Map<String, Object> m = [:]
            names.eachWithIndex { String n, int i -> def v = getters[i].getFieldOrNull(r); m[n] = v instanceof org.apache.paimon.data.BinaryString ? v.toString() : v }
            rows << m
        }
        rows
    }

    static void close(double a, double b) { assert Math.abs(a - b) <= 1e-6 * Math.max(1d, Math.abs(b)), "$a vs $b" }

    @Test
    void prunesPartitionsAndAgreesWithPaimon() {
        def paimon = XolvePaimon.load(catalog, PaimonSales.DATABASE, 'sales')
        def planned = paimon.plan(ExprParser.parse('region == 3 && price > 20'))
        assert planned.total == 16 && planned.files.size() == 2      // region 3's file from each commit
        def result = paimon.query('region == 3 && price > 20').aggregate([], count(), sum('price')).execute(new CpuBackend()).rows
        def expected = paimonRows(sales).findAll { it.region == 3 && (float) it.price > 20f }
        assert result[0].count == expected.size()
        close(result[0].sum_price as double, expected.sum { it.price as double } as double)
    }

    @Test
    void sqlOverPaimonPrunesFromWhere() {
        def sql = new XolveSql().table('sales', XolvePaimon.load(catalog, PaimonSales.DATABASE, 'sales').sqlTable())
        def text = 'SELECT region, COUNT(*) AS n, SUM(price) AS s FROM sales WHERE region IN (2, 5) AND qty IS NOT NULL GROUP BY region'
        assert sql.plan(text).describe[0].contains('4 of 16 data file(s)'), sql.plan(text).explain()
        def rows = sql.execute(text, new CpuBackend()).rows.sort { it[0] }
        def expected = paimonRows(sales).findAll { it.region in [2, 5] && it.qty != null }.groupBy { it.region }.sort()
        assert rows*.get(0) == expected.keySet().toList()
        rows.each { r ->
            def group = expected[r[0]]
            assert r[1] == group.size()
            close(r[2] as double, group.sum { it.price as double } as double)
        }
    }

    @Test
    void timeTravelReadsAnOlderSnapshot() {
        def paimon = XolvePaimon.load(catalog, PaimonSales.DATABASE, 'sales')
        assert paimon.plan(null, 1L).files.size() == 8
        def n = { Long snapshot -> paimon.query(null, snapshot).aggregate([], count()).execute(new CpuBackend()).rows[0].count }
        assert n(1L) == 20_000 && n(null) == 40_000
    }

    @Test
    void aKeyedTableIsReadOnceFullyCompacted() {
        def keyed = PaimonSales.keyedTable(catalog, 'orders', 10_000)
        def e = assertThrows(RexToXolve.Refused) { new XolvePaimon(keyed).plan() }
        assert e.message.contains('needs a merge on read') && e.message.contains('orders$ro'), e.message

        keyed = PaimonSales.fullyCompact(catalog, keyed)
        def paimon = new XolvePaimon(keyed)
        assert paimon.plan().files.size() == 4                       // one sorted run per bucket
        def result = paimon.query('qty != null').aggregate([], count(), sum('price')).execute(new CpuBackend()).rows[0]
        def expected = paimonRows(keyed).findAll { it.qty != null }
        assert expected.size() < 10_000                               // the updates replaced rows, not added them
        assert result.count == expected.size()
        close(result.sum_price as double, expected.sum { it.price as double } as double)
    }

    @Test
    void theReadOptimizedViewReadsTheCompactedRowsAfterLaterUpdates() {
        def keyed = PaimonSales.fullyCompact(catalog, PaimonSales.keyedTable(catalog, 'accounts', 6_000))
        def compacted = paimonRows(keyed)
        PaimonSales.write(keyed, xolve.io.SalesData.rows(600, 99, 0))     // updates since the compaction
        assertThrows(RexToXolve.Refused) { XolvePaimon.load(catalog, PaimonSales.DATABASE, 'accounts').plan() }
        // the read-optimized view: only the compacted files, so the rows as of the compaction
        def ro = XolvePaimon.load(catalog, PaimonSales.DATABASE, 'accounts$ro')
        def result = ro.query('qty != null').aggregate([], count(), sum('price')).execute(new CpuBackend()).rows[0]
        def expected = compacted.findAll { it.qty != null }
        assert result.count == expected.size()
        close(result.sum_price as double, expected.sum { it.price as double } as double)
        assert paimonRows(ro.table).size() == compacted.size()
    }

    /** the second commit's updates left the old rows in their files, deleted by position: in both of Paimon's bitmap formats */
    @Test
    void rowsDeletedByDeletionVectorsAreLeftOut() {
        ['false', 'true'].each { String bitmap64 ->
            def keyed = PaimonSales.keyedTable(catalog, "orders_dv_$bitmap64", 5_000, ['deletion-vectors.enabled': 'true', 'deletion-vectors.bitmap64': bitmap64])
            def paimon = new XolvePaimon(keyed)
            def planned = paimon.plan()
            assert planned.deletes && planned.toString().contains('with deleted rows'), planned.toString()
            int vectored = planned.files.sum { Path f -> planned.format.deletedRows(f)?.cardinality() ?: 0 } as int
            assert vectored > 0
            same(keyed)
            // and through SQL, pruned or not, at every snapshot
            def sql = new XolveSql().table('t', paimon.sqlTable())
            def expected = paimonRows(keyed)
            [['', { true }], [' WHERE price > 100 AND region = 3', { Map r -> r.price > 100f && r.region == 3 }]].each { where, Closure keep ->
                def rows = sql.execute("SELECT region, COUNT(*), SUM(price) FROM t$where GROUP BY region".toString(), new CpuBackend()).rows
                def want = expected.findAll(keep).groupBy { it.region }
                assert rows*.get(0) as Set == want.keySet()
                rows.each { assert it[1] == want[it[0]].size(); close(it[2] as double, want[it[0]].sum { r -> r.price as double } as double) }
            }
            (1L..((org.apache.paimon.table.FileStoreTable) keyed).latestSnapshot().get().id()).each { long id ->
                def then = paimonRows(keyed.copy(['scan.snapshot-id': "$id".toString()]))
                def n = then ? paimon.query(null, id).aggregate([], count()).execute(new CpuBackend()).rows[0].count : 0
                assert n == then.size()
            }
        }
    }

    @Test
    void aTableChangedSinceItWasPlannedIsNotReadWithTheOldDeletes() {
        def keyed = PaimonSales.keyedTable(catalog, 'orders_dv_later', 4_000, ['deletion-vectors.enabled': 'true'])
        def sql = new XolveSql().table('t', new XolvePaimon(keyed).sqlTable())
        def text = 'SELECT COUNT(*) FROM t WHERE price > 0'
        assert sql.execute(text, new CpuBackend()).rows[0][0] == 4_000
        PaimonSales.write(keyed, xolve.io.SalesData.rows(40, 99, 0))
        def e = assertThrows(IllegalStateException) { sql.execute(text, new CpuBackend()) }
        assert e.message.contains('load the table again'), e.message
        assert new XolveSql().table('t', new XolvePaimon(keyed).sqlTable()).execute(text, new CpuBackend()).rows[0][0] == 4_000
    }

    static Object plain(Object v) { v instanceof CharSequence || v instanceof org.apache.arrow.vector.util.Text ? v.toString() : v }

    /** every cell as Paimon's own reader gives it */
    static void same(Table t) {
        def expected = paimonRows(t).sort { it.id }
        def actual = new XolvePaimon(t).query().execute(new CpuBackend()).rows.collect { Map r -> r.collectEntries { k, v -> [k, plain(v)] } }.sort { it.id }
        assert expected && actual.size() == expected.size()
        expected.eachWithIndex { e, int i -> assert actual[i] == e }
    }

    static Table alter(Table t, SchemaChange... changes) {
        def id = Identifier.create(PaimonSales.DATABASE, t.name())
        catalog.alterTable(id, changes.toList(), false)
        catalog.getTable(id)
    }

    @Test
    void columnsAreReadByFieldIdAfterTheSchemaChanges() {
        def t = PaimonSales.appendTable(catalog, 'evolving', 2_000, 1)
        same(t)
        t = alter(t, SchemaChange.renameColumn('qty', 'quantity'))
        same(t)
        // the dropped column's values must not come back under its name
        t = alter(t, SchemaChange.dropColumn('quantity'))
        t = alter(t, SchemaChange.addColumn('quantity', DataTypes.FLOAT()))
        assert paimonRows(t).every { it.quantity == null }
        same(t)
        // two columns swap names, and two are widened
        t = alter(t, SchemaChange.renameColumn('price', 'p'))
        t = alter(t, SchemaChange.renameColumn('tax', 'price'))
        t = alter(t, SchemaChange.renameColumn('p', 'tax'))
        t = alter(t, SchemaChange.updateColumnType('tax', DataTypes.DOUBLE().notNull()), SchemaChange.updateColumnType('id', DataTypes.BIGINT().notNull()))
        same(t)
        def rows = new XolveSql().table('t', new XolvePaimon(t).sqlTable())
                .execute('SELECT COUNT(*), SUM(tax) FROM t WHERE tax > 20.5 AND quantity IS NULL', new CpuBackend()).rows[0]
        def expected = paimonRows(t).findAll { it.tax > 20.5d }
        assert rows[0] == expected.size()
        close(rows[1] as double, expected.sum { it.tax } as double)
        // id was an INT when the first files were written, and is a BIGINT to kernels in all of them
        def ids = paimonRows(t)*.id
        assert new XolveSql().table('t', new XolvePaimon(t).sqlTable()).execute('SELECT COUNT(*), SUM(id * 2 - 1) FROM t WHERE id >= 100 AND id + 1 < 900', new CpuBackend()).rows ==
                [[ids.count { it >= 100 && it + 1 < 900 } as long, ids.findAll { it >= 100 && it + 1 < 900 }.sum { it * 2 - 1 } as long]]
    }

    /** TIMESTAMP(3) is milliseconds in Paimon's files, TIMESTAMP(6) microseconds */
    @Test
    void timestamps() {
        def id = Identifier.create(PaimonSales.DATABASE, 'times')
        def builder = org.apache.paimon.schema.Schema.newBuilder().column('id', DataTypes.INT().notNull()).column('ms', DataTypes.TIMESTAMP(3)).column('us', DataTypes.TIMESTAMP(6)).option('file.format', 'parquet')
        catalog.createTable(id, builder.build(), false)
        def t = catalog.getTable(id)
        def start = java.time.LocalDateTime.of(2026, 1, 1, 0, 0)
        2.times { int c ->
            def write = t.newBatchWriteBuilder(), w = write.newWrite()
            (0..<1_000).each { int i ->
                int n = c * 1_000 + i
                def at = { long micros -> n % 7 == 0 ? null : org.apache.paimon.data.Timestamp.fromLocalDateTime(start.plusNanos(micros * 1_000L)) }
                w.write(org.apache.paimon.data.GenericRow.of(n, at(n * 60_123_000L), at(n * 60_123_457L)))
            }
            def messages = w.prepareCommit()
            write.newCommit().withCloseable { it.commit(messages) }
            w.close()
        }
        t = catalog.getTable(id)
        def rows = paimonRows(t).collect { r -> r.collectEntries { k, v -> [k, v instanceof org.apache.paimon.data.Timestamp ? v.toLocalDateTime() : v] } }.sort { it.id }
        assert new XolvePaimon(t).query().execute(new CpuBackend()).rows.sort { it.id } == rows
        ['ms', 'us'].each { String c ->
            def table = new XolvePaimon(t).sqlTable()
            def result = new XolveSql().table('t', table).execute("SELECT COUNT(*), MIN($c) FROM t WHERE $c >= TIMESTAMP '2026-01-01 20:00:00'".toString(), new CpuBackend())
            def want = rows.findAll { it[c] != null && it[c] >= start.plusHours(20) }
            assert result.rows == [[want.size() as long, want*.get(c).min()]]
            if (c == 'us') {                                       // pruned by Paimon's statistics
                assert table.filesFor(ExprParser.parse("us >= timestamp('2026-01-01 20:00:00')")).size() == 1
                assert table.filesFor(ExprParser.parse("trunc(us, 'hour') == timestamp('2026-01-01 20:00:00')")).size() == 1
                assert table.filesFor(ExprParser.parse('year(us) < 2026')).size() == 0
            }
        }
    }

    /** TIMESTAMP WITH LOCAL TIME ZONE: a moment */
    @Test
    void moments() {
        def id = Identifier.create(PaimonSales.DATABASE, 'moments')
        def builder = org.apache.paimon.schema.Schema.newBuilder().column('id', DataTypes.INT().notNull()).column('ms', DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)).column('us', DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)).option('file.format', 'parquet')
        catalog.createTable(id, builder.build(), false)
        def t = catalog.getTable(id), start = java.time.Instant.parse('2026-03-07T00:00:00Z')
        2.times { int c ->
            def write = t.newBatchWriteBuilder(), w = write.newWrite()
            (0..<1_000).each { int i ->
                int n = c * 1_000 + i
                def at = { long micros -> n % 7 == 0 ? null : org.apache.paimon.data.Timestamp.fromInstant(start.plusNanos(micros * 1_000L)) }
                w.write(org.apache.paimon.data.GenericRow.of(n, at(n * 60_123_000L), at(n * 60_123_457L)))
            }
            def messages = w.prepareCommit()
            write.newCommit().withCloseable { it.commit(messages) }
            w.close()
        }
        t = catalog.getTable(id)
        def rows = paimonRows(t).collect { r -> r.collectEntries { k, v -> [k, v instanceof org.apache.paimon.data.Timestamp ? v.toInstant() : v] } }.sort { it.id }
        assert new XolvePaimon(t).query().execute(new CpuBackend()).rows.sort { it.id } == rows
        def zone = java.time.ZoneId.of('America/New_York'), cut = java.time.LocalDateTime.of(2026, 3, 8, 3, 30).atZone(zone).toInstant()
        def sql = new XolveSql().timeZone(zone).table('t', new XolvePaimon(t).sqlTable())
        ['ms', 'us'].each { String c ->
            def want = rows.findAll { it[c] != null && it[c] >= cut }
            assert sql.execute("SELECT COUNT(*), MIN($c) FROM t WHERE $c >= TIMESTAMP '2026-03-08 03:30:00'".toString(), new CpuBackend()).rows == [[want.size() as long, want*.get(c).min().atZone(zone).toOffsetDateTime()]]
        }
        assert sql.explain("SELECT id FROM t WHERE us >= TIMESTAMP '2026-03-08 03:30:00'").contains('1 of 2')
    }

    @Test
    void decimals() {
        def id = Identifier.create(PaimonSales.DATABASE, 'money')
        def builder = org.apache.paimon.schema.Schema.newBuilder().column('id', DataTypes.INT().notNull()).column('a', DataTypes.DECIMAL(7, 2)).column('b', DataTypes.DECIMAL(16, 4)).column('c', DataTypes.DECIMAL(38, 3)).option('file.format', 'parquet')
        catalog.createTable(id, builder.build(), false)
        def t = catalog.getTable(id)
        def of = { int n -> n % 7 == 0 ? [id: n, a: null, b: null, c: null] : [id: n, a: BigDecimal.valueOf(n * 13L - 5_000, 2), b: BigDecimal.valueOf(n * 1_234_567L, 4), c: BigDecimal.valueOf(-n * 987_654_321_987L, 3)] }
        2.times { int f ->
            def write = t.newBatchWriteBuilder(), w = write.newWrite()
            (0..<1_000).each { int i ->
                def row = of(f * 1_000 + i)
                w.write(org.apache.paimon.data.GenericRow.of(row.id, *[[row.a, 7, 2], [row.b, 16, 4], [row.c, 38, 3]].collect { v, p, s -> v == null ? null : org.apache.paimon.data.Decimal.fromBigDecimal(v, p, s) }))
            }
            def messages = w.prepareCommit()
            write.newCommit().withCloseable { it.commit(messages) }
            w.close()
        }
        def table = new XolvePaimon(catalog.getTable(id)).sqlTable()
        def sql = new XolveSql().table('t', table)
        def rows = (0..<2_000).collect { of(it) }
        assert sql.execute('SELECT id, a, b, c FROM t', new CpuBackend()).rows.toSorted { it[0] } == rows.collect { [it.id, it.a?.doubleValue(), it.b?.doubleValue(), it.c?.doubleValue()] }
        [['a > 100.005', 1, { it.a != null && it.a > 100.005G }], ['b < 120000.5', 1, { it.b != null && it.b < 120000.5G }], ['c = -1975308643.974', 1, { it.c == -1975308643.974G }], ['a > 99999999.5', 0, { false }]].each { String where, int files, Closure keep ->
            assert sql.execute("SELECT id FROM t WHERE $where".toString(), new CpuBackend()).rows*.get(0).toSorted() == rows.findAll(keep)*.id, where
            if (files == 1) assert sql.explain("SELECT id FROM t WHERE $where".toString()) =~ /1 of 2/, sql.explain("SELECT id FROM t WHERE $where".toString())
        }
    }

    @Test
    void aTypeChangeThatIsntAWideningIsRefused() {
        def t = PaimonSales.appendTable(catalog, 'retyped', 1_000, 1)
        t = alter(t, SchemaChange.updateColumnType('tax', DataTypes.STRING().notNull()))
        def e = assertThrows(RexToXolve.Refused) { new XolvePaimon(t).plan() }
        assert e.message.contains("'tax'") && e.message.contains('in the table but'), e.message
    }

    @Test
    void aNarrowedStringIsRefusedAndAWidenedOneRead() {
        def t = PaimonSales.appendTable(catalog, 'narrowed', 200, 1)
        t = alter(t, SchemaChange.updateColumnType('category', DataTypes.VARCHAR(2).notNull()))
        assert paimonRows(t).every { it.category.size() == 2 }
        ['narrowed', 'narrowed$ro'].each { String name ->
            def e = assertThrows(RexToXolve.Refused) { XolvePaimon.load(catalog, PaimonSales.DATABASE, name).plan() }
            assert e.message.contains("'category' was narrowed to VARCHAR(2)"), e.message
        }
        // and back: every file's values fit again, whatever came between
        same(alter(t, SchemaChange.updateColumnType('category', DataTypes.STRING().notNull())))
        t = alter(PaimonSales.appendTable(catalog, 'limited', 200, 1), SchemaChange.addColumn('note', DataTypes.VARCHAR(5)))
        same(t)
        same(alter(t, SchemaChange.updateColumnType('note', DataTypes.VARCHAR(9))))
    }

    @Test
    void aFileWithoutFieldIdsIsReadByNameOnlyInItsOwnSchema() {
        def t = PaimonSales.appendTable(catalog, 'noids', 1_000, 1)
        def expected = new XolvePaimon(t).query().aggregate([], count(), sum('price')).execute(new CpuBackend()).rows
        // the same rows in the same files, as a writer that gives columns no ids would have left them
        new XolvePaimon(t).plan().files.eachWithIndex { Path f, int i ->
            def copy = xolve.Query.parquet(f).write(dir.resolve("noids-${i}.parquet"), new CpuBackend()).files[0]
            java.nio.file.Files.move(copy, f, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
        }
        def actual = new XolvePaimon(t).query().aggregate([], count(), sum('price')).execute(new CpuBackend()).rows
        assert actual[0].count == expected[0].count
        close(actual[0].sum_price as double, expected[0].sum_price as double)
        t = alter(t, SchemaChange.renameColumn('qty', 'quantity'))
        def e = assertThrows(RexToXolve.Refused) { new XolvePaimon(t).plan() }
        assert e.message.contains('no field ids') && e.message.contains('older schema'), e.message
    }
}
