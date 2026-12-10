package org.apache.xolve.paimon

import org.apache.paimon.catalog.Catalog
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.data.InternalRow
import org.apache.paimon.schema.SchemaChange
import org.apache.paimon.table.Table
import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.expr.ExprParser
import org.apache.xolve.sql.RexToXolve
import org.apache.xolve.sql.XolveSql
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static org.apache.xolve.ops.HashAggregate.count
import static org.apache.xolve.ops.HashAggregate.sum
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
        PaimonSales.write(keyed, org.apache.xolve.io.SalesData.rows(600, 99, 0))     // updates since the compaction
        assertThrows(RexToXolve.Refused) { XolvePaimon.load(catalog, PaimonSales.DATABASE, 'accounts').plan() }
        // the read-optimized view: only the compacted files, so the rows as of the compaction
        def ro = XolvePaimon.load(catalog, PaimonSales.DATABASE, 'accounts$ro')
        def result = ro.query('qty != null').aggregate([], count(), sum('price')).execute(new CpuBackend()).rows[0]
        def expected = compacted.findAll { it.qty != null }
        assert result.count == expected.size()
        close(result.sum_price as double, expected.sum { it.price as double } as double)
        assert paimonRows(ro.table).size() == compacted.size()
    }

    @Test
    void deletionVectorsAreRefused() {
        def keyed = PaimonSales.keyedTable(catalog, 'orders_dv', 5_000, ['deletion-vectors.enabled': 'true'])
        def e = assertThrows(RexToXolve.Refused) { new XolvePaimon(keyed).plan() }
        assert e.message.contains('deletion vectors'), e.message
    }

    @Test
    void renamedColumnsAreRefused() {
        def t = PaimonSales.appendTable(catalog, 'renamed', 2_000, 1)
        catalog.alterTable(Identifier.create(PaimonSales.DATABASE, 'renamed'), SchemaChange.renameColumn('qty', 'quantity'), false)
        def e = assertThrows(RexToXolve.Refused) { XolvePaimon.load(catalog, PaimonSales.DATABASE, 'renamed').plan() }
        assert e.message.contains('quantity') && e.message.contains('field id'), e.message
    }
}
