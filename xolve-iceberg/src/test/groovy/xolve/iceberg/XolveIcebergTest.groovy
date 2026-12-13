package xolve.iceberg

import org.apache.iceberg.PartitionKey
import org.apache.iceberg.Table
import org.apache.iceberg.data.IcebergGenerics
import org.apache.iceberg.deletes.PositionDelete
import org.apache.iceberg.parquet.Parquet
import xolve.exec.CpuBackend
import xolve.sql.RexToXolve
import xolve.sql.XolveSql
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * Xolve over an Iceberg table (format v2, partitioned by region, two snapshots) against Iceberg's
 * own generic reader: the expected answers are computed from the records Iceberg reads.
 */
class XolveIcebergTest {
    @TempDir
    static Path dir
    static String location
    static Table table

    @BeforeAll
    static void create() {
        location = dir.resolve('sales').toString()
        table = SalesTable.create(location, 20_000, 2)
    }

    /** every row as Iceberg's own reader sees it, at a snapshot (or the current one) */
    static List<Map<String, Object>> icebergRows(Table t, Long snapshotId = null) {
        def read = IcebergGenerics.read(t)
        if (snapshotId != null) read = read.useSnapshot(snapshotId)
        read.build().withCloseable { rows -> rows.collect { r -> SalesTable.SCHEMA.columns().collectEntries { f -> [f.name(), r.getField(f.name())] } } }
    }

    static void close(double a, double b) { assert Math.abs(a - b) <= 1e-6 * Math.max(1d, Math.abs(b)), "$a vs $b" }

    @Test
    void prunesPartitionsAndAgreesWithIceberg() {
        def iceberg = XolveIceberg.load(location)
        def planned = iceberg.plan(xolve.expr.ExprParser.parse('region == 3 && price > 20'))
        assert planned.total == 16 && planned.files.size() == 2      // region 3's file in each snapshot
        def result = iceberg.query('region == 3 && price > 20')
                .project(region: 'region', revenue: 'price * qty').aggregate(['region'], sum('revenue'), count())
                .execute(new CpuBackend()).rows
        def expected = icebergRows(table).findAll { it.region == 3 && (float) it.price > 20f }
        assert result.size() == 1 && result[0].count == expected.size()
        close((double) result[0].sum_revenue, expected.sum(0d) { it.qty == null ? 0d : (double) ((float) it.price * (float) it.qty) } as double)
    }

    @Test
    void sqlOverIcebergPrunesFromWhere() {
        def sql = new XolveSql().table('sales', XolveIceberg.load(location).sqlTable())
        def text = 'SELECT region, COUNT(*) AS n, SUM(price) AS s FROM sales WHERE region IN (2, 5) AND qty IS NOT NULL GROUP BY region'
        def plan = sql.plan(text)
        assert plan.describe[0].contains('4 of 16 data file(s)'), plan.explain()
        def rows = sql.execute(text, new CpuBackend()).rows.sort { it[0] }
        def expected = icebergRows(table).findAll { it.region in [2, 5] && it.qty != null }.groupBy { it.region }.sort()
        assert rows*.get(0) == expected.keySet().toList()
        rows.each { r ->
            def group = expected[r[0]]
            assert r[1] == group.size()
            close((double) r[2], group.sum(0d) { (double) (float) it.price } as double)
        }
    }

    @Test
    void timeTravelReadsAnOlderSnapshot() {
        def iceberg = XolveIceberg.load(location)
        long first = table.history()[0].snapshotId()
        assert iceberg.plan(null, first).files.size() == 8
        def count = { Long snapshot -> iceberg.query(null, snapshot).aggregate([], count()).execute(new CpuBackend()).rows[0].count }
        assert count(first) == icebergRows(table, first).size() && count(first) == 20_000
        assert count(null) == 40_000
    }

    @Test
    void rowLevelDeletesAreRefused() {
        def t = SalesTable.create(dir.resolve('with-deletes').toString(), 2_000, 1)
        def file = t.currentSnapshot().addedDataFiles(t.io()).iterator().next()
        def key = new PartitionKey(SalesTable.SPEC, SalesTable.SCHEMA)
        key.set(0, file.partition().get(0, Integer))
        def writer = Parquet.writeDeletes(t.io().newOutputFile("${t.location()}/data/deletes-${UUID.randomUUID()}.parquet"))
                .withSpec(SalesTable.SPEC).withPartition(key).overwrite().buildPositionWriter()
        writer.write(PositionDelete.create().set(file.location(), 0L))
        writer.close()
        t.newRowDelta().addDeletes(writer.toDeleteFile()).commit()
        try {
            XolveIceberg.load(t.location()).plan()
            assert false, 'not refused'
        } catch (RexToXolve.Refused e) {
            assert e.message.contains('delete file')
        }
    }

    @Test
    void renamedColumnsAreReadByFieldId() {
        def t = SalesTable.create(dir.resolve('renamed').toString(), 2_000, 1)
        t.updateSchema().renameColumn('qty', 'quantity').commit()
        def got = XolveIceberg.load(t.location()).query('quantity >= 0').aggregate([], count(), sum('quantity')).execute(new CpuBackend()).rows[0]
        def expected = IcebergGenerics.read(t).build().withCloseable { rows -> rows.collect { it.getField('quantity') }.findAll { it != null } }
        assert expected && got.count == expected.size()
        close((double) got.sum_quantity, expected.sum(0d) { (double) (float) it } as double)
    }
}
