package org.apache.xolve.beam

import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.io.SalesData
import org.apache.xolve.sql.XolveSql
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

class XolveBeamTest {
    @TempDir
    static Path dir
    static Path sales

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, 30_000, 4)
    }

    static final List<String> QUERIES = [
        'SELECT region, SUM(price * qty * (1 + tax)) AS revenue, COUNT(*) AS n, AVG(price) AS avg_price, MIN(qty) AS lo, MAX(price) AS hi ' +
                'FROM sales WHERE price > 20 AND qty IS NOT NULL GROUP BY region',
        'SELECT COUNT(*) AS n, COUNT(qty) AS nq, SUM(price) AS s, AVG(qty) AS a FROM sales WHERE tax > 0',
        'SELECT COUNT(*) AS n, SUM(price) AS s FROM sales WHERE price > 1000000',
        'SELECT category, region, COUNT(*) AS n FROM sales WHERE qty > 15 GROUP BY category, region',
        'SELECT id, category, price * qty AS revenue FROM sales WHERE qty > 18 AND price > 190',
    ]

    @Test
    void xolveInsideBeamAgreesWithXolveDirectly() {
        def direct = new XolveSql().table('sales', sales)
        QUERIES.each { String sql ->
            def read = XolveRead.query(sql).table('sales', sales.toString()).backend('cpu')
            def beam = BeamCheck.run { p -> p.apply(read) }
            def expected = direct.execute(sql, new CpuBackend()).rows
            assert expected.size() > 0
            def result = BeamCheck.compare(expected as List<List>, beam.rows as List<List>)
            assert result.startsWith('same'), "$sql\n  ${read.describe}\n  $result"
        }
    }

    static final List<String> BEAM_SQL = [
        'SELECT region, SUM(price * qty) AS revenue, COUNT(*) AS n, MAX(price) AS hi FROM sales WHERE price > 20 AND qty IS NOT NULL GROUP BY region',
        'SELECT id, price * qty AS revenue FROM sales WHERE qty > 18 AND price > 190',
        'SELECT category, COUNT(*) AS n FROM sales WHERE category <> \'toys\' AND tax > 0 GROUP BY category',
    ]

    @Test
    void beamSqlOverXolveTablesAgreesWithBeamsOwnParquetTables() {
        def xolve = new XolveTableProvider().table('sales', sales.toString())
        def parquet = new org.apache.beam.sdk.extensions.sql.meta.store.InMemoryMetaStore()
        parquet.registerProvider(new org.apache.beam.sdk.extensions.sql.meta.provider.parquet.ParquetTableProvider())
        parquet.createTable(org.apache.beam.sdk.extensions.sql.meta.Table.builder().name('sales').type('parquet')
                .schema(xolve.getTable('sales').schema).location(sales.toString() + '/*.parquet').build())
        BEAM_SQL.each { String sql ->
            XolveTableProvider.pushdowns.clear()
            def overXolve = BeamCheck.run { p -> p.apply(org.apache.beam.sdk.extensions.sql.SqlTransform.query(sql).withDefaultTableProvider('xolve', xolve)) }
            def pushed = new ArrayList<>(XolveTableProvider.pushdowns)
            def overBeam = BeamCheck.run { p -> p.apply(org.apache.beam.sdk.extensions.sql.SqlTransform.query(sql).withDefaultTableProvider('parquet', parquet)) }
            assert overBeam.rows.size() > 0
            def result = BeamCheck.compare(overBeam.rows as List<List>, overXolve.rows as List<List>)
            assert result.startsWith('same'), "$sql\n  $pushed\n  $result"
            assert pushed.any { it.startsWith('pushed into Xolve') }, "$sql: nothing pushed: $pushed"
        }
    }

    /** the same checks on Beam's Flink runner (an embedded Flink 2.2 cluster in this JVM) */
    @Test
    void onTheFlinkRunner() { onRunner('flink') }

    /** the same checks on Beam's Spark runner (Spark 4.0, local[4], in this JVM) */
    @Test
    void onTheSparkRunner() { onRunner('spark') }

    static void onRunner(String runner) {
        def direct = new XolveSql().table('sales', sales)
        [QUERIES[0], QUERIES[1], QUERIES[4]].each { String sql ->
            def read = XolveRead.query(sql).table('sales', sales.toString()).backend('cpu')
            def onRunner = BeamCheck.run(runner) { p -> p.apply(read) }
            def result = BeamCheck.compare(direct.execute(sql, new CpuBackend()).rows as List<List>, onRunner.rows as List<List>)
            assert result.startsWith('same'), "$runner runner: $sql\n  $result"
        }
        def xolve = new XolveTableProvider().table('sales', sales.toString())
        def parquet = new org.apache.beam.sdk.extensions.sql.meta.store.InMemoryMetaStore()
        parquet.registerProvider(new org.apache.beam.sdk.extensions.sql.meta.provider.parquet.ParquetTableProvider())
        parquet.createTable(org.apache.beam.sdk.extensions.sql.meta.Table.builder().name('sales').type('parquet')
                .schema(xolve.getTable('sales').schema).location(sales.toString() + '/*.parquet').build())
        String sql = BEAM_SQL[0]
        def overXolve = BeamCheck.run(runner) { p -> p.apply(org.apache.beam.sdk.extensions.sql.SqlTransform.query(sql).withDefaultTableProvider('xolve', xolve)) }
        def overBeam = BeamCheck.run(runner) { p -> p.apply(org.apache.beam.sdk.extensions.sql.SqlTransform.query(sql).withDefaultTableProvider('parquet', parquet)) }
        assert BeamCheck.compare(overBeam.rows as List<List>, overXolve.rows as List<List>).startsWith('same')
    }
}
