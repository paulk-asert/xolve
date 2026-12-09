package org.apache.xolve.wayang

import org.apache.wayang.basic.data.Record
import org.junit.jupiter.api.Test

class XolveWayangTest {
    @Test
    void aStageBecomesOneStatement() {
        def stage = new XolveStage(file: '/data/sales.parquet', columns: ['region', 'price', 'qty', 'tax'])
        stage.filters << 'price > 20 AND qty IS NOT NULL'
        stage.select = 'region, price * qty * (1 + tax) AS revenue, 1 AS n'
        stage.groupBy = 'region'
        stage.aggregates = 'SUM(revenue) AS revenue, SUM(n) AS n'
        assert stage.toSql() == 'SELECT region, SUM(revenue) AS revenue, SUM(n) AS n FROM (SELECT region, price * qty * (1 + tax) AS revenue, 1 AS n FROM t WHERE (price > 20 AND qty IS NOT NULL)) AS s GROUP BY region'
    }

    @Test
    void whatXolveCannotReadStaysElsewhere() {
        assert XolveStage.expression('price > 20 AND qty IS NOT NULL')
        assert !XolveStage.expression(null)                              // a Java lambda only
        assert !XolveStage.expression('price >')                         // not SQL
        assert XolveStage.selectList('region, price * qty AS revenue')
        assert XolveStage.aggregation('region', 'SUM(revenue) AS revenue')
        assert !XolveStage.aggregation(null, 'SUM(revenue) AS revenue')
    }

    @Test
    void wayangPlacesTheStageOnXolveAndTheResultsAgree() {
        String file = WayangComparison.data(300_000)
        def java = WayangComparison.run(file, true, false, 1)
        def xolve = WayangComparison.run(file, true, true, 1)
        assert !java.placement.contains('Xolve')
        assert xolve.placement.contains('XolveParquetSource@Xolve') && xolve.placement.contains('XolveReduceByOperator@Xolve')
        assert WayangComparison.compare(java.rows as List<Record>, xolve.rows as List<Record>).startsWith('same 8 groups')

        // a filter without SQL text: Wayang keeps it (and what follows it) on Java streams
        def partial = WayangComparison.run(file, false, true, 1)
        assert partial.placement.contains('JavaFilterOperator@Java Streams')
        assert WayangComparison.compare(java.rows as List<Record>, partial.rows as List<Record>).startsWith('same 8 groups')
    }

    @Test
    void sqlBecomesAWayangPlanThatAgreesWithXolveSql() {
        def sql = new org.apache.xolve.sql.XolveSql().table('sales', SqlOnWayang.file(300_000))
        def bridge = new SqlToWayang(sql)
        String query = 'SELECT region, SUM(price * qty) AS revenue, COUNT(qty) AS n, AVG(price) AS avg_price, MIN(tax) AS lo ' +
                'FROM sales WHERE price BETWEEN 10 AND 150 GROUP BY region'
        def java = SqlOnWayang.run(bridge, query, false, 1)
        def xolve = SqlOnWayang.run(bridge, query, true, 1)
        assert xolve.placement.contains('XolveReduceByOperator@Xolve') && xolve.placement.contains('JavaMapOperator@Java Streams')
        def direct = sql.execute(query, new org.apache.xolve.exec.CpuBackend()).rows
        assert SqlOnWayang.compare(java.rows as List<List>, xolve.rows as List<List>).startsWith('same 8 rows')
        assert SqlOnWayang.compare(java.rows as List<List>, direct).startsWith('same 8 rows')
    }
}
