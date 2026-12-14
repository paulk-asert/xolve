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
package xolve.wayang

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
        def engine = WayangComparison.run(file, true, true, 1)
        assert !java.placement.contains('Xolve')
        assert engine.placement.contains('XolveParquetSource@Xolve') && engine.placement.contains('XolveReduceByOperator@Xolve')
        assert WayangComparison.compare(java.rows as List<Record>, engine.rows as List<Record>).startsWith('same 8 groups')

        // a filter without SQL text: Wayang keeps it (and what follows it) on Java streams
        def partial = WayangComparison.run(file, false, true, 1)
        assert partial.placement.contains('JavaFilterOperator@Java Streams')
        assert WayangComparison.compare(java.rows as List<Record>, partial.rows as List<Record>).startsWith('same 8 groups')
    }

    @Test
    void aDecimalIsRefusedOnlyIfItIsRead(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) {
        def file = dir.resolve('d.parquet')
        def type = org.apache.parquet.schema.MessageTypeParser.parseMessageType('message m { required int32 id; required int32 price (DECIMAL(7,2)); required float q; }')
        def factory = new org.apache.parquet.example.data.simple.SimpleGroupFactory(type)
        org.apache.parquet.hadoop.example.ExampleParquetWriter.builder(new org.apache.parquet.io.LocalOutputFile(file)).withConf(new org.apache.parquet.conf.PlainParquetConfiguration()).withType(type).build().withCloseable { w ->
            (0..<20).each { int i -> w.write(factory.newGroup().append('id', i % 4).append('price', i * 100).append('q', (float) i)) }
        }
        def bridge = new SqlToWayang(new xolve.sql.XolveSql().table('t', file))
        ['SELECT id, SUM(price) FROM t GROUP BY id', 'SELECT id FROM t WHERE price > 3', 'SELECT * FROM t'].each { String q ->
            def e = org.junit.jupiter.api.Assertions.assertThrows(xolve.sql.RexToXolve.Refused, { bridge.translate(q, []) }, q)
            assert e.message.contains('price is a DECIMAL')
        }
        assert SqlOnWayang.run(bridge, 'SELECT id, SUM(q) AS s FROM t WHERE q > 3 GROUP BY id', false, 1).rows.collect { it as List }.toSorted { it[0] } == [[0, 40.0d], [1, 44.0d], [2, 48.0d], [3, 52.0d]]
    }

    @Test
    void sqlBecomesAWayangPlanThatAgreesWithXolveSql() {
        def sql = new xolve.sql.XolveSql().table('sales', SqlOnWayang.file(300_000))
        def bridge = new SqlToWayang(sql)
        String query = 'SELECT region, SUM(price * qty) AS revenue, COUNT(qty) AS n, AVG(price) AS avg_price, MIN(tax) AS lo ' +
                'FROM sales WHERE price BETWEEN 10 AND 150 GROUP BY region'
        def java = SqlOnWayang.run(bridge, query, false, 1)
        def engine = SqlOnWayang.run(bridge, query, true, 1)
        assert engine.placement.contains('XolveReduceByOperator@Xolve') && engine.placement.contains('JavaMapOperator@Java Streams')
        def direct = sql.execute(query, new xolve.exec.CpuBackend()).rows
        assert SqlOnWayang.compare(java.rows as List<List>, engine.rows as List<List>).startsWith('same 8 rows')
        assert SqlOnWayang.compare(java.rows as List<List>, direct).startsWith('same 8 rows')
    }
}
