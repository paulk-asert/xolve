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
package xolve.beam

import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.XolveSql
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

    /** what a Beam row has no type for here is left out of the table, not a reason to refuse it */
    @Test
    void aTableOfMoments(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) {
        def file = dir.resolve('moments.parquet')
        def id = new xolve.expr.Cast(new xolve.expr.Col('id'), 'long'), whole = { long v -> new xolve.expr.Lit(v, 'long') }
        def at = new xolve.expr.LongArith('+', new xolve.expr.LongArith('*', id, whole(600_000_001L)), whole(1_772_953_200_000_000L))
        xolve.Query.parquet(sales).filter('id < 20').project(id: 'id', at: new xolve.expr.Cast(at, 'instant')).write(file, new xolve.exec.CpuBackend())
        def moment = { int i -> java.time.Instant.parse('2026-03-08T07:00:00Z').plusNanos(i * 600_000_001_000L) }
        def provider = new XolveTableProvider().table('t', file.toString())
        assert provider.getTable('t').schema.fieldNames == ['id'] && moment(0) != null
        def r = BeamCheck.run { p -> p.apply(org.apache.beam.sdk.extensions.sql.SqlTransform.query('SELECT id FROM t WHERE id > 17').withDefaultTableProvider('xolve', provider)) }
        assert r.rows.collect { it as List }.toSorted { it[0] } == [[18], [19]]
    }

    @Test
    void beamSqlOverXolveTablesAgreesWithBeamsOwnParquetTables() {
        def engine = new XolveTableProvider().table('sales', sales.toString())
        def parquet = new org.apache.beam.sdk.extensions.sql.meta.store.InMemoryMetaStore()
        parquet.registerProvider(new org.apache.beam.sdk.extensions.sql.meta.provider.parquet.ParquetTableProvider())
        parquet.createTable(org.apache.beam.sdk.extensions.sql.meta.Table.builder().name('sales').type('parquet')
                .schema(engine.getTable('sales').schema).location(sales.toString() + '/*.parquet').build())
        BEAM_SQL.each { String sql ->
            XolveTableProvider.pushdowns.clear()
            def overXolve = BeamCheck.run { p -> p.apply(org.apache.beam.sdk.extensions.sql.SqlTransform.query(sql).withDefaultTableProvider('xolve', engine)) }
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
        def engine = new XolveTableProvider().table('sales', sales.toString())
        def parquet = new org.apache.beam.sdk.extensions.sql.meta.store.InMemoryMetaStore()
        parquet.registerProvider(new org.apache.beam.sdk.extensions.sql.meta.provider.parquet.ParquetTableProvider())
        parquet.createTable(org.apache.beam.sdk.extensions.sql.meta.Table.builder().name('sales').type('parquet')
                .schema(engine.getTable('sales').schema).location(sales.toString() + '/*.parquet').build())
        String sql = BEAM_SQL[0]
        def overXolve = BeamCheck.run(runner) { p -> p.apply(org.apache.beam.sdk.extensions.sql.SqlTransform.query(sql).withDefaultTableProvider('xolve', engine)) }
        def overBeam = BeamCheck.run(runner) { p -> p.apply(org.apache.beam.sdk.extensions.sql.SqlTransform.query(sql).withDefaultTableProvider('parquet', parquet)) }
        assert BeamCheck.compare(overBeam.rows as List<List>, overXolve.rows as List<List>).startsWith('same')
    }
}
