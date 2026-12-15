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
package xolve.datafusion

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.util.Text
import org.apache.datafusion.SessionContext
import xolve.Query
import xolve.exec.CpuBackend
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.util.function.Supplier

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * DataFusion's SQL over Xolve tables, against DataFusion reading the same Parquet files itself.
 */
class XolveDataFusionTest {
    // these check Xolve's tables themselves: every one Xolve's, whatever DataFusion could do alone (HandBackTest has that)
    @BeforeAll
    static void xolveTables() { XolveTables.handBack = false }

    @AfterAll
    static void asBefore() { XolveTables.handBack = true }

    @TempDir
    static Path dir
    static Path sales

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, 40_000, 2)
    }

    static List<List<Object>> run(SessionContext ctx, String sql) {
        new RootAllocator().withCloseable { alloc ->
            List<List<Object>> rows = []
            ctx.sql(sql).withCloseable { df ->
                df.collect(alloc).withCloseable { reader ->
                    while (reader.loadNextBatch()) {
                        def root = reader.vectorSchemaRoot
                        for (int r = 0; r < root.rowCount; r++) {
                            rows << root.fieldVectors.collect { v -> def o = v.getObject(r); o instanceof Text ? o.toString() : o }
                        }
                    }
                }
            }
            rows
        }
    }

    static void same(List<List<Object>> expected, List<List<Object>> actual, String what) {
        def key = { List r -> r.collect { it instanceof Number ? String.format('%.5g', ((Number) it).doubleValue()) : String.valueOf(it) }.join('|') }
        def e = expected.toSorted(key), a = actual.toSorted(key)
        assert a.size() == e.size() && a.size() > 0, "$what: ${a.size()} vs ${e.size()} rows"
        for (int r = 0; r < e.size(); r++) {
            for (int c = 0; c < e[r].size(); c++) {
                def x = e[r][c], y = a[r][c]
                if (x instanceof Float || x instanceof Double) assert Math.abs(((Number) x).doubleValue() - ((Number) y).doubleValue()) <= 1e-6 * Math.max(1d, Math.abs(((Number) x).doubleValue())), "$what row $r col $c: $y vs $x"
                else assert String.valueOf(y) == String.valueOf(x), "$what row $r col $c: $y vs $x"
            }
        }
    }

    @Test
    void dataFusionOverXolveScansAgreesWithDataFusionAlone() {
        new SessionContext().withCloseable { alone ->
            new SessionContext().withCloseable { overXolve ->
                alone.registerParquet('sales', sales.toString())
                XolveTables.registerParquet(overXolve, 'sales', sales, new CpuBackend())
                [
                    'SELECT region, COUNT(*) AS n, SUM(price) AS s, MAX(qty) AS hi FROM sales WHERE qty IS NOT NULL GROUP BY region',
                    // strings and LIKE: Xolve refuses them, DataFusion runs them over Xolve's scan
                    "SELECT category, COUNT(*) AS n, AVG(price) AS p FROM sales WHERE category LIKE 'g%' OR review IS NOT NULL GROUP BY category",
                    'SELECT id, upper(category) AS c, price * qty AS revenue FROM sales WHERE qty > 18 AND price > 195',
                ].each { String sql ->
                    XolveTables.scans.set(0)
                    same(run(alone, sql), run(overXolve, sql), sql)
                    assert XolveTables.scans.get() > 0, "$sql: Xolve wasn't scanned"
                }
            }
        }
    }

    @Test
    void aWholeXolveQueryJoinedInDataFusion() {
        new SessionContext().withCloseable { alone ->
            new SessionContext().withCloseable { overXolve ->
                alone.registerParquet('sales', sales.toString())
                // Xolve: filter, arithmetic and GROUP BY, fused; DataFusion: a join with a VALUES table
                XolveTables.register(overXolve, 'revenue', { ->
                    Query.parquet(sales).filter('price > 20 && qty != null')
                            .project(region: 'region', revenue: 'price * qty * (1 + tax)')
                            .aggregate(['region'], sum('revenue'), count())
                } as Supplier<Query>, new CpuBackend())
                String names = "(VALUES (0, 'north'), (1, 'south'), (2, 'east'), (3, 'west'), (4, 'up'), (5, 'down'), (6, 'in'), (7, 'out')) AS n(region, name)"
                def actual = run(overXolve, "SELECT n.name, r.sum_revenue, r.count FROM revenue r JOIN $names ON r.region = n.region")
                def expected = run(alone, "SELECT n.name, SUM(price * qty * (1 + tax)) AS sum_revenue, COUNT(*) AS count " +
                        "FROM sales s JOIN $names ON s.region = n.region WHERE price > 20 AND qty IS NOT NULL GROUP BY n.name")
                same(expected, actual, 'join')
            }
        }
    }

    /**
     * Filters pushed into Xolve against DataFusion alone, on data made to trip up float ordering:
     * NaN, -0.0 and +0.0, NULLs. DataFusion orders floats by IEEE total order (NaN above
     * everything, -0.0 below 0.0); Xolve compares per IEEE, so pushed float comparisons must be
     * supersets, and DataFusion's re-check must still produce exactly its own answer.
     */
    @Test
    void pushedFiltersAreSafeForNaNAndSignedZero() {
        Path file = dir.resolve('edge/edge.parquet')
        def schema = xolve.io.ParquetFiles.schema('''message t { required int32 id; optional float x; optional double y; optional int32 k; }''')
        def rnd = new Random(5)
        List<Object> specials = [Float.NaN, -0.0f, 0.0f, 1.0f, -1.0f, 2.5f, null, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY]
        def rows = (0..<5000).collect { int i ->
            [id: i, x: specials[rnd.nextInt(specials.size())] ?: (rnd.nextBoolean() ? null : rnd.nextFloat() * 4 - 2),
             y: rnd.nextInt(5) == 0 ? Double.NaN : rnd.nextInt(5) == 0 ? -0.0d : rnd.nextGaussian(),
             k: rnd.nextInt(6) == 0 ? null : rnd.nextInt(10) - 5] as Map<String, Object>
        }
        xolve.io.ParquetFiles.write(file, schema, rows.iterator())
        new SessionContext().withCloseable { alone ->
            new SessionContext().withCloseable { overXolve ->
                alone.registerParquet('t', file.toString())
                XolveTables.registerParquet(overXolve, 't', file.parent, new CpuBackend())
                [
                    'SELECT id FROM t WHERE x < 0.0', 'SELECT id FROM t WHERE x <= 0.0', 'SELECT id FROM t WHERE x >= 0.0',
                    'SELECT id FROM t WHERE x > 0.0', 'SELECT id FROM t WHERE x = 0.0', 'SELECT id FROM t WHERE x <> 0.0',
                    'SELECT id FROM t WHERE x > 1', 'SELECT id FROM t WHERE x < y', 'SELECT id FROM t WHERE y >= x AND k > 0',
                    'SELECT id FROM t WHERE x BETWEEN -1 AND 1', 'SELECT id FROM t WHERE x IN (0.0, 2.5, 1.0)',
                    'SELECT id FROM t WHERE NOT (k > 2) OR k IS NULL', 'SELECT id FROM t WHERE k NOT IN (1, 2, 3)',
                    'SELECT id FROM t WHERE x * 2 > y OR x IS NULL', "SELECT id FROM t WHERE x / 0 > 1 AND k BETWEEN -2 AND 2",
                ].each { String sql ->
                    XolveTables.pushed.clear()
                    [XolveTables.rowsOut]*.set(0)
                    def expected = run(alone, sql), actual = run(overXolve, sql)
                    assert actual.collect { it[0] }.sort() == expected.collect { it[0] }.sort(), "$sql: pushed ${XolveTables.pushed}"
                    assert XolveTables.pushed, "$sql: nothing pushed"
                    assert XolveTables.rowsOut.get() < 5000, "$sql: every row handed over"
                }
                // what isn't pushed is left to DataFusion, and still right
                XolveTables.pushed.clear()
                String sql = 'SELECT id FROM t WHERE sqrt(abs(x)) > 1'
                assert run(overXolve, sql).collect { it[0] }.sort() == run(alone, sql).collect { it[0] }.sort()
                assert !XolveTables.pushed
            }
        }
    }

    /** the widening matters: plain IEEE comparisons drop rows DataFusion's total order keeps */
    @Test
    void withoutTheWideningSomeAnswersWouldBeWrong() {
        pushedFiltersAreSafeForNaNAndSignedZero()          // writes the file (and passes, widened)
        Path file = dir.resolve('edge/edge.parquet')
        int wrong = 0
        DataFusionFilters.widen = false
        try {
            new SessionContext().withCloseable { alone ->
                new SessionContext().withCloseable { overXolve ->
                    alone.registerParquet('t', file.toString())
                    XolveTables.registerParquet(overXolve, 't', file.parent, new CpuBackend())
                    ['SELECT id FROM t WHERE x < 0.0', 'SELECT id FROM t WHERE x >= 0.0', 'SELECT id FROM t WHERE x <> 0.0',
                     'SELECT id FROM t WHERE x > 1', 'SELECT id FROM t WHERE x < y'].each { String sql ->
                        if (run(overXolve, sql).collect { it[0] }.sort() != run(alone, sql).collect { it[0] }.sort()) wrong++
                    }
                }
            }
        } finally {
            DataFusionFilters.widen = true
        }
        assert wrong > 0, 'plain IEEE filters gave DataFusion\'s answers: the test data no longer exercises total order'
    }
}
