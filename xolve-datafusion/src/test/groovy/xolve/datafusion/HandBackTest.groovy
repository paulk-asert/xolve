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

import org.apache.datafusion.SessionContext
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.codegen.GeneratedKernel
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.io.SalesData

import java.nio.file.Path
import java.util.function.Supplier

import static xolve.ops.HashAggregate.avg
import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.max
import static xolve.ops.HashAggregate.min
import static xolve.ops.HashAggregate.stddev
import static xolve.ops.HashAggregate.sum

/**
 * Tables DataFusion is given back: where nothing would run on the device, DataFusion reads the files itself and runs
 * the query as a view, with the answers Xolve gives; where something would, or DataFusion has no SQL for part of the
 * query, Xolve keeps it, and says why.
 */
class HandBackTest {
    @TempDir
    static Path dir
    static Path sales

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, 40_000, 2)
    }

    @BeforeEach
    void handingBack() {
        XolveTables.handBack = true
        XolveTables.decisions.clear()
        XolveTables.scans.set(0)
    }

    /** a device for the kernels worth it, as TornadoVM's is, without one: they run on the CPU */
    static final Backend DEVICE = new CpuBackend() {
        String getName() { 'device' }
        Backend.Placement place(GeneratedKernel kernel) { kernel.costPerRow >= 40 ? Backend.Placement.DEVICE : Backend.Placement.CPU }
    }

    static List<List<Object>> xolve(Query q) { q.execute(new CpuBackend()).rows.collect { it.values().toList() } }

    @Test
    void aPlainScanIsDataFusionsOwn() {
        new SessionContext().withCloseable { alone ->
            new SessionContext().withCloseable { ctx ->
                alone.registerParquet('sales', sales.toString())
                XolveTables.registerParquet(ctx, 'sales', sales, new CpuBackend())
                assert XolveTables.decisions.sales.startsWith('DataFusion: nothing would run on the device')
                ['SELECT region, COUNT(*) AS n, SUM(price) AS s FROM sales WHERE qty IS NOT NULL GROUP BY region',
                 "SELECT upper(category) AS c, COUNT(*) AS n FROM sales WHERE category LIKE 'g%' GROUP BY upper(category)"].each { String sql ->
                    XolveDataFusionTest.same(XolveDataFusionTest.run(alone, sql), XolveDataFusionTest.run(ctx, sql), sql)
                }
                assert XolveTables.scans.get() == 0, 'Xolve was scanned'
            }
        }
    }

    @Test
    void aWholeQueryBecomesAViewWithXolvesAnswers() {
        Map<String, Supplier<Query>> queries = [
                revenue: { -> Query.parquet(sales).filter('price > 20 && qty != null')
                        .project(region: 'region', revenue: 'price * qty * (1 + tax)').aggregate(['region'], sum('revenue'), count()) },
                // quotients (by zero, NULL in both), functions, a filter on a computed column
                ratios : { -> Query.parquet(sales).project(region: 'region', r: 'sqrt(price) / qty', z: 'price / (qty - qty)', t: 'tanh(tax * 4) + abs(price - 100)')
                        .filter('t > 20').aggregate(['region'], sum('r'), avg('t'), min('t'), max('t'), count('r'), count('z')) },
                // a global aggregate, NOT and OR
                overall: { -> Query.parquet(sales).filter('!(qty > 15) || price < 10').aggregate([], avg('price'), max('qty'), count()) },
        ] as Map<String, Supplier<Query>>
        new SessionContext().withCloseable { ctx ->
            queries.each { String name, Supplier<Query> q ->
                XolveTables.register(ctx, name, q, new CpuBackend())
                assert XolveTables.decisions[name].startsWith('DataFusion:'), XolveTables.decisions[name]
                XolveDataFusionTest.same(xolve(q.get()), XolveDataFusionTest.run(ctx, "SELECT * FROM \"$name\""), name)
            }
            assert XolveTables.scans.get() == 0, 'Xolve was scanned'
        }
    }

    @Test
    void xolveKeepsWorkForTheDevice() {
        new SessionContext().withCloseable { ctx ->
            def heavy = { -> Query.parquet(sales).filter('qty != null')
                    .project(region: 'region', v: 'sin(price + 1) * cos(qty + 1) + sqrt(price * qty) + exp(tax) * ln(price + 1)')
                    .aggregate(['region'], sum('v'), count()) } as Supplier<Query>
            XolveTables.register(ctx, 'heavy', heavy, DEVICE)
            assert XolveTables.decisions.heavy.startsWith('Xolve: ') && XolveTables.decisions.heavy.contains('on the device'), XolveTables.decisions.heavy
            // the cheap one isn't worth the device: DataFusion's
            XolveTables.register(ctx, 'cheap', { -> Query.parquet(sales).filter('qty > 5').aggregate(['region'], sum('price')) } as Supplier<Query>, DEVICE)
            assert XolveTables.decisions.cheap.startsWith('DataFusion:'), XolveTables.decisions.cheap
            XolveDataFusionTest.same(xolve(heavy.get()), XolveDataFusionTest.run(ctx, 'SELECT * FROM heavy'), 'heavy')
            assert XolveTables.scans.get() > 0, "the heavy one wasn't Xolve's"
        }
    }

    @Test
    void xolveKeepsWhatDataFusionHasNoSqlFor() {
        new SessionContext().withCloseable { ctx ->
            def rounded = { -> Query.parquet(sales).project(region: 'region', p: 'round(price, 1)').aggregate(['region'], sum('p')) } as Supplier<Query>
            def spread = { -> Query.parquet(sales).aggregate(['region'], stddev('price')) } as Supplier<Query>
            def oneOfTwo = { -> Query.parquet(Query.parquet(sales).files[0]) } as Supplier<Query>   // one file of the two: DataFusion reads that file
            XolveTables.register(ctx, 'rounded', rounded, new CpuBackend())
            XolveTables.register(ctx, 'spread', spread, new CpuBackend())
            XolveTables.register(ctx, 'first', oneOfTwo, new CpuBackend())
            assert XolveTables.decisions.rounded == 'Xolve: nothing on the device, but DataFusion has no SQL here for the function ROUND'
            assert XolveTables.decisions.spread == 'Xolve: nothing on the device, but DataFusion has no SQL here for the aggregate STDDEV_SAMP'
            assert XolveTables.decisions.first.startsWith('DataFusion:')
            XolveDataFusionTest.same(xolve(rounded.get()), XolveDataFusionTest.run(ctx, 'SELECT * FROM rounded'), 'rounded')
            XolveDataFusionTest.same(xolve(spread.get()), XolveDataFusionTest.run(ctx, 'SELECT * FROM spread'), 'spread')
            assert XolveDataFusionTest.run(ctx, 'SELECT COUNT(*) FROM first')[0][0] > 0
        }
    }

    @Test
    void offEveryTableIsXolves() {
        XolveTables.handBack = false
        try {
            new SessionContext().withCloseable { ctx ->
                XolveTables.registerParquet(ctx, 'sales', sales, new CpuBackend())
                assert XolveTables.decisions.sales == 'Xolve: as asked (XolveTables.handBack is off)'
                XolveDataFusionTest.run(ctx, 'SELECT COUNT(*) FROM sales')
                assert XolveTables.scans.get() > 0
            }
        } finally {
            XolveTables.handBack = true
        }
    }
}
