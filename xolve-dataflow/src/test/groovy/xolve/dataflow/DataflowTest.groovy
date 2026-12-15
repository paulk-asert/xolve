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
package xolve.dataflow

import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.Result
import xolve.exec.CpuBackend
import xolve.io.SalesData

import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger

import static org.junit.jupiter.api.Assertions.assertThrows
import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

class DataflowTest {
    @TempDir
    static Path dir
    static String sales
    static List<Map<String, Object>> rows

    @BeforeAll
    static void data() {
        SalesData.write(dir.resolve('sales'), 20_000, 2)
        sales = dir.resolve('sales').toString()
        rows = Query.parquet(sales).execute(new CpuBackend()).rows
    }

    /** the sales story as a dataflow: a plan passed on (Query) fuses; rows (Result, List) are the plan run */
    static Dataflow salesFlow() {
        Dataflow.define {
            sales { String dir -> Query.parquet(dir) }
            big { Query sales -> sales.filter { price > 20 } }                              // xolve-groovy: a closure as the expression
            byRegion { Query big -> big.aggregate(['region'], sum('price', 'revenue'), count(null, 'n')) }
            byCategory { Query big -> big.aggregate(['category'], count(null, 'n')) }
            best { Result byRegion -> byRegion.rows.max { it.revenue }.region }
            report { best, List byCategory -> [best: best, categories: byCategory.size()] }
        }
    }

    @Test
    void stepsRunWhatTheOutputsNeed() {
        def flow = salesFlow()
        def run = flow.run(['report'], dir: sales)
        def big = rows.findAll { (float) it.price > 20 }
        def revenue = big.groupBy { it.region }.collectEntries { k, v -> [k, v.sum { (double) (float) it.price }] }
        assert run.report == [best: revenue.max { it.value }.key, categories: big*.category.toSet().size()]
        // each step, and each plan run for its rows
        assert run.events*.step.toSet() == ['sales', 'big', 'byRegion', 'byCategory', 'best', 'report', 'byRegion (run)', 'byCategory (run)'] as Set
        // big's plan went on in both aggregates, and each aggregate's plan was run for its rows
        assert run.taken.big.toSet() == ['fused into byRegion', 'fused into byCategory'] as Set
        assert run.taken.byRegion == ['run for its rows'] && run.taken.byCategory == ['run for its rows']
        // asked for one branch only, the other isn't run
        def one = flow.run(['byRegion'], dir: sales)
        assert one.events*.step.toSet() == ['sales', 'big', 'byRegion', 'byRegion (run)'] as Set
        Result r = one.byRegion
        assert r.rows.collectEntries { [it.region, it.n] } == big.groupBy { it.region }.collectEntries { k, v -> [k, (long) v.size()] }
        // a fused query: the filter is in the aggregate's kernel, as when it's written as one query
        assert r.profile.any { it.contains('FusedAggregate') } : r.profile
    }

    @Test
    void aPlanAskedForAsRowsByTwoStepsRunsOnce() {
        def runs = new AtomicInteger()
        def flow = Dataflow.define {
            counted { String dir -> runs.incrementAndGet(); Query.parquet(dir).filter('region < 4') }
            sizes { Result counted -> counted.rows.size() }
            regions { List counted -> counted*.region.toSet() }
            both { sizes, regions -> [sizes, regions.size()] }
        }
        def run = flow.run(['both'], dir: sales)
        assert run.both == [rows.count { it.region < 4 }, 4]
        assert run.taken.counted == ['run for its rows'] && runs.get() == 1
    }

    @Test
    void branchesRunAtTheSameTime() {
        def flow = Dataflow.define {
            left { -> Thread.sleep(400); 'l' }
            right { -> Thread.sleep(400); 'r' }
            both { left, right -> left + right }
        }
        def run = flow.run([:], ['both'])
        assert run.both == 'lr'
        assert run.nanos < 700_000_000L : "${run.nanos / 1e6} ms"
        def (l, r) = ['left', 'right'].collect { s -> run.events.find { it.step == s } }
        assert l.startNanos < r.endNanos && r.startNanos < l.endNanos         // they overlap
    }

    @Test
    void retriesAndFailures() {
        def tries = new AtomicInteger()
        def flow = Dataflow.define {
            flaky(retries: 2) { -> if (tries.incrementAndGet() < 3) throw new IOException('not yet'); 'ok' }
            broken { -> throw new IllegalStateException('no data') }
            after { broken -> 'never' }
        }
        def run = flow.run([:], ['flaky'])
        assert run.flaky == 'ok' && run.events.find { it.step == 'flaky' }.attempts == 3
        def e = assertThrows(Dataflow.DataflowException) { flow.run([:], ['after']) }
        assert e.message.contains('step broken failed after 1 attempt(s): no data')
    }

    @Test
    void whatIsWrongIsSaidBeforeAnythingRuns() {
        def flow = salesFlow()
        assert assertThrows(IllegalArgumentException) { flow.run([:], ['report']) }.message.contains('needs dir as input')
        assert assertThrows(IllegalArgumentException) { flow.run([dir: sales], ['nothing']) }.message.contains('no step nothing')
        def cycle = Dataflow.define {
            a { b -> b }
            b { a -> a }
        }
        assert assertThrows(IllegalArgumentException) { cycle.run([:], ['a']) }.message.contains('a cycle: a -> b -> a')
        assert assertThrows(IllegalArgumentException) { Dataflow.define { x { it } } }.message.contains("x: its parameters' names aren't known")
    }

    /** the same dataflow as a class's methods, as Hamilton has it */
    static class SalesSteps {
        Query sales(String dir) { Query.parquet(dir) }

        Query big(Query sales) { sales.filter('price > 20') }

        Query byRegion(Query big) { big.aggregate(['region'], sum('price', 'revenue'), count(null, 'n')) }

        Object best(Result byRegion) { byRegion.rows.max { it.revenue }.region }
    }

    @Test
    void aClassMethodsAsSteps() {
        def flow = Dataflow.of(new SalesSteps())
        assert flow.steps.keySet() == ['best', 'big', 'byRegion', 'sales'] as Set
        assert flow.run(['best'], dir: sales).best == salesFlow().run(['best'], dir: sales).best
    }

    /** and as plain calls, saying what each step takes */
    @Test
    void aPlainApi() {
        def flow = new Dataflow()
                .step('sales', from: ['dir']) { d -> Query.parquet(d) }
                .step('big', from: ['sales']) { Query s -> s.filter('price > 20') }
                .step('n', from: ['big']) { List r -> r.size() }
        assert flow.run(['n'], dir: sales).n == rows.count { (float) it.price > 20 }
    }

    @Test
    void itExplainsItself() {
        def flow = salesFlow()
        assert flow.explain('best') == '''inputs: dir
sales(String dir)
big(Query sales)
byRegion(Query big)
best(Result byRegion)'''
        def m = flow.mermaid('report')
        assert m.contains('sales ==> big') && m.contains('big ==> byRegion') && m.contains('byRegion --> best') && m.contains('dir([dir])')
    }
}
