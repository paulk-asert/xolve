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
import org.apache.wayang.basic.operators.FilterOperator
import org.apache.wayang.basic.operators.LocalCallbackSink
import org.apache.wayang.basic.operators.MapOperator
import org.apache.wayang.basic.operators.ParquetSource
import org.apache.wayang.basic.operators.ReduceByOperator
import org.apache.wayang.core.api.WayangContext
import org.apache.wayang.core.function.FunctionDescriptor
import org.apache.wayang.core.function.PredicateDescriptor
import org.apache.wayang.core.function.ReduceDescriptor
import org.apache.wayang.core.function.TransformationDescriptor
import org.apache.wayang.core.plan.wayangplan.WayangPlan
import org.apache.wayang.core.types.DataSetType
import org.apache.wayang.java.Java
import xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path

/**
 * One logical Wayang plan, the demo query's shape: Parquet source, filter, map, reduce by key.
 * Every function is a Java lambda (what Wayang's Java platform runs) plus its SQL text (what Xolve
 * reads). Each case is planned and run twice, with the Java platform alone and with Xolve offered
 * too; Wayang's optimizer decides placement by cost, and the results are compared.
 * <p>
 * Usage: WayangComparison [rows=N] [runs=N]
 */
class WayangComparison {
    static final List<String> COLUMNS = ['region', 'price', 'qty', 'tax']

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '4000000') as int, runs = (opts.runs ?: '3') as int
        [[name: "the demo query, $rows rows: every function has SQL text", rows: rows, sqlFilter: true],
         [name: "the same, but the filter is only a Java lambda", rows: rows, sqlFilter: false],
         [name: 'the demo query, 20,000 rows', rows: 20_000, sqlFilter: true]].each { Map c ->
            println "\n=== ${c.name}"
            String file = data((int) c.rows)
            def java = run(file, (boolean) c.sqlFilter, false, runs)
            def engine = run(file, (boolean) c.sqlFilter, true, runs)
            println "  Java only     : ${java.placement}"
            println "  Java + Xolve  : ${engine.placement}"
            if (engine.stage) {
                println "  Xolve stage   : ${engine.stage}"
                XolveToStreamOperator.lastProfile.each { println "                  $it" }
                printf '                  stage run, rows to Records included: %.0f ms%n', XolveToStreamOperator.lastRunNanos / 1e6d
            }
            printf '  time          : Java only %,d ms, Java + Xolve %,d ms (best of %d, planning included)%n', java.ms, engine.ms, runs
            println "  results       : ${compare(java.rows as List<Record>, engine.rows as List<Record>)}"
        }
    }

    static String data(int rows) {
        Path dir = Path.of("build/wayang-sales-$rows").toAbsolutePath()
        if (!Files.exists(dir.resolve('part-00000.parquet'))) SalesData.write(dir, rows, 1)
        dir.resolve('part-00000.parquet').toUri().toString()
    }

    /** the logical plan; nothing in it names a platform */
    static WayangPlan plan(String file, boolean sqlFilter, Collection<Record> sink) {
        def source = ParquetSource.create(file, COLUMNS as String[])

        def predicate = new PredicateDescriptor<Record>(
                { Record r -> r.getField(2) != null && ((Number) r.getField(1)).floatValue() > 20f } as FunctionDescriptor.SerializablePredicate<Record>,
                Record)
        if (sqlFilter) predicate.withSqlImplementation('price > 20 AND qty IS NOT NULL')
        def filter = new FilterOperator<Record>(predicate)

        def revenue = new TransformationDescriptor<Record, Record>({ Record r ->
            float price = ((Number) r.getField(1)).floatValue(), qty = ((Number) r.getField(2)).floatValue(), tax = ((Number) r.getField(3)).floatValue()
            new Record(r.getField(0), (double) (price * qty * (1f + tax)), 1L)
        } as FunctionDescriptor.SerializableFunction<Record, Record>, Record, Record)
                .withSqlImplementation('sales', 'region, price * qty * (1 + tax) AS revenue, 1 AS n')
        def map = new MapOperator<Record, Record>(revenue)

        def key = new TransformationDescriptor<Record, Object>(
                { Record r -> r.getField(0) } as FunctionDescriptor.SerializableFunction<Record, Object>, Record, Object)
                .withSqlImplementation('sales', 'region')
        def reduce = new ReduceDescriptor<Record>({ Record a, Record b ->
            new Record(a.getField(0), a.getDouble(1) + b.getDouble(1), a.getLong(2) + b.getLong(2))
        } as FunctionDescriptor.SerializableBinaryOperator<Record>, Record)
                .withSqlImplementation('SUM(revenue) AS revenue, SUM(n) AS n')
        def reduceBy = new ReduceByOperator<Record, Object>(key, reduce, DataSetType.createDefault(Record))

        def out = LocalCallbackSink.createCollectingSink(sink, Record)
        source.connectTo(0, filter, 0)
        filter.connectTo(0, map, 0)
        map.connectTo(0, reduceBy, 0)
        reduceBy.connectTo(0, out, 0)
        new WayangPlan(out)
    }

    static WayangContext context(boolean engine) {
        def ctx = new WayangContext().withPlugin(Java.basicPlugin())
        engine ? ctx.withPlugin(Xolve.plugin()) : ctx
    }

    static Map run(String file, boolean sqlFilter, boolean engine, int runs) {
        // where Wayang puts each operator (planned without running)
        def ep = context(engine).buildInitialExecutionPlan('placement', plan(file, sqlFilter, []))
        def placement = ep.collectAllTasks().collect { t -> "${t.operator.class.simpleName}@${t.operator.platform.name}" }.sort().join(', ')

        List<Record> rows = null
        long best = Long.MAX_VALUE
        XolveExecutor.planned.clear()
        runs.times {
            List<Record> sink = []
            long start = System.nanoTime()
            context(engine).execute('xolve-wayang', plan(file, sqlFilter, sink))
            best = Math.min(best, System.nanoTime() - start)
            rows = sink
        }
        [placement: placement, rows: rows, ms: (best / 1e6d) as long,
         stage: XolveExecutor.planned ? XolveExecutor.planned.last() : null]
    }

    /** same groups and counts; sums within float rounding (Xolve accumulates batches in float) */
    static String compare(List<Record> expected, List<Record> actual) {
        Map<Object, Record> e = expected.collectEntries { [((Number) it.getField(0)).intValue(), it] }
        Map<Object, Record> a = actual.collectEntries { [((Number) it.getField(0)).intValue(), it] }
        if (e.keySet() != a.keySet()) return "DIFFERENT groups: ${e.keySet()} vs ${a.keySet()}"
        double worst = 0
        for (k in e.keySet()) {
            if (e[k].getDouble(2) != a[k].getDouble(2)) return "DIFFERENT count for group $k: ${e[k]} vs ${a[k]}"
            worst = Math.max(worst, Math.abs(e[k].getDouble(1) - a[k].getDouble(1)) / Math.abs(e[k].getDouble(1)))
        }
        "same ${e.size()} groups and counts; revenue sums within ${String.format('%.1e', worst)} relative"
    }
}
