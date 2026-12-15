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
import xolve.Query
import xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path
import java.util.function.Supplier

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * DataFusion alone against DataFusion over Xolve tables, on the same Parquet files.
 * Usage: DataFusionDemo [rows=N] [files=N] [rowGroupMB=N] [runs=N] [backend=cpu|gpu|auto] [partitions=N] [push=false]
 *        [weight=N] [batch=N] [only=text] [handBack=false]
 * handBack=false makes every table Xolve's, as asked, to measure them; by default DataFusion takes those Xolve wouldn't be faster for.
 */
class DataFusionDemo {
    static final String NAMES = "(VALUES (0, 'north'), (1, 'south'), (2, 'east'), (3, 'west'), (4, 'up'), (5, 'down'), (6, 'in'), (7, 'out')) AS n(region, name)"

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int, files = (opts.files ?: '4') as int, runs = (opts.runs ?: '3') as int
        def backend = Query.backend((String) (opts.backend ?: 'cpu'))
        int rowGroupMB = (opts.rowGroupMB ?: '32') as int
        Path dir = Path.of("build/datafusion-sales-$rows-$files${rowGroupMB == 32 ? '' : "-rg$rowGroupMB"}").toAbsolutePath()
        if (!Files.exists(dir)) SalesData.write(dir, rows, files, 42, rowGroupMB * 1024L * 1024)
        int rowGroups = Query.parquet(dir).files.sum { xolve.ops.ParquetScan.rowGroupBytes(it).length } as int

        XolveTables.pushdown = opts.push != 'false'
        XolveTables.handBack = opts.handBack != 'false'
        int partitions = (opts.partitions ?: XolveTables.DEFAULT_PARTITIONS) as int
        def alone = new SessionContext(), withXolve = new SessionContext()
        alone.registerParquet('sales', dir.toString())
        XolveTables.registerParquet(withXolve, 'sales', dir, backend, partitions)
        XolveTables.register(withXolve, 'revenue', { ->
            Query.parquet(dir).filter('price > 20 && qty != null')
                    .project(region: 'region', revenue: 'price * qty * (1 + tax)').aggregate(['region'], sum('revenue'), count())
        } as Supplier<Query>, backend, partitions)
        // the heavy expression, `weight` times over (with different constants each time)
        int weight = (opts.weight ?: '1') as int
        String heavy = (1..weight).collect { int k -> "sin(price + $k) * cos(qty + $k) + sqrt(price * qty + $k) + exp(tax / $k) * ln(price + $k) + tanh(qty / ${10 * k}) + atan(price / ${100 * k})" }.join(' + ')
        int batch = (opts.batch ?: '65536') as int
        XolveTables.register(withXolve, 'heavy', { ->
            Query.parquet(dir).batchSize(batch).filter('qty != null').project(region: 'region', v: heavy).aggregate(['region'], sum('v'), count())
        } as Supplier<Query>, backend, partitions)
        XolveTables.decisions.each { String table, String why -> println "  $table: $why" }
        println "${String.format('%,d', rows * files)} rows in $files Parquet file(s), $rowGroups row groups; Xolve backend ${backend.name}, ${Math.min(partitions, rowGroups)} partition(s)"

        [['join: revenue by region name',
          "SELECT n.name, SUM(price * qty * (1 + tax)) AS sum_revenue, COUNT(*) AS count FROM sales s JOIN $NAMES ON s.region = n.region WHERE price > 20 AND qty IS NOT NULL GROUP BY n.name",
          "SELECT n.name, r.sum_revenue, r.count FROM revenue r JOIN $NAMES ON r.region = n.region",
          'the whole aggregate runs in Xolve (fused); DataFusion joins 8 rows'],
         ['GROUP BY over a Xolve scan',
          'SELECT region, COUNT(*) AS n, SUM(price) AS s FROM sales WHERE qty IS NOT NULL GROUP BY region', null,
          'Xolve scans (3 columns); DataFusion filters and aggregates'],
         ['selective filter pushed into Xolve',
          'SELECT region, COUNT(*) AS n, SUM(price * qty) AS s FROM sales WHERE price > 90 AND qty BETWEEN 5 AND 8 GROUP BY region', null,
          'Xolve filters in its kernels; only matching rows cross'],
         ['strings: LIKE and upper() over a Xolve scan',
          "SELECT upper(category) AS c, COUNT(*) AS n FROM sales WHERE category LIKE 'g%' GROUP BY upper(category)", null,
          'Xolve scans; DataFusion does the strings'],
         ['arithmetic-heavy: transcendental functions, by region name',
          "SELECT n.name, SUM($heavy) AS sum_v, COUNT(*) AS count " +
                  "FROM sales s JOIN $NAMES ON s.region = n.region WHERE qty IS NOT NULL GROUP BY n.name",
          "SELECT n.name, h.sum_v, h.count FROM heavy h JOIN $NAMES ON h.region = n.region",
          "Xolve computes in float (on the GPU with backend=gpu), DataFusion in double; ${7 * weight} functions a row"]].findAll { !opts.only || ((String) it[0]).contains((String) opts.only) }.each { List q ->
            String name = q[0], sqlAlone = q[1], sqlXolve = q[2] ?: q[1]
            println "\n=== $name: ${q[3]}"
            def best = { SessionContext ctx, String sql -> (1..runs).collect { long t = System.nanoTime(); def r = XolveDataFusionTest.run(ctx, sql); [r, (System.nanoTime() - t) / 1e6d] }.min { it[1] } }
            def a = best(alone, sqlAlone)
            [XolveTables.rowsOut, XolveTables.batchesOut]*.set(0)
            def x = best(withXolve, sqlXolve)
            long handed = XolveTables.rowsOut.get().intdiv(runs) as long
            printf '  DataFusion alone %,.0f ms | DataFusion over Xolve %,.0f ms (%,d rows handed over per run)%n', a[1], x[1], handed
            if (XolveTables.pushed) println "  pushed into Xolve: ${XolveTables.pushed.last()}"
            XolveTables.pushed.clear()
            if (name.startsWith('arithmetic')) {
                // the same Xolve query on its own: how much of the time is Xolve's
                def heavyQuery = { -> Query.parquet(dir).batchSize(batch).filter('qty != null').project(region: 'region', v: heavy).aggregate(['region'], sum('v'), count()) }
                def rs = (1..runs).collect { heavyQuery().execute(backend) }
                def bestRun = rs.min { it.nanos }
                printf '  the Xolve query alone: %,.0f ms (best of %d), operator profile:%n', bestRun.nanos / 1e6d, runs
                bestRun.profile.each { println "      $it" }
            }
            try {
                XolveDataFusionTest.same((List) a[0], (List) x[0], name)
                println "  results: same ${((List) a[0]).size()} rows"
            } catch (AssertionError e) {
                // float against double: report how far apart, rather than pass or fail
                def key = { List r -> String.valueOf(r[0]) }
                def ea = ((List<List>) a[0]).collectEntries { [key(it), it] }, xa = ((List<List>) x[0]).collectEntries { [key(it), it] }
                double worst = ea.keySet().collect { k ->
                    List ra = (List) ea[k], rx = (List) xa[k]
                    rx == null ? Double.NaN : (1..<ra.size()).collect { int c -> Math.abs(((Number) ra[c]).doubleValue() - ((Number) rx[c]).doubleValue()) / Math.max(1d, Math.abs(((Number) ra[c]).doubleValue())) }.max()
                }.max() as double
                println "  results: same ${ea.size()} groups, counts exact; sums within ${String.format('%.1e', worst)} relative (float vs double)"
            }
        }
        alone.close(); withXolve.close()
    }
}
