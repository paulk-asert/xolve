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
import org.apache.wayang.core.api.WayangContext
import org.apache.wayang.java.Java
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.XolveSql

import java.nio.file.Files
import java.nio.file.Path

/**
 * SQL to a Wayang plan through Xolve's Calcite front end, then planned by Wayang with the Java
 * platform alone and with Xolve offered too, and checked against the front end run directly.
 * <p>
 * Usage: SqlOnWayang [rows=N] [runs=N]
 */
class SqlOnWayang {
    static final Map<String, String> QUERIES = [
        'GROUP BY with SUM, COUNT, AVG, MAX': '''
            SELECT region, SUM(price * qty * (1 + tax)) AS revenue, COUNT(*) AS n, AVG(price) AS avg_price, MAX(qty) AS top_qty
            FROM sales WHERE price > 20 AND qty IS NOT NULL GROUP BY region''',
        'rows out: a filter and a computed column': '''
            SELECT id, price * qty AS revenue FROM sales WHERE qty > 18 AND price > 199''',
    ]

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int runs = (opts.runs ?: '3') as int
        [(opts.rows ?: '4000000') as int, 20_000].each { int rows ->
            def sql = new XolveSql().table('sales', file(rows))
            def bridge = new SqlToWayang(sql)
            QUERIES.each { String name, String query ->
                println "\n=== $name, ${String.format('%,d', rows)} rows"
                def t = bridge.translate(query, [])
                t.describe.each { println "  Wayang plan   : $it" }
                def java = run(bridge, query, false, runs), engine = run(bridge, query, true, runs)
                println "  Java only     : ${java.placement}"
                println "  Java + Xolve  : ${engine.placement}"
                def direct = sql.execute(query, new CpuBackend())
                printf '  time          : Java only %,d ms, Java + Xolve %,d ms, Xolve SQL directly %,.0f ms (best of %d)%n',
                        java.ms, engine.ms, direct.millis, runs
                println "  results       : Java vs Xolve ${compare(java.rows as List<List>, engine.rows as List<List>)}; " +
                        "Java vs Xolve SQL ${compare(java.rows as List<List>, direct.rows)}"
            }
        }
    }

    static Path file(int rows) {
        Path dir = Path.of("build/wayang-sales-$rows").toAbsolutePath()
        if (!Files.exists(dir.resolve('part-00000.parquet'))) SalesData.write(dir, rows, 1)
        dir.resolve('part-00000.parquet')
    }

    static Map run(SqlToWayang bridge, String query, boolean engine, int runs) {
        def context = { ->
            def ctx = new WayangContext().withPlugin(Java.basicPlugin())
            engine ? ctx.withPlugin(Xolve.plugin()) : ctx
        }
        def ep = context().buildInitialExecutionPlan('placement', bridge.translate(query, []).plan)
        def placement = ep.collectAllTasks().collect { t -> "${t.operator.class.simpleName}@${t.operator.platform.name}" }.sort().join(', ')
        List<List> rows = null
        long best = Long.MAX_VALUE
        runs.times {
            List<Record> sink = []
            long start = System.nanoTime()
            context().execute('sql-on-wayang', bridge.translate(query, sink).plan)
            best = Math.min(best, System.nanoTime() - start)
            rows = sink.collect { it.values.toList() }
        }
        [placement: placement, rows: rows, ms: (best / 1e6d) as long]
    }

    /** row sets equal, numbers within 1e-5 relative (sums accumulate in different orders) */
    static String compare(List<List> a, List<List> b) {
        def sortKey = { List r -> r.collect { it instanceof Number ? String.format('%.6g', ((Number) it).doubleValue()) : String.valueOf(it) }.join('|') }
        def x = a.toSorted { sortKey(it) }, y = b.toSorted { sortKey(it) }
        if (x.size() != y.size()) return "DIFFERENT: ${x.size()} vs ${y.size()} rows"
        double worst = 0
        for (int r = 0; r < x.size(); r++) {
            for (int c = 0; c < x[r].size(); c++) {
                def u = x[r][c], v = y[r][c]
                if (u instanceof Number && v instanceof Number) {
                    double p = ((Number) u).doubleValue(), q = ((Number) v).doubleValue()
                    double rel = Math.abs(p - q) / Math.max(1d, Math.abs(p))
                    if (rel > 1e-5) return "DIFFERENT row $r col $c: $u vs $v"
                    worst = Math.max(worst, rel)
                } else if (String.valueOf(u) != String.valueOf(v)) return "DIFFERENT row $r col $c: $u vs $v"
            }
        }
        "same ${x.size()} rows (numbers within ${String.format('%.0e', worst)})"
    }
}
