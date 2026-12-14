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
package xolve.paimon

import org.apache.paimon.catalog.Identifier
import org.apache.paimon.data.InternalRow
import org.apache.paimon.predicate.PredicateBuilder
import xolve.Query
import xolve.sql.XolveSql

import java.nio.file.Path

/**
 * SQL over a Paimon append table with Xolve, against Paimon's own reader computing the same
 * answers in Groovy. Usage: PaimonDemo [rows=N] (per commit; two commits) [runs=N] [backend=cpu|gpu]
 */
class PaimonDemo {
    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '2000000') as int, runs = (opts.runs ?: '3') as int
        def catalog = PaimonSales.catalog(Path.of('build/paimon-warehouse').toAbsolutePath().toString())
        String name = "sales_$rows"
        catalog.createDatabase(PaimonSales.DATABASE, true)
        if (!catalog.listTables(PaimonSales.DATABASE).contains(name)) {
            print "Writing a Paimon append table (partitioned by region, 2 commits of ${String.format('%,d', rows)} rows) ... "
            long t = System.nanoTime()
            PaimonSales.appendTable(catalog, name, rows, 2)
            printf '%.1f s%n', (System.nanoTime() - t) / 1e9d
        }
        def paimon = XolvePaimon.load(catalog, PaimonSales.DATABASE, name)
        def sql = new XolveSql().table('sales', paimon.sqlTable())
        def backend = Query.backend((String) (opts.backend ?: 'cpu'))
        def type = paimon.table.rowType()
        def pb = new PredicateBuilder(type)
        int region = type.getFieldIndex('region'), price = type.getFieldIndex('price'), qty = type.getFieldIndex('qty')

        [['all partitions', 'SELECT region, COUNT(*) AS n, SUM(price * qty) AS revenue FROM sales WHERE qty IS NOT NULL GROUP BY region',
          { int r -> true }, pb.isNotNull(qty)],
         ['two partitions (pruned)', 'SELECT region, COUNT(*) AS n, SUM(price * qty) AS revenue FROM sales WHERE region IN (2, 5) AND qty IS NOT NULL GROUP BY region',
          { int r -> r in [2, 5] }, PredicateBuilder.and(pb.in(region, [2, 5] as List<Object>), pb.isNotNull(qty))]].each { List q ->
            String title = q[0], text = q[1]
            Closure<Boolean> keepRegion = (Closure<Boolean>) q[2]
            def where = q[3]
            println "\n=== $title"
            println "  $text"
            println "  ${sql.plan(text).describe[0]}"
            def result = null
            double xolveMs = (1..runs).collect { result = sql.execute(text, backend); result.millis }.min()

            // Paimon's own reader: rows, then Groovy (Paimon prunes with the same predicate; Groovy checks each row)
            Map<Integer, List<Number>> expected = null
            double paimonMs = (1..runs).collect {
                long t = System.nanoTime()
                expected = [:]
                def read = paimon.table.newReadBuilder().withFilter(where)
                read.newRead().createReader(read.newScan().plan()).forEachRemaining { InternalRow r ->
                    if (r.isNullAt(qty) || !keepRegion(r.getInt(region))) return
                    def acc = expected.computeIfAbsent(r.getInt(region)) { [0L, 0d] }
                    acc[0] = (long) acc[0] + 1
                    acc[1] = (double) acc[1] + (double) (r.getFloat(price) * r.getFloat(qty))
                }
                (System.nanoTime() - t) / 1e6d
            }.min()

            boolean same = result.rows.size() == expected.size() && result.rows.every { List r ->
                def e = expected[(Integer) r[0]]
                e != null && e[0] == r[1] && Math.abs((double) e[1] - (double) r[2]) <= 1e-6 * Math.abs((double) e[1])
            }
            printf '  time (best of %d): Xolve %,.0f ms | Paimon reader + Groovy %,.0f ms%n', runs, xolveMs, paimonMs
            println "  results: ${same ? "same ${expected.size()} groups (counts exact, sums within 1e-6)" : 'DIFFERENT'}"
        }
    }
}
