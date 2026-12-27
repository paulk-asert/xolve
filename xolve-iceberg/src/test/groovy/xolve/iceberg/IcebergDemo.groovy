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
package xolve.iceberg

import org.apache.iceberg.data.IcebergGenerics
import org.apache.iceberg.expressions.Expressions
import org.apache.iceberg.hadoop.HadoopTables
import org.apache.hadoop.conf.Configuration
import xolve.Query
import xolve.sql.XolveSql

import java.nio.file.Path

/**
 * SQL over an Iceberg table with Xolve, against Iceberg's own generic reader computing the same
 * answers in Groovy. Usage: IcebergDemo [rows=N] (per snapshot; two snapshots) [runs=N] [backend=cpu|gpu]
 * [deletes=0.1] (a format v3 copy with that share of its rows deleted, by deletion vectors)
 * [equality=0.1] (a copy with that share of its rows deleted by id, in 10 equality delete files, as upserts leave them)
 */
class IcebergDemo {
    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '2000000') as int, runs = (opts.runs ?: '3') as int
        double deletes = (opts.deletes ?: '0') as double, equality = (opts.equality ?: '0') as double
        String location = Path.of("build/iceberg-sales-$rows${deletes > 0 ? "-deletes-$deletes" : ''}${equality > 0 ? "-equality-$equality" : ''}").toAbsolutePath().toString()
        if (!new HadoopTables(new Configuration()).exists(location)) {
            print "Writing an Iceberg table (v2, partitioned by region, 2 snapshots of ${String.format('%,d', rows)} rows) ... "
            long t = System.nanoTime()
            def table = SalesTable.create(location, rows, 2)
            if (deletes > 0) {
                table.updateProperties().set('format-version', '3').commit()
                RowDeletesTest.vectors(table, RowDeletesTest.dataFiles(table).withIndex().collectEntries { f, int i -> [f, RowDeletesTest.some(f, i, deletes)] })
            }
            if (equality > 0) {
                def random = new Random(1)
                def ids = (0..<2 * rows).findAll { random.nextDouble() < equality }.collect { [it] }
                table.updateSpec().removeField('region').commit()          // deletes of no partition are for all of them
                ids.collate(Math.max(1, ids.size().intdiv(10))).each { EqualityDeletesTest.delete(table, ['id'], it) }
            }
            printf '%.1f s%n', (System.nanoTime() - t) / 1e9d
        }
        def iceberg = XolveIceberg.load(location)
        double planMs = (1..runs).collect { long t = System.nanoTime(); iceberg.sqlTable(); (System.nanoTime() - t) / 1e6d }.min()
        def sql = new XolveSql().table('sales', iceberg.sqlTable())
        printf 'Loading the table for SQL: %.0f ms%n', planMs
        def backend = Query.backend((String) (opts.backend ?: 'cpu'))

        [['all partitions', 'SELECT region, COUNT(*) AS n, SUM(price * qty) AS revenue FROM sales WHERE qty IS NOT NULL GROUP BY region',
          { Map r -> r.qty != null }, Expressions.notNull('qty')],
         ['two partitions (pruned)', 'SELECT region, COUNT(*) AS n, SUM(price * qty) AS revenue FROM sales WHERE region IN (2, 5) AND qty IS NOT NULL GROUP BY region',
          { Map r -> r.region in [2, 5] && r.qty != null },
          Expressions.and(Expressions.in('region', 2, 5), Expressions.notNull('qty'))]].each { List q ->
            String name = q[0], text = q[1]
            Closure<Boolean> keep = (Closure<Boolean>) q[2]
            def where = q[3]
            println "\n=== $name"
            println "  $text"
            def plan = sql.plan(text)
            println "  ${plan.describe[0]}"
            def result = null
            double xolveMs = (1..runs).collect { result = sql.execute(text, backend); result.millis }.min()

            // Iceberg's own reader: records, then Groovy
            Map<Integer, List<Number>> expected = null
            double icebergMs = (1..runs).collect {
                long t = System.nanoTime()
                expected = [:]
                // Iceberg prunes files with the same predicate; Groovy still checks each row
                IcebergGenerics.read(iceberg.table).where(where).build().withCloseable { recs ->
                    recs.each { rec ->
                        Map r = [region: rec.getField('region'), price: rec.getField('price'), qty: rec.getField('qty')]
                        if (!keep(r)) return
                        def acc = expected.computeIfAbsent((Integer) r.region) { [0L, 0d] }
                        acc[0] = (long) acc[0] + 1
                        acc[1] = (double) acc[1] + (double) ((float) r.price * (float) r.qty)
                    }
                }
                (System.nanoTime() - t) / 1e6d
            }.min()

            boolean same = result.rows.size() == expected.size() && result.rows.every { List r ->
                def e = expected[(Integer) r[0]]
                e != null && e[0] == r[1] && Math.abs((double) e[1] - (double) r[2]) <= 1e-6 * Math.abs((double) e[1])
            }
            printf '  time (best of %d): Xolve %,.0f ms | Iceberg generic reader + Groovy %,.0f ms%n', runs, xolveMs, icebergMs
            println "  results: ${same ? "same ${expected.size()} groups (counts exact, sums within 1e-6)" : 'DIFFERENT'}"
        }
    }
}
