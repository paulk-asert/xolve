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
package xolve.sql

import xolve.Query
import xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path

/**
 * SQL through Calcite and Xolve: each query's plans, result and profile.
 * <p>
 * Usage: SqlDemo [rows=N] [files=N] [backend=cpu|gpu|auto] [runs=N]
 */
class SqlDemo {
    static final Map<String, String> QUERIES = [
        'the demo query in SQL (note: SQL division by zero is IEEE, not NULL)': '''
            SELECT region,
                   SUM(price * qty * (1 + tax)) AS sum_revenue,
                   AVG(CASE WHEN qty >= 10 THEN price * qty * CAST(0.9 AS REAL) ELSE price * qty END) AS avg_discounted,
                   COUNT(*) AS cnt,
                   COUNT(SQRT(price) / (qty - 5)) AS count_ratio
            FROM sales
            WHERE price > 20 AND qty IS NOT NULL
            GROUP BY region
            ORDER BY region''',
        'HAVING, an expression over aggregates, ORDER BY ... LIMIT': '''
            SELECT region, SUM(price * qty) / COUNT(*) AS avg_sale, COUNT(*) AS n
            FROM sales
            WHERE tax > 0
            GROUP BY region
            HAVING COUNT(*) > 100
            ORDER BY avg_sale DESC
            LIMIT 3''',
        'rows out: a filter, strings passed through, BETWEEN, top 5': '''
            SELECT id, category, price * qty AS revenue
            FROM sales
            WHERE qty > 15 AND price BETWEEN 100 AND 101
            ORDER BY revenue DESC, id
            LIMIT 5''',
        'a global aggregate over REAL values: fused': '''
            SELECT COUNT(*) AS n, SUM(price * qty) AS revenue, MIN(tax) AS lo, MAX(price) AS hi FROM sales WHERE price > 20''',
        'a global aggregate, DOUBLE arithmetic from a DECIMAL literal': '''
            SELECT COUNT(*) AS n, MAX(price) AS top, AVG(price * 1.1) AS avg_marked_up FROM sales''',
        'a star join: the dimension built into a table, the join fused into the aggregate': '''
            SELECT s.region, SUM(s.price * s.qty * r.weight) AS weighted, COUNT(*) AS n
            FROM sales s JOIN regions r ON s.region = r.region
            WHERE r.weight > 0.5 AND s.qty > 3
            GROUP BY s.region
            ORDER BY s.region''',
        'one-to-many, and EXISTS: each sale once per target of its region': '''
            SELECT t.quarter, SUM(s.price) AS revenue, COUNT(*) AS n
            FROM sales s JOIN targets t ON s.region = t.region
            WHERE EXISTS (SELECT 1 FROM regions r WHERE r.region = s.region AND r.weight > 1)
            GROUP BY t.quarter
            ORDER BY t.quarter''',
        'strings in a predicate: tested on the host once per distinct string, combined in the kernel': '''
            SELECT region, COUNT(*) AS n, SUM(price * qty) AS revenue FROM sales
            WHERE category IN ('books', 'toys') AND review IS NULL AND price > 20 GROUP BY region''',
        'whole numbers with decimal constants: exactly, and no DOUBLE until the end': '''
            SELECT region, SUM(qty * 0.1) AS tenths FROM sales WHERE qty * 0.1 > 0.25 GROUP BY region ORDER BY region''',
        'refused: it might not fit 64 bits': '''
            SELECT id * 12345678901234567.5 AS more FROM sales WHERE region = 3''',
    ]

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int, files = (opts.files ?: '4') as int, runs = (opts.runs ?: '3') as int
        Path dir = Path.of("build/sales-sql-$rows-$files")
        if (!Files.exists(dir)) SalesData.write(dir, rows, files)
        if (!Files.exists(dir.resolveSibling('regions.parquet'))) {
            XolveSqlTest.write(dir.resolveSibling('regions.parquet'), 'message regions { required int32 region; required binary name (UTF8); optional float weight; }',
                    (0..6).collect { int r -> [region: r, name: "region $r".toString(), weight: r == 4 ? null : (Object) (float) (r * 0.4f)] })
            XolveSqlTest.write(dir.resolveSibling('targets.parquet'), 'message targets { required int32 region; required int32 quarter; required float goal; }',
                    (0..7).collectMany { int r -> (1..4).collect { int q -> [region: r, quarter: q, goal: (Object) (float) (r * 30 + q * 10)] } })
        }
        def sql = new XolveSql().table('sales', dir).table('regions', dir.resolveSibling('regions.parquet'))
                .table('targets', dir.resolveSibling('targets.parquet'))
        def backend = Query.backend((String) (opts.backend ?: 'auto'))
        println "Backend: ${backend.name}"
        QUERIES.each { String name, String text ->
            println "\n=== $name"
            try {
                XolveSql.SqlResult result = null
                runs.times { result = sql.execute(text, backend) }
                println result.plan.explain()
                println "Result (${String.format('%.1f', result.millis)} ms, warm):"
                println result.table().readLines().collect { '  ' + it }.join('\n')
                println 'Profile:'
                result.profile.each { println "  $it" }
            } catch (RexToXolve.Refused e) {
                println "Refused: ${e.message}"
            }
        }
    }
}
