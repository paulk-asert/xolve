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

import org.apache.beam.sdk.extensions.sql.SqlTransform
import org.apache.beam.sdk.extensions.sql.meta.Table
import org.apache.beam.sdk.extensions.sql.meta.provider.parquet.ParquetTableProvider
import org.apache.beam.sdk.extensions.sql.meta.store.InMemoryMetaStore
import xolve.Query
import xolve.io.SalesData
import xolve.sql.XolveSql

import java.nio.file.Files
import java.nio.file.Path

/**
 * One query four ways, on Beam's Direct runner, all compared:
 * <ol>
 *   <li>Beam SQL over Beam's own Parquet table: Beam reads and computes everything</li>
 *   <li>Beam SQL over a Xolve table: Beam pushes filters and columns into Xolve, computes the rest</li>
 *   <li>XolveRead: the whole query pushed into Xolve per file, partial aggregates merged by Beam</li>
 *   <li>Xolve's SQL front end directly, in one process</li>
 * </ol>
 * Usage: BeamDemo [rows=N] [files=N] [runs=N] [backend=cpu|gpu|auto] [runner=direct|flink|spark]
 */
class BeamDemo {
    static final Map<String, String> QUERIES = [
        'GROUP BY: revenue by region': 'SELECT region, SUM(price * qty * (1 + tax)) AS revenue, COUNT(*) AS n, AVG(price) AS avg_price ' +
                'FROM sales WHERE price > 20 AND qty IS NOT NULL GROUP BY region',
        'rows out: a filter and a computed column': 'SELECT id, category, price * qty AS revenue FROM sales WHERE qty > 18 AND price > 199',
        'a string filter plus GROUP BY': "SELECT category, COUNT(*) AS n, SUM(price) AS s FROM sales WHERE category <> 'toys' AND tax > 0 GROUP BY category",
    ]

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int, files = (opts.files ?: '4') as int, runs = (opts.runs ?: '2') as int
        String backend = opts.backend ?: 'auto'
        String runner = opts.runner ?: 'direct'
        Path dir = Path.of("build/beam-sales-$rows-$files").toAbsolutePath()
        if (!Files.exists(dir)) SalesData.write(dir, rows, files)

        def xolveTables = new XolveTableProvider().table('sales', dir.toString())
        def beamTables = new InMemoryMetaStore()
        beamTables.registerProvider(new ParquetTableProvider())
        beamTables.createTable(Table.builder().name('sales').type('parquet').schema(xolveTables.getTable('sales').schema)
                .location(dir.toString() + '/*.parquet').build())
        def direct = new XolveSql().table('sales', dir)
        println "${files} Parquet files, ${String.format('%,d', rows * files)} rows, Beam ${[flink: 'Flink runner (embedded Flink 2.2 cluster, parallelism 4)', spark: 'Spark runner (Spark 4.0, local[4])'][runner] ?: 'Direct runner'}, Xolve backend $backend"

        // what a job costs before any data: one Row through the runner
        def oneRow = org.apache.beam.sdk.schemas.Schema.builder().addInt32Field('x').build()
        def empty = (1..Math.max(2, runs)).collect {
            BeamCheck.run(runner) { p -> p.apply(org.apache.beam.sdk.transforms.Create.of(org.apache.beam.sdk.values.Row.withSchema(oneRow).addValue(1).build())).setRowSchema(oneRow) }
        }.min { it.ms }
        printf 'a one-row pipeline on this runner: %,.0f ms (the fixed cost of a job)%n', empty.ms

        QUERIES.findAll { String name, String sql -> !opts.only || name.contains((String) opts.only) }.each { String name, String sql ->
            println "\n=== $name"
            println "  $sql"
            def best = { Closure<Map> c -> (1..runs).collect { c() }.min { it.ms } }
            def beamOnly = best { BeamCheck.run(runner) { p -> p.apply(SqlTransform.query(sql).withDefaultTableProvider('parquet', beamTables)) } }
            XolveTableProvider.pushdowns.clear()
            def beamSqlXolve = best { BeamCheck.run(runner) { p -> p.apply(SqlTransform.query(sql).withDefaultTableProvider('xolve', xolveTables)) } }
            def pushed = XolveTableProvider.pushdowns.unique()
            def read = XolveRead.query(sql).table('sales', dir.toString()).backend(backend)
            Map xolveRead = null, xolveDirect = null
            String refused = null
            try {
                XolveRead.ranOn.clear()
                xolveRead = best { BeamCheck.run(runner) { p -> p.apply(read) } }
                xolveDirect = best { def r = direct.execute(sql, Query.backend(backend)); [rows: r.rows, ms: r.millis] }
            } catch (Exception e) {
                def cause = e
                while (cause.cause != null && !(cause instanceof xolve.sql.RexToXolve.Refused)) cause = cause.cause
                refused = cause.message
            }

            println '  Beam SQL over a Xolve table, what Beam pushed down:'
            pushed.each { println "      $it" }
            if (refused) {
                println "  XolveRead: refused while building the pipeline: $refused"
                printf '  time (best of %d): Beam SQL alone %,.0f ms | Beam SQL + Xolve table %,.0f ms%n', runs, beamOnly.ms, beamSqlXolve.ms
                println "  results vs Beam SQL alone: Xolve table ${BeamCheck.compare(beamOnly.rows as List<List>, beamSqlXolve.rows as List<List>)}"
                return
            }
            println '  XolveRead, how the query was split:'
            read.describe.readLines().each { println "      $it" }
            println "  XolveRead kernels ran: ${XolveRead.ranOn.sort().join('; ')}"
            printf '  time (best of %d): Beam SQL alone %,.0f ms | Beam SQL + Xolve table %,.0f ms | XolveRead %,.0f ms | Xolve SQL directly %,.0f ms%n',
                    runs, beamOnly.ms, beamSqlXolve.ms, xolveRead.ms, xolveDirect.ms
            println "  results vs Beam SQL alone: Xolve table ${BeamCheck.compare(beamOnly.rows as List<List>, beamSqlXolve.rows as List<List>)}; " +
                    "XolveRead ${BeamCheck.compare(beamOnly.rows as List<List>, xolveRead.rows as List<List>)}; " +
                    "direct ${BeamCheck.compare(beamOnly.rows as List<List>, xolveDirect.rows as List<List>)}"
        }
        System.exit(0)
    }
}
