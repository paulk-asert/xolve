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
package xolve.gluten

import org.apache.spark.sql.SparkSession
import xolve.spark.SparkSqlComparison
import xolve.spark.XolveBatchIterator
import xolve.spark.XolvePlanning

import java.nio.file.Files
import java.nio.file.Path

/**
 * Spark SQL through Apache Gluten with Xolve as its backend, against the same session with Xolve's
 * offload switched off (Spark alone: Gluten loaded, nothing offloaded). Every row is compared.
 * <p>
 * Usage: GlutenSqlComparison [rows=N] [runs=N] [backend=cpu|gpu]
 */
class GlutenSqlComparison {
    /** Spark with Gluten's plugin; Gluten discovers the Xolve backend on the class path */
    static SparkSession session(String backend) {
        SparkSession.builder().master('local[2]').appName('xolve-gluten')
                .config('spark.plugins', 'org.apache.gluten.GlutenPlugin')
                // Gluten requires off-heap memory to be configured, whatever the backend
                .config('spark.memory.offHeap.enabled', 'true')
                .config('spark.memory.offHeap.size', '1g')
                .config('spark.ui.enabled', 'false')
                .config('spark.sql.shuffle.partitions', '2')
                .config('spark.sql.parquet.columnarReaderBatchSize', '65536')
                .config('spark.xolve.backend', backend)
                .getOrCreate()
    }

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '10000000') as int, runs = (opts.runs ?: '3') as int
        def spark = session((String) (opts.backend ?: 'gpu'))
        spark.sparkContext().setLogLevel('ERROR')
        println "Gluten components: ${scala.jdk.javaapi.CollectionConverters.asJava(org.apache.gluten.component.Component.sorted())*.name()}"
        Path dir = Path.of("build/gluten-sales-$rows").toAbsolutePath()
        if (!Files.exists(dir.resolve('_SUCCESS'))) {
            spark.conf().set('spark.xolve.enabled', 'false')
            spark.range(rows).selectExpr('CAST(id AS INT) id', 'CAST(id % 8 AS INT) region',
                    'CAST(1 + FLOOR(RAND(1) * 20000) / 100 AS FLOAT) price',
                    'IF(RAND(2) < 0.1, NULL, CAST(1 + FLOOR(RAND(3) * 20) AS FLOAT)) qty',
                    'CAST(FLOOR(RAND(4) * 4) * 0.05 AS FLOAT) tax',
                    "ELEMENT_AT(ARRAY('books', 'games', 'garden', 'kitchen', 'music'), CAST(1 + FLOOR(RAND(7) * 5) AS INT)) category")
                    .write().mode('overwrite').parquet(dir.toString())
        }
        spark.read().parquet(dir.toString()).createOrReplaceTempView('sales')

        [('float polynomial, filter, strings passed through'): "SELECT id, category, ${SparkSqlComparison.HEAVY} AS score FROM sales WHERE qty * price > CAST(100 AS FLOAT) OR qty IS NULL".toString(),
         'NaN ordering: sqrt of negatives compared (ANSI off)': 'SELECT id, SQRT(price - 100) AS s, SQRT(price - 100) > 5 AS far FROM sales',
         'cheap float arithmetic (below the cost floor)': 'SELECT id, price * qty AS revenue FROM sales WHERE qty IS NOT NULL'].each { String name, String sql ->
            println "\n=== $name"
            spark.conf().set('spark.sql.ansi.enabled', 'false')
            def (List<String> plain, long plainMs) = SparkSqlComparison.run(spark, sql, false, runs)
            XolvePlanning.decisions.clear()
            def (List<String> engine, long xolveMs) = SparkSqlComparison.run(spark, sql, true, runs) {
                [XolveBatchIterator.rowsIn, XolveBatchIterator.batches, XolveBatchIterator.kernelNanos]*.set(0)
            }
            println "  decision : ${XolvePlanning.decisions.unique().join('\n             ')}"
            spark.conf().set('spark.xolve.enabled', 'true')
            def physical = spark.sql(sql).queryExecution().executedPlan().toString().readLines()
            println '  plan     :'
            physical.each { println "             ${it.length() > 150 ? it.substring(0, 150) + '...' : it}" }
            if (XolveBatchIterator.batches.get() > 0) {
                printf '  xolve    : %,d rows in, %d batches, kernel %s, %.0f ms in kernels (last run)%n',
                        XolveBatchIterator.rowsIn.get(), XolveBatchIterator.batches.get(), XolveBatchIterator.lastRanOn, XolveBatchIterator.kernelNanos.get() / 1e6d
            }
            printf '  time     : Spark alone %,d ms, through Gluten with Xolve %,d ms (best of %d)%n', plainMs, xolveMs, runs
            println "  results  : ${SparkSqlComparison.compare(plain, engine)}"
        }
        spark.stop()
    }
}
