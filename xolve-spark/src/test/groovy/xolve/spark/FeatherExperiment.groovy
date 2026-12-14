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
package xolve.spark

import org.apache.spark.sql.SparkSession

/**
 * Spark 4.3's small-data work ("Project Feather", SPARK-56978) with Xolve: a cached DataFrame, with
 * Spark's default cache or its Arrow cache (ArrowCachedBatchSerializer, a static setting, so one
 * per run: cache=arrow|default), with and without shuffle-free single-task execution, Spark alone
 * against Spark with Xolve (over Spark's scan: the cache is Spark's). Records which column vectors
 * Xolve receives and what it decided.
 * Options: rows=1000000 runs=5 cache=arrow|default backend=gpu|cpu
 */
class FeatherExperiment {
    static final Map<String, String> QUERIES = [
        'polynomial aggregate per category': "SELECT category, SUM(score) AS total, COUNT(*) AS n FROM (SELECT category, ${SparkSqlComparison.HEAVY} AS score FROM sales WHERE qty * price > CAST(100 AS FLOAT) OR qty IS NULL) GROUP BY category".toString(),
        'string filter, polynomial aggregate': "SELECT category, SUM(score) AS total, COUNT(*) AS n FROM (SELECT category, ${SparkSqlComparison.HEAVY} AS score FROM sales WHERE category IN ('books', 'garden') AND (qty * price > CAST(100 AS FLOAT) OR qty IS NULL)) GROUP BY category".toString(),
        'cheap filter and projection': 'SELECT id, price * qty AS revenue FROM sales WHERE qty IS NOT NULL AND price > 150',
    ]

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (opts.rows ?: '1000000') as int, runs = (opts.runs ?: '5') as int
        String cache = opts.cache ?: 'arrow'
        def builder = SparkSession.builder().master('local[2]').appName('feather')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.sql.shuffle.partitions', '2')
                .config('spark.xolve.backend', (String) (opts.backend ?: 'gpu'))
                .config('spark.sql.ansi.enabled', 'false')
        if (cache == 'arrow') builder.config('spark.sql.cache.serializer', 'org.apache.spark.sql.execution.columnar.ArrowCachedBatchSerializer')
        def spark = builder.getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        def dir = SparkSqlComparison.salesData(spark, rows)
        spark.conf().set('spark.xolve.enabled', 'false')
        def df = spark.read().parquet(dir.toString()).cache()
        long t = System.nanoTime()
        df.count()
        printf('%,d rows cached with the %s cache in %.0f ms (spark.sql.cache.serializer)%n', rows, cache, (System.nanoTime() - t) / 1e6d)
        df.createOrReplaceTempView('sales')
        QUERIES.each { String name, String sql ->
            println "\n=== $name"
            ['false', 'true'].each { String single ->
                spark.conf().set('spark.sql.optimizer.singleTaskExecution.enabled', single)
                def (List<String> plain, long plainMs) = SparkSqlComparison.run(spark, sql, false, runs)
                XolvePlanning.decisions.clear()
                XolveBatchIterator.inputVectors.clear()
                XolveBatchIterator.arrowStaged.set(0)
                def (List<String> engine, long xolveMs) = SparkSqlComparison.run(spark, sql, true, runs)
                def took = XolvePlanning.decisions.unique().collect { it.length() > 90 ? it.take(90) + ' ...' : it }
                printf('  single task %-5s: Spark alone %,5d ms, with Xolve %,5d ms; %s; Xolve read %s%n', single, plainMs, xolveMs,
                        SparkSqlComparison.compare(plain, engine), (XolveBatchIterator.inputVectors ?: '(nothing)').toString() +
                        (XolveBatchIterator.arrowStaged.get() ? ", ${XolveBatchIterator.arrowStaged.get()} columns staged buffer to buffer" : ''))
                took.each { println "      $it" }
            }
        }
        spark.stop()
    }
}
