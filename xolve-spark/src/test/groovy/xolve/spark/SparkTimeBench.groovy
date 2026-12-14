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

/** What taking dates and times from Spark is worth, by how much of them a query computes. Usage: SparkTimeBench dir [rows] */
class SparkTimeBench {
    static final Map<String, String> QUERIES = [
            'by hour, a sum'                  : 'SELECT hour(ts) AS h, count(*), sum(v) FROM t GROUP BY hour(ts)',
            'by day, a sum'                   : "SELECT to_date(ts) AS d, count(*), sum(v) FROM t GROUP BY to_date(ts)",
            'by month, date_trunc'            : "SELECT date_trunc('MONTH', ts) AS m, count(*), sum(v) FROM t GROUP BY date_trunc('MONTH', ts)",
            'office hours on weekdays, a sum' : 'SELECT sum(v) FROM t WHERE hour(ts) BETWEEN 9 AND 17 AND weekday(ts) < 5',
            'by year and month of a DATE'     : 'SELECT year(d) AS y, month(d) AS m, sum(v) FROM t GROUP BY year(d), month(d)',
            'the hour in a heavy expression'  : "SELECT sum(x) FROM (SELECT ${heavy('CAST(hour(ts) AS FLOAT) * CAST(0.04 AS FLOAT) + w * CAST(0.001 AS FLOAT)', 5)} AS x FROM t)".toString(),
            'the hour in five times as much'  : "SELECT sum(x) FROM (SELECT ${heavy('CAST(hour(ts) AS FLOAT) * CAST(0.04 AS FLOAT) + w * CAST(0.001 AS FLOAT)', 25)} AS x FROM t)".toString(),
            'the same without the hour'       : "SELECT sum(x) FROM (SELECT ${heavy('w * CAST(0.001 AS FLOAT)', 5)} AS x FROM t)".toString(),
            'a range of times, a sum'         : "SELECT sum(v) FROM t WHERE ts >= TIMESTAMP'2025-06-01 00:00:00' AND ts < TIMESTAMP'2025-09-01 00:00:00'"]

    /** a polynomial of x a number of times over, in FLOAT */
    static String heavy(String x, int times) {
        // a sum of powers, by Horner's rule, for each of several sets of coefficients
        (1..times).collect { int k -> (1..8).inject("CAST(0.$k AS FLOAT)") { String sum, int p -> "($sum * ($x) + CAST(0.${k}$p AS FLOAT))" } }.join(' * ')
    }

    static void main(String[] args) {
        String dir = args[0]
        long n = args.length > 1 ? args[1] as long : 20_000_000L
        def spark = SparkSession.builder().master('local[4]').appName('xolve-time-bench').config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions').config('spark.ui.enabled', 'false')
                .config('spark.sql.session.timeZone', 'America/New_York').config('spark.sql.shuffle.partitions', '4').getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        if (!new File(dir, 'times2/_SUCCESS').exists()) {
            spark.range(0, n, 1, 8).selectExpr('timestamp_micros(1735689600000000 + id * 1500000 + (id * 7919 % 1000000)) AS ts', "date_add(DATE'2015-01-01', CAST(id * 31 % 4000 AS INT)) AS d", 'CAST(id % 1000 AS DOUBLE) / 8 AS v', 'CAST(id % 1000 AS FLOAT) AS w')
                    .write().mode('overwrite').parquet("$dir/times2".toString())
        }
        spark.read().parquet("$dir/times2".toString()).createOrReplaceTempView('t')
        println "${String.format('%,d', n)} rows, local[4], best of 5, ms"
        println 'query'.padRight(36) + ['Spark alone', 'Xolve, cpu', 'Xolve, default'].collect { it.padLeft(16) }.join('')
        QUERIES.each { String name, String sql ->
            def line = [['false', 'cpu'], ['true', 'cpu'], ['true', 'gpu']].collect { enabled, backend ->
                spark.conf().set('spark.xolve.enabled', enabled)
                spark.conf().set('spark.xolve.backend', backend)
                XolvePlanning.decisions.clear()
                def best = (1..6).collect { long s = System.nanoTime(); spark.sql(sql).collectAsList(); (System.nanoTime() - s) / 1e6 }.drop(1).min()
                boolean taken = XolvePlanning.decisions.any { it.startsWith('offload') || it.contains('partial aggregate') && !it.startsWith('keep') }
                String.format('%,.0f', best as double) + (enabled == 'true' && !taken ? ' (kept)' : '')
            }
            println name.padRight(36) + line.collect { it.padLeft(16) }.join('')
        }
        spark.stop()
    }
}
