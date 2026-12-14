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

import java.nio.file.Files
import java.nio.file.Path

/**
 * Ordinary Spark SQL, run twice: by Spark alone, and with the Xolve extension enabled. Every row is
 * compared exactly; the planner's decisions say what ran where and why.
 * <p>
 * Usage: SparkSqlComparison [rows=N] [runs=N] [batch=N] [only=text]
 */
class SparkSqlComparison {
    static final String HEAVY = (1..12).collect { k -> "price * qty * CAST(0.0$k AS FLOAT) - tax * (price + CAST($k AS FLOAT)) * (qty - tax)" }.join(' + ')
    static final String HAVERSINE = '2 * 6371 * ASIN(SQRT(POWER(SIN((lat - 51.5) * 0.0174533 / 2), 2) + ' +
            'COS(lat * 0.0174533) * COS(51.5 * 0.0174533) * POWER(SIN((lon + 0.12) * 0.0174533 / 2), 2)))'

    /** name -> [sql, settings for this query] */
    static final Map<String, List> QUERIES = [
        'float polynomial, nullable input, strings passed through (GPU)': [
            "SELECT id, category, $HEAVY AS score FROM sales WHERE qty * price > CAST(100 AS FLOAT) OR qty IS NULL", [:]],
        'cheap float arithmetic (below the cost floor)': [
            'SELECT id, price * qty AS revenue FROM sales WHERE qty IS NOT NULL', [:]],
        'double haversine, ANSI mode: its division keeps it in Spark': [
            "SELECT id, $HAVERSINE AS km FROM sales", [:]],
        'double haversine, ANSI off: the GPU declines (its trig functions may drift)': [
            "SELECT id, $HAVERSINE AS km FROM sales", ['spark.sql.ansi.enabled': 'false']],
        'double haversine, ANSI off, drift allowed: on an fp64 GPU': [
            "SELECT id, $HAVERSINE AS km FROM sales", ['spark.sql.ansi.enabled': 'false', 'spark.xolve.allowDrift': 'true']],
        'double haversine, ANSI off, on Xolve\'s CPU backend': [
            "SELECT id, $HAVERSINE AS km FROM sales", ['spark.xolve.backend': 'cpu', 'spark.sql.ansi.enabled': 'false']],
        'NaN ordering: sqrt of negatives compared (CPU backend)': [
            'SELECT id, SQRT(price - 100) AS s, SQRT(price - 100) > 5 AS far, SQRT(price - 100) = SQRT(tax - 1) AS same FROM sales',
            ['spark.xolve.backend': 'cpu']],
        'division in ANSI mode (Spark 4 default)': [
            'SELECT id, price / qty AS unit FROM sales', ['spark.xolve.backend': 'cpu']],
        'division outside ANSI mode: x / 0 is NULL': [
            'SELECT id, price / (qty - 5) AS unit FROM sales', ['spark.xolve.backend': 'cpu', 'spark.sql.ansi.enabled': 'false']],
        'integer arithmetic': [
            'SELECT id, region * 1000 + id AS code FROM sales WHERE region > 2', ['spark.xolve.backend': 'cpu']],
        'aggregate: float polynomial summed per category (GPU)': [
            "SELECT category, SUM(score) AS total, COUNT(*) AS n FROM (SELECT category, $HEAVY AS score FROM sales WHERE qty * price > CAST(100 AS FLOAT) OR qty IS NULL) GROUP BY category", [:]],
        'aggregate with a string filter: tested on the host, the polynomial on the GPU': [
            "SELECT category, SUM(score) AS total, COUNT(*) AS n FROM (SELECT category, $HEAVY AS score FROM sales WHERE category IN ('books', 'garden') AND (qty * price > CAST(100 AS FLOAT) OR qty IS NULL)) GROUP BY category", [:]],
        'aggregate: double haversine averaged per region (CPU backend)': [
            "SELECT region, AVG(km) AS km, MAX(km) AS far FROM (SELECT region, $HAVERSINE AS km FROM sales) GROUP BY region",
            ['spark.xolve.backend': 'cpu', 'spark.sql.ansi.enabled': 'false']],
    ]

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (opts.rows ?: '1000000') as int, runs = (opts.runs ?: '2') as int
        def spark = SparkSession.builder().master('local[2]').appName('xolve')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.sql.parquet.columnarReaderBatchSize', '65536')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.batchSize', (String) (opts.batch ?: '65536'))
                .config('spark.sql.shuffle.partitions', '2')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        Path dir = salesData(spark, rows)
        spark.read().parquet(dir.toString()).createOrReplaceTempView('sales')

        QUERIES.findAll { String name, List q -> !opts.only || name.contains((String) opts.only) }.each { String name, List q ->
            String sql = q[0]
            Map<String, String> settings = (Map<String, String>) q[1]
            println "\n=== $name"
            spark.conf().set('spark.xolve.backend', settings['spark.xolve.backend'] ?: 'gpu')
            spark.conf().set('spark.sql.ansi.enabled', settings['spark.sql.ansi.enabled'] ?: 'true')
            spark.conf().set('spark.xolve.allowDrift', settings['spark.xolve.allowDrift'] ?: 'false')
            def (List<String> plain, long plainMs) = run(spark, sql, false, runs)
            Map<String, Long> times = [:]
            ['false': "over Spark's scan", 'true': 'as the scan'].each { String scan, String how ->
                spark.conf().set('spark.xolve.scan', scan)
                XolvePlanning.decisions.clear()
                def (List<String> engine, long xolveMs) = run(spark, sql, true, runs) {
                    // the counters show the last execution only
                    [XolveBatchIterator.rowsIn, XolveBatchIterator.rowsOut, XolveBatchIterator.batches,
                     XolveBatchIterator.kernelNanos, XolveBatchIterator.scanNanos, XolveBatchIterator.outputNanos]*.set(0)
                }
                times[how] = xolveMs
                println "  [$how]"
                println "    decision : ${XolvePlanning.decisions ? XolvePlanning.decisions.unique().join('\n               ') : '(no Project/Filter reached the rule)'}"
                if (XolveBatchIterator.batches.get() > 0) {
                    printf '    xolve    : %,d rows in, %,d out, %d batches, kernel %s, %.0f ms in kernels%s, %.0f ms building output (last run, summed over tasks)%n',
                            XolveBatchIterator.rowsIn.get(), XolveBatchIterator.rowsOut.get(), XolveBatchIterator.batches.get(),
                            XolveBatchIterator.lastRanOn, XolveBatchIterator.kernelNanos.get() / 1e6d,
                            XolveBatchIterator.scanNanos.get() ? String.format(', %.0f ms scanning', XolveBatchIterator.scanNanos.get() / 1e6d) : '',
                            XolveBatchIterator.outputNanos.get() / 1e6d
                } else println '    xolve    : did not run'
                println "    results  : ${compare(plain, engine)}"
            }
            if (plain.size() <= 10) println "  rows     : ${plain.join('\n             ')}"     // a GROUP BY's answer, as Spark gives it
            printf '  time     : Spark alone %,d ms; Xolve over Spark\'s scan %,d ms; Xolve as the scan %,d ms (best of %d)%n',
                    plainMs, times["over Spark's scan"], times['as the scan'], runs
        }
        spark.stop()
    }

    /** the demo's sales data: written once per size to build/spark-sales-N, with Xolve off */
    static Path salesData(SparkSession spark, int rows) {
        Path dir = Path.of("build/spark-sales-$rows").toAbsolutePath()
        if (!Files.exists(dir.resolve('_SUCCESS'))) {
            spark.conf().set('spark.xolve.enabled', 'false')
            spark.range(rows).selectExpr('CAST(id AS INT) id', 'CAST(id % 8 AS INT) region',
                    'CAST(1 + FLOOR(RAND(1) * 20000) / 100 AS FLOAT) price',
                    'IF(RAND(2) < 0.1, NULL, CAST(1 + FLOOR(RAND(3) * 20) AS FLOAT)) qty',
                    'CAST(FLOOR(RAND(4) * 4) * 0.05 AS FLOAT) tax',
                    '50 + RAND(5) * 5 lat', '-5 + RAND(6) * 6 lon',
                    "ELEMENT_AT(ARRAY('books', 'games', 'garden', 'kitchen', 'music'), CAST(1 + FLOOR(RAND(7) * 5) AS INT)) category")
                    .write().mode('overwrite').parquet(dir.toString())
        }
        dir
    }

    /**
     * The rows (collected once, sorted, for the comparison) and the best time of {@code runs}
     * executions into Spark's no-op sink, which consumes every row without shipping it to the driver.
     */
    static List run(SparkSession spark, String sql, boolean engine, int runs, Closure beforeLast = null) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        List<String> out
        try {
            out = spark.sql(sql).collectAsList().collect { it.toString() }
        } catch (Exception e) {
            return [["ERROR ${e.class.simpleName}: ${e.message?.readLines()?.first()}".toString()], 0L]
        }
        long best = Long.MAX_VALUE
        runs.times { int i ->
            if (i == runs - 1) beforeLast?.call()
            long start = System.nanoTime()
            spark.sql(sql).write().format('noop').mode('overwrite').save()
            best = Math.min(best, System.nanoTime() - start)
        }
        [out.sort(), (best / 1e6d) as long]
    }

    static String compare(List<String> expected, List<String> actual) {
        if (expected == actual) return "identical (${String.format('%,d', expected.size())} rows)"
        String ulps = expected.size() == actual.size() ? withinUlps(expected, actual) : null
        if (ulps) return ulps
        def missing = expected - actual, extra = actual - expected
        "DIFFERENT: ${expected.size()} vs ${actual.size()} rows; e.g. Spark ${missing.take(2)} vs Xolve ${extra.take(2)}"
    }

    /**
     * Rows that differ only in floating-point values, row for row (sorted alike): how many differ and
     * by at most how many ulps; null when any other value differs. What drift looks like.
     */
    static String withinUlps(List<String> expected, List<String> actual) {
        long maxUlps = 0
        int rows = 0
        for (int i = 0; i < expected.size(); i++) {
            if (expected[i] == actual[i]) continue
            def a = expected[i].tokenize('[],'), b = actual[i].tokenize('[],')
            if (a.size() != b.size()) return null
            for (int j = 0; j < a.size(); j++) {
                if (a[j] == b[j]) continue
                if (!a[j].isDouble() || !b[j].isDouble()) return null
                double x = a[j] as double, y = b[j] as double
                maxUlps = Math.max(maxUlps, Math.abs(Double.doubleToLongBits(x) - Double.doubleToLongBits(y)))
            }
            rows++
        }
        "within ${maxUlps} ulp: ${String.format('%,d', rows)} of ${String.format('%,d', expected.size())} rows differ in their last bits (drift allowed)"
    }
}
