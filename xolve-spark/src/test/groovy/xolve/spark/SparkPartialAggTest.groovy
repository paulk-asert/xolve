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
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/**
 * Spark's partial aggregate done inside Xolve's node (SparkPartialAgg): every query gives the rows
 * Spark's own partial aggregate gives over the same input, to the bit, over Spark's scan and as the
 * scan; over Spark's scan, those are Spark alone's rows too.
 */
class SparkPartialAggTest {
    static SparkSession spark
    @TempDir
    static Path dir

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master('local[2]').appName('xolve-agg-test')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', 'cpu')
                .config('spark.sql.shuffle.partitions', '3')
                // Spark's own scan reads a partition per file, as Xolve's does: the same partial sums, in the same order
                .config('spark.sql.files.openCostInBytes', String.valueOf(1L << 30))
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        // keys with NULLs, empty and long (more than 8 bytes) strings; values with NULLs, NaN and -0.0
        spark.range(60_000).repartition(3).selectExpr('CAST(id AS INT) id',
                'IF(id % 11 = 0, NULL, CAST(id % 6 AS INT)) grp',
                "CASE id % 5 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'kitchen' WHEN 3 THEN 'garden furniture' ELSE 'kitchenware' END cat",
                "CASE WHEN id % 97 = 0 THEN CAST('NaN' AS FLOAT) WHEN id % 89 = 0 THEN CAST(-0.0 AS FLOAT) ELSE CAST(RAND(1) * 200 - 50 AS FLOAT) END price",
                'IF(RAND(2) < 0.1, NULL, CAST(FLOOR(RAND(3) * 20) AS FLOAT)) qty',
                'RAND(4) * 1000 - 500 d')
                .write().mode('overwrite').parquet(dir.resolve('t').toString())
        spark.read().parquet(dir.resolve('t').toString()).createOrReplaceTempView('t')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<String> rows(String sql, boolean engine, boolean partialAgg) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.conf().set('spark.xolve.partialAgg', partialAgg.toString())
        spark.sql(sql).collectAsList().collect { it.toString() }.sort()
    }

    /** Xolve's partial aggregate gives Spark's rows exactly, and ran: over Spark's scan and as the scan */
    static void same(String sql, boolean ansi = true) {
        spark.conf().set('spark.sql.ansi.enabled', ansi.toString())
        def alone = rows(sql, false, false)
        ['false', 'true'].each { String scan ->
            spark.conf().set('spark.xolve.scan', scan)
            def sparks = rows(sql, true, false)
            XolvePlanning.decisions.clear()
            def xolves = rows(sql, true, true)
            assert XolvePlanning.decisions.any { it.startsWith('partial aggregate in Xolve') }, "not taken: ${XolvePlanning.decisions}"
            assert xolves == sparks, "scan=$scan: Xolve's partial aggregate against Spark's over the same input"
            // as the scan, Xolve's partitions (a file each, by path) may come in another order than
            // Spark's (by size), so a final sum of doubles can differ in its last bits from Spark alone's
            if (scan == 'false') assert xolves == alone, "scan=$scan: against Spark alone"
        }
    }

    @Test
    void stringKeysWithNullsEmptyAndLongStrings() {
        same('SELECT cat, SUM(price * 2) s, COUNT(*) n, COUNT(qty) q, AVG(qty) a, MIN(price * 2) lo, MAX(price * 2) hi ' +
                'FROM t WHERE id > 100 AND price < 140 GROUP BY cat')
    }

    /** a string filter, tested on the host (by code as the scan), before the partial aggregate */
    @Test
    void stringFiltersBeforeThePartialAggregate() {
        same("SELECT grp, SUM(price * 2) s, COUNT(*) n FROM t WHERE cat LIKE 'kitchen%' AND qty > 3 GROUP BY grp")
        same("SELECT cat, COUNT(*) n, MAX(price * 2) hi FROM t WHERE cat <> '' OR grp = 2 GROUP BY cat")
    }

    @Test
    void intKeysAndIntegerSums() {
        same('SELECT grp, SUM(id) s, MIN(id) lo, MAX(id) hi, AVG(id) a, SUM(price * 2) p FROM t WHERE price > 0 GROUP BY grp')
        same('SELECT grp, SUM(id) s, COUNT(qty) q FROM t WHERE price > 0 GROUP BY grp', false)
    }

    @Test
    void doublesWithNaNAndNegativeZero() {
        same('SELECT grp, SUM(price + d) s, MIN(price + 0.0) lo, MAX(price + 0.0) hi, AVG(d * 2) a FROM t WHERE qty IS NOT NULL OR id > 30000 GROUP BY grp')
    }

    @Test
    void severalKeys() {
        same('SELECT grp, cat, SUM(price * qty) s, COUNT(*) n FROM t WHERE id > 20 GROUP BY grp, cat')
    }

    @Test
    void globalAggregatesIncludingNoRows() {
        same('SELECT SUM(price * 2) s, COUNT(*) n, MAX(qty + 1) m FROM t WHERE qty > 4')
        same('SELECT SUM(price * 2) s, COUNT(*) n, MIN(qty + 1) m, AVG(d + 1) a FROM t WHERE price > 1000000')
    }

    @Test
    void whatItCantDoKeepsSparksOperator() {
        spark.conf().set('spark.sql.ansi.enabled', 'true')
        ['SELECT price * 2 AS p2, COUNT(*) n FROM t WHERE id > 5 GROUP BY price * 2': 'group key',
         'SELECT grp, STDDEV(price * 2) sd FROM t WHERE id > 5 GROUP BY grp': 'stddev'].each { String sql, String why ->
            ['false', 'true'].each { String scan ->
                spark.conf().set('spark.xolve.scan', scan)
                def alone = rows(sql, false, false)
                XolvePlanning.decisions.clear()
                assert rows(sql, true, true) == alone
                assert !XolvePlanning.decisions.any { it.startsWith('partial aggregate in Xolve') }, "${XolvePlanning.decisions}"
                if (why) assert XolvePlanning.decisions.any { it.startsWith("keep Spark's partial aggregate") && it.contains(why) }, "${XolvePlanning.decisions}"
            }
        }
    }
}
