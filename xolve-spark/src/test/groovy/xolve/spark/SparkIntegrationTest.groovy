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

/** Spark SQL with and without the extension (CPU backend), compared row by row. */
class SparkIntegrationTest {
    static SparkSession spark
    @TempDir
    static Path dir

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master('local[2]').appName('xolve-test')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', 'cpu')
                .config('spark.sql.ansi.enabled', 'false')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        spark.range(50_000).selectExpr('CAST(id AS INT) id', 'CAST(RAND(1) * 200 AS FLOAT) price',
                'IF(RAND(2) < 0.1, NULL, CAST(FLOOR(RAND(3) * 20) AS FLOAT)) qty', "IF(id % 3 = 0, 'a', NULL) note",
                "IF(id % 11 = 0, NULL, ELT(CAST(id % 6 AS INT) + 1, 'books', 'games', 'garden', 'toys', 'Zoë', '50% off')) cat")
                .write().mode('overwrite').parquet(dir.resolve('t').toString())
        spark.read().parquet(dir.resolve('t').toString()).createOrReplaceTempView('t')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<String> rows(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.sql(sql).collectAsList().collect { it.toString() }.sort()
    }

    /** the same rows from Spark alone, Xolve over Spark's scan, and Xolve as the scan */
    static void same(String sql) {
        def expected = rows(sql, false)
        ['false', 'true'].each { String scan ->
            spark.conf().set('spark.xolve.scan', scan)
            XolvePlanning.decisions.clear()
            def actual = rows(sql, true)
            assert XolvePlanning.decisions.any { it.startsWith('offload') }, "not offloaded: ${XolvePlanning.decisions}"
            assert XolvePlanning.decisions.any { it.contains('Xolve scans') } == (scan == 'true'), "${XolvePlanning.decisions}"
            assert expected == actual, "spark.xolve.scan=$scan"
        }
    }

    @Test
    void projectionsWithNullsNaNAndDivision() {
        same('SELECT id, price * qty + 1 AS a, price / (qty - 5) AS b, SQRT(price - 100) > 5 AS c FROM t')
    }

    @Test
    void filterCompactsStringsAndNulls() {
        same('SELECT id, note, price * 2 AS d FROM t WHERE qty IS NULL OR price > qty * 9')
    }

    /** string predicates: tested on the host (by code when Xolve is the scan) and combined in the kernel */
    @Test
    void stringFilters() {
        [
            "SELECT id, cat, price FROM t WHERE cat = 'books' AND price > 100",
            "SELECT id FROM t WHERE cat IN ('games', 'toys', 'Zoë') OR qty IS NULL",
            "SELECT id FROM t WHERE cat LIKE 'g%' AND note IS NOT NULL",
            "SELECT id FROM t WHERE startswith(cat, '50%') OR endswith(cat, 'ë') OR contains(cat, 'arde')",
            "SELECT id, cat FROM t WHERE cat > 'garden' AND NOT (cat <> 'toys' AND price < 50)",
            "SELECT id FROM t WHERE cat IS NULL AND price > 150",
            "SELECT id, CASE WHEN cat = 'toys' THEN price ELSE 0 END AS v FROM t WHERE price > 190",
            // eleven values: Spark makes an InSet of them
            "SELECT id FROM t WHERE cat IN ('a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'books', 'Zoë', '50% off') AND qty > 15",
        ].each { same(it) }
        // the decision names the predicates as Spark wrote them
        spark.conf().set('spark.xolve.scan', 'true')
        XolvePlanning.decisions.clear()
        rows("SELECT id FROM t WHERE cat = 'books' AND price > 100", true)
        assert XolvePlanning.decisions.any { it.startsWith('offload') && it.contains("(cat == 'books')") }, "${XolvePlanning.decisions}"
    }

    @Test
    void filterCompactsBooleansAndDoubles() {
        same('SELECT id, price > 100 AS big, CAST(price AS DOUBLE) * 1.5 AS p FROM t WHERE qty > 3')
    }

    /**
     * On the GPU, a function whose device result may drift from java.lang.Math keeps the expression
     * with Spark unless spark.xolve.allowDrift=true; Xolve's CPU backend takes it either way.
     */
    @Test
    void driftSensitiveFunctionsStayOffTheGpu() {
        String sql = 'SELECT id, SIN(price) * 2 + COS(price) AS w FROM t'
        try {
            spark.conf().set('spark.xolve.backend', 'gpu')
            spark.conf().set('spark.xolve.minCost', '0')
            XolvePlanning.decisions.clear()
            assert rows(sql, true) == rows(sql, false)
            assert XolvePlanning.decisions.any { it.startsWith('keep') && it.contains('SIN') && it.contains('allowDrift') }, "${XolvePlanning.decisions}"

            spark.conf().set('spark.xolve.allowDrift', 'true')
            XolvePlanning.decisions.clear()
            rows(sql, true)
            // without a GPU in the test JVM it is then refused for that, not for drift
            assert !XolvePlanning.decisions.any { it.contains('allowDrift') }, "${XolvePlanning.decisions}"

            spark.conf().set('spark.xolve.backend', 'cpu')
            spark.conf().set('spark.xolve.allowDrift', 'false')
            same(sql)
        } finally {
            spark.conf().set('spark.xolve.backend', 'cpu')
            spark.conf().set('spark.xolve.allowDrift', 'false')
            spark.conf().unset('spark.xolve.minCost')
        }
    }

    @Test
    void refusalsKeepSparksPlan() {
        XolvePlanning.decisions.clear()
        assert rows('SELECT id * 2 AS x FROM t', false) == rows('SELECT id * 2 AS x FROM t', true)
        assert XolvePlanning.decisions.every { it.startsWith('keep') }
    }
}
