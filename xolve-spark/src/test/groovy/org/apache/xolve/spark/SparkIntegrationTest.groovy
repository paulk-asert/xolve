package org.apache.xolve.spark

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
                .config('spark.sql.extensions', 'org.apache.xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', 'cpu')
                .config('spark.sql.ansi.enabled', 'false')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        spark.range(50_000).selectExpr('CAST(id AS INT) id', 'CAST(RAND(1) * 200 AS FLOAT) price',
                'IF(RAND(2) < 0.1, NULL, CAST(FLOOR(RAND(3) * 20) AS FLOAT)) qty', "IF(id % 3 = 0, 'a', NULL) note")
                .write().mode('overwrite').parquet(dir.resolve('t').toString())
        spark.read().parquet(dir.resolve('t').toString()).createOrReplaceTempView('t')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<String> rows(String sql, boolean xolve) {
        spark.conf().set('spark.xolve.enabled', xolve.toString())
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

    @Test
    void filterCompactsBooleansAndDoubles() {
        same('SELECT id, price > 100 AS big, CAST(price AS DOUBLE) * 1.5 AS p FROM t WHERE qty > 3')
    }

    @Test
    void refusalsKeepSparksPlan() {
        XolvePlanning.decisions.clear()
        assert rows('SELECT id * 2 AS x FROM t', false) == rows('SELECT id * 2 AS x FROM t', true)
        assert XolvePlanning.decisions.every { it.startsWith('keep') }
    }
}
