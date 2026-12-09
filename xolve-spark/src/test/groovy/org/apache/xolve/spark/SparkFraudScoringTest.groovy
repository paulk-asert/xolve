package org.apache.xolve.spark

import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.xolve.ai.FraudModel
import org.apache.xolve.ai.TransactionData
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/** The fraud model, as SQL, in Spark: Spark alone against Spark with the model's stage in Xolve. */
class SparkFraudScoringTest {
    static SparkSession spark
    @TempDir
    static Path dir

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master('local[2]').appName('xolve-fraud-test')
                .config('spark.sql.extensions', 'org.apache.xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', 'cpu')
                .config('spark.sql.ansi.enabled', 'false')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        TransactionData.write(dir.resolve('tx'), 25_000, 2, 7)
        spark.read().parquet(dir.resolve('tx').toString()).createOrReplaceTempView('tx')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static Map<Integer, List<Double>> byRegion(String sql, boolean xolve) {
        spark.conf().set('spark.xolve.enabled', xolve.toString())
        spark.sql(sql).collectAsList().collectEntries { Row r ->
            [r.getInt(0), (1..<r.length()).collect { ((Number) r.get(it)).doubleValue() }]
        } as Map<Integer, List<Double>>
    }

    @Test
    void theModelsStageRunsInXolveWithSparksAnswers() {
        String sql = FraudModel.load().byRegionSql('tx', 'FLOAT')
        def expected = byRegion(sql, false)
        assert expected.size() == 8
        ['false', 'true'].each { String scan ->
            spark.conf().set('spark.xolve.scan', scan)
            XolvePlanning.decisions.clear()
            def actual = byRegion(sql, true)
            assert XolvePlanning.decisions.any { it.startsWith('offload') && it.contains('tanh') }, "the model was not offloaded: ${XolvePlanning.decisions}"
            assert actual.keySet() == expected.keySet()
            expected.each { region, e ->
                def a = actual[region]
                assert a[0] == e[0], "region $region count"
                (1..<e.size()).each { int c ->
                    assert Math.abs(a[c] - e[c]) <= 1e-5 * Math.max(1d, Math.abs(e[c])), "spark.xolve.scan=$scan region $region column $c: ${a[c]} vs ${e[c]}"
                }
            }
        }
    }
}
