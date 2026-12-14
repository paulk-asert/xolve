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

import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import xolve.ai.FraudModel
import xolve.ai.TransactionData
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
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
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

    static Map<Integer, List<Double>> byRegion(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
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
