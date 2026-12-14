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
import xolve.spark.XolvePlanning
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/**
 * Spark 4.2 with Apache Gluten's plugin and Xolve as Gluten's backend: no spark.sql.extensions of
 * Xolve's own, Gluten finds the backend and injects its rule. Each query runs with Xolve's offload
 * off (Spark alone, Gluten idle) and on, and the rows must be identical.
 */
class XolveGlutenTest {
    static SparkSession spark
    @TempDir
    static Path dir

    @BeforeAll
    static void start() {
        spark = GlutenSqlComparison.session('cpu')
        spark.conf().set('spark.xolve.enabled', 'false')
        spark.range(60_000).selectExpr('CAST(id AS INT) id', 'CAST(RAND(1) * 200 AS FLOAT) price',
                'IF(RAND(2) < 0.1, NULL, CAST(FLOOR(RAND(3) * 20) AS FLOAT)) qty', "IF(id % 3 = 0, 'a', NULL) note")
                .write().mode('overwrite').parquet(dir.resolve('t').toString())
        spark.read().parquet(dir.resolve('t').toString()).createOrReplaceTempView('t')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<String> rows(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.sql(sql).collectAsList().collect { it.toString() }.sort()
    }

    static String plan(String sql) {
        spark.conf().set('spark.xolve.enabled', 'true')
        spark.sql(sql).queryExecution().executedPlan().toString()
    }

    @Test
    void glutenLoadsXolveAsItsBackend() {
        def components = scala.jdk.javaapi.CollectionConverters.asJava(org.apache.gluten.component.Component.sorted())*.name()
        assert components == ['xolve'], "Gluten's components: $components"
    }

    @Test
    void offloadedThroughGlutenWithIdenticalResults() {
        ['SELECT id, price * qty + 1 AS a, SQRT(price) AS s FROM t WHERE qty IS NULL OR price > qty * 9',
         'SELECT id, note, price * 2 AS d, price > 100 AS big FROM t WHERE qty > 3'].each { String sql ->
            XolvePlanning.decisions.clear()
            spark.conf().set('spark.sql.ansi.enabled', 'false')
            def expected = rows(sql, false), actual = rows(sql, true)
            assert XolvePlanning.decisions.any { it.startsWith('offload') }, "not offloaded: ${XolvePlanning.decisions}\n${plan(sql)}"
            assert expected == actual, sql
            assert plan(sql).contains('XolveScan'), plan(sql)
        }
    }
}
