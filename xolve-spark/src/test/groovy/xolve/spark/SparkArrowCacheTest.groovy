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

/**
 * Xolve over Spark 4.3's Arrow cache (ArrowCachedBatchSerializer): the cached columns arrive as
 * ArrowColumnVectors and are staged buffer to buffer, NULLs included; the rows are Spark alone's,
 * with and without single-task execution.
 */
class SparkArrowCacheTest {
    static SparkSession spark

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master('local[2]').appName('xolve-arrow-cache')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.sql.cache.serializer', 'org.apache.spark.sql.execution.columnar.ArrowCachedBatchSerializer')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', 'cpu')
                .config('spark.sql.ansi.enabled', 'false')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        spark.range(30_000).selectExpr('CAST(id AS INT) id', 'CAST(RAND(1) * 200 AS FLOAT) price',
                'IF(RAND(2) < 0.1, NULL, CAST(FLOOR(RAND(3) * 20) AS FLOAT)) qty',
                "IF(id % 7 = 0, NULL, ELT(CAST(id % 3 AS INT) + 1, 'books', 'games', 'garden')) cat")
                .cache().createOrReplaceTempView('t')
        spark.table('t').count()
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<String> rows(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.sql(sql).collectAsList().collect { it.toString() }.sort()
    }

    @Test
    void xolveReadsTheArrowCacheNullsAndAll() {
        ['false', 'true'].each { String single ->
            spark.conf().set('spark.sql.optimizer.singleTaskExecution.enabled', single)
            [
                'SELECT id, price * qty + 1 AS a FROM t WHERE qty IS NULL OR price > qty * 9',
                "SELECT cat, SUM(price * qty) AS s, COUNT(*) AS n FROM t WHERE cat IN ('books', 'garden') OR qty IS NULL GROUP BY cat",
            ].each { String sql ->
                XolvePlanning.decisions.clear()
                XolveBatchIterator.inputVectors.clear()
                XolveBatchIterator.arrowStaged.set(0)
                assert rows(sql, true) == rows(sql, false), "singleTask=$single: $sql"
                assert XolvePlanning.decisions.any { it.startsWith('offload') }, "${XolvePlanning.decisions}"
                assert XolveBatchIterator.inputVectors == ['ArrowColumnVector'] as Set
                assert XolveBatchIterator.arrowStaged.get() > 0
            }
        }
    }
}
