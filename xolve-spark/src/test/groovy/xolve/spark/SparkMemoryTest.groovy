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
import org.junit.jupiter.api.Test

import static org.junit.jupiter.api.Assertions.*
import static org.junit.jupiter.api.Assumptions.assumeTrue

/**
 * Nodes that keep partial results, in a Spark with little memory. First {@link SparkNearest}, in a Spark with 19 MB of execution memory: the rows kept are more than that, so a
 * task puts its queries' rows out part way and starts again, and the answer is the same.
 */
class SparkMemoryTest {
    @Test
    void outOfMemoryPutsTheRowsSoFarOutAndGoesOn() {
        assumeTrue(SparkTranslator.SparkArithmetic.PROBLEM == null, 'a Spark with other vector arithmetic (xolve-gluten)')
        def spark = SparkSession.builder().master('local[2]').appName('xolve-nearest-memory')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false').config('spark.xolve.backend', 'cpu')
                .config('spark.sql.shuffle.partitions', '2')
                .config('spark.testing.memory', String.valueOf(32L << 20)).config('spark.testing.reservedMemory', '0')
                .getOrCreate()
        try {
            spark.sparkContext().setLogLevel('ERROR')
            // nine queries' best ten, each row with 400 KB beside its vector: 36 MB
            String vector = "transform(sequence(0, 20), j -> CAST(sin(id * 12.9898 + j * 78.233) AS FLOAT))"
            String docs = "(SELECT CAST(id AS INT) id, $vector AS emb, repeat(CAST(id % 10 AS STRING), 400000) AS pad FROM range(0, 600, 1, 2))"
            String queries = "(SELECT CAST(id AS INT) id, $vector AS emb FROM range(5000, 5009, 1, 1))"
            def best = { boolean engine ->
                spark.conf().set('spark.xolve.enabled', engine.toString())
                spark.sql("""SELECT q, id, length(pad) AS n, left(pad, 1) AS digit FROM (SELECT q.id AS q, d.id, d.pad
                             FROM $queries q JOIN ${engine ? docs : docs.replace('400000', '1')} d EXACT NEAREST 10 BY SIMILARITY vector_cosine_similarity(q.emb, d.emb))""".toString())
                        .collectAsList().collect { "${it.get(0)} ${it.get(1)} ${it.get(3)}".toString() }.groupBy { it.tokenize()[0] }
            }
            long keptBefore = SparkNearest.rowsKept.get()
            long before = SparkNearest.flushes.get()
            def actual = best(true)
            assertTrue(SparkNearest.flushes.get() > before, 'no task ran out of memory')
            // the scores outlive the rows sent, so most rows are still turned away: of 600, not 600 kept
            long kept = SparkNearest.rowsKept.get() - keptBefore
            assertTrue(kept < 450, "$kept rows kept")
            assertEquals(90, actual.values().sum { it.size() })
            assertEquals(best(false), actual)
        } finally {
            spark.stop()
        }
    }

    @Test
    void aPartialAggregateOfManyGroupsPutsThemOutAndGoesOn() {
        def spark = SparkSession.builder().master('local[2]').appName('xolve-aggregate-memory')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false').config('spark.xolve.backend', 'cpu')
                .config('spark.sql.shuffle.partitions', '2')
                .config('spark.testing.memory', String.valueOf(64L << 20)).config('spark.testing.reservedMemory', '0')
                .getOrCreate()
        def dir = java.nio.file.Files.createTempDirectory('xolve-aggregate-memory')
        try {
            spark.sparkContext().setLogLevel('ERROR')
            spark.conf().set('spark.xolve.enabled', 'false')
            // 200,000 groups, each in both files and twice in each
            spark.range(0, 800_000, 1, 2).selectExpr("concat('group ', id * 7 % 200000) AS k", 'CAST(id % 1000 / 8 AS DECIMAL(12, 3)) AS x', 'CAST(id AS INT) AS id')
                    .write().mode('overwrite').parquet(dir.toString())
            spark.read().parquet(dir.toString()).createOrReplaceTempView('many')
            def best = { boolean engine ->
                spark.conf().set('spark.xolve.enabled', engine.toString())
                spark.sql('SELECT count(*) AS groups, sum(s) AS s, sum(a) AS a, min(n) AS least, max(n) AS most, sum(hash(k, s, a, n)) AS h FROM ' +
                        '(SELECT k, sum(x) AS s, avg(x) AS a, count(*) AS n FROM many WHERE id >= 0 GROUP BY k)').collectAsList()*.toString()
            }
            def expected = best(false)
            XolvePlanning.decisions.clear()
            long before = XolveBatchIterator.groupsPutOut.get()
            assertEquals(expected, best(true))
            assertTrue(XolvePlanning.decisions.any { it.startsWith('partial aggregate in Xolve') }, XolvePlanning.decisions.toString())
            assertTrue(XolveBatchIterator.groupsPutOut.get() > before, 'no task ran out of memory')
            println "groups put out early ${XolveBatchIterator.groupsPutOut.get() - before} times"
        } finally {
            spark.stop()
            dir.toFile().deleteDir()
        }
    }
}
