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
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.*
import static org.junit.jupiter.api.Assumptions.assumeTrue

/**
 * Spark 4.3's nearest-by join ({@code q JOIN d EXACT NEAREST k BY SIMILARITY ...}) with Xolve doing the
 * pairs ({@link SparkNearest}), against Spark alone: the same rows, in the same order within a query,
 * scores bit for bit. The rows have NULL vectors, NULL elements, one zero vector, one with a NaN
 * (Spark's greatest score) and one of 1e38, and the queries a NULL, a NULL element and a zero vector.
 * The scores are otherwise distinct, since Spark doesn't define which of several equal scores it
 * keeps or their order: ties have a test of their own.
 */
class SparkNearestTest {
    static SparkSession spark
    @TempDir
    static Path dir
    static final int DIM = 21, ROWS = 3000, QUERIES = 12

    static String element(String scale, int seed) { "CAST((sin((id + $seed) * 12.9898 + j * 78.233) * 43758.5453 % 1) * $scale AS FLOAT)" }

    static String vector(int seed, int nullEvery) {
        """CASE WHEN id % $nullEvery = 2 THEN NULL
                WHEN id = 5 THEN array_repeat(CAST(0 AS FLOAT), $DIM)
                WHEN id % 89 = 7 THEN transform(sequence(0, ${DIM - 1}), j -> IF(j = 3, CAST(NULL AS FLOAT), ${element('1', seed)}))
                WHEN id = 8 AND $seed = 0 THEN transform(sequence(0, ${DIM - 1}), j -> IF(j = 9, CAST('NaN' AS FLOAT), ${element('1', seed)}))
                WHEN id = 9 AND $seed = 0 THEN transform(sequence(0, ${DIM - 1}), j -> IF(j = 20, CAST(1e38 AS FLOAT), ${element('1', seed)}))
                ELSE transform(sequence(0, ${DIM - 1}), j -> ${element('IF(id % 7 = 0, 1000, 1)', seed)}) END"""
    }

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master('local[2]').appName('xolve-nearest')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', 'cpu')
                .config('spark.sql.parquet.columnarReaderBatchSize', '512')
                .config('spark.sql.shuffle.partitions', '2')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        table('docs', spark.range(0, ROWS, 1, 3).selectExpr('CAST(id AS INT) id', "IF(id % 13 = 0, NULL, concat('doc ', id)) AS name",
                'CAST(id * 1.25 AS DECIMAL(20, 2)) AS price', 'CAST(id % 5 AS INT) AS category', "${vector(0, 97)} AS emb".toString()))
        table('queries', spark.range(0, QUERIES, 1, 1).selectExpr('CAST(id AS INT) id', "concat('query ', id) AS text", "${vector(50_000, 1_000)} AS emb".toString()))
        // five distinct vectors, so every score is a tie
        table('tied', spark.range(0, 500, 1, 2).selectExpr('CAST(id AS INT) id', "transform(sequence(0, ${DIM - 1}), j -> CAST(sin(id % 5 + j) AS FLOAT)) AS emb".toString()))
        table('ragged', spark.range(0, 500, 1, 1).selectExpr('CAST(id AS INT) id', "transform(sequence(0, IF(id = 321, ${DIM - 2}, ${DIM - 1})), j -> ${element('1', 0)}) AS emb".toString()))
    }

    static void table(String name, rows) {
        rows.write().mode('overwrite').parquet(dir.resolve(name).toString())
        spark.read().parquet(dir.resolve(name).toString()).createOrReplaceTempView(name)
    }

    @BeforeEach
    void reproducible() { assumeTrue(SparkTranslator.SparkArithmetic.PROBLEM == null, 'a Spark with other vector arithmetic (xolve-gluten)') }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<List<Object>> rows(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.sql(sql).collectAsList().collect { r -> (0..<r.size()).collect { r.get(it) } }
    }

    static boolean taken() { XolvePlanning.decisions.any { it.startsWith('nearest k in Xolve') } }

    /** by text (which tells -0.0 from 0.0), grouped by the first column: the order within a query counts, that of the queries doesn't */
    static Map<String, List<String>> byQuery(List<List<Object>> rows) { new TreeMap(rows.groupBy { it[0].toString() }.collectEntries { k, v -> [k, v*.toString()] }) }

    static void same(String sql, boolean offloaded = true) {
        def expected = rows(sql, false)
        assertTrue(expected.size() > 0, "$sql: no rows to compare")
        ['true', 'false'].each { String adaptive ->
            spark.conf().set('spark.sql.adaptive.enabled', adaptive)
            XolvePlanning.decisions.clear()
            def actual = rows(sql, true)
            assertEquals(offloaded, taken(), "$sql: ${XolvePlanning.decisions}")
            assertEquals(byQuery(expected), byQuery(actual), "$sql (adaptive $adaptive)")
        }
    }

    static void refused(String sql, String reason) {
        same(sql, false)
        assertTrue(XolvePlanning.decisions.any { it.startsWith("keep Spark's nearest k") && it.contains(reason) }, XolvePlanning.decisions.toString())
    }

    static String nearest(String columns, int k, String by, String docs = 'docs', String queries = 'queries') {
        "SELECT q.id AS q, $columns FROM $queries q JOIN $docs d EXACT NEAREST $k BY $by"
    }

    static final String COSINE = 'SIMILARITY vector_cosine_similarity(q.emb, d.emb)'

    @Test
    void theThreeMetrics() {
        long before = SparkNearest.pairs.get(), odd = SparkNearest.pairsBySpark.get()
        same(nearest('d.id, vector_cosine_similarity(q.emb, d.emb) AS s', 10, COSINE))
        assertTrue(SparkNearest.pairs.get() - before > 2 * 25_000, 'scored here')
        assertTrue(SparkNearest.pairsBySpark.get() > odd, 'vectors with a NULL element are left to Spark')
        // the arguments either way round, APPROX as well as EXACT, and the least as well as the greatest
        same(nearest('d.id, vector_inner_product(q.emb, d.emb) AS s', 7, 'SIMILARITY vector_inner_product(d.emb, q.emb)', 'docs', '(SELECT * FROM queries WHERE id <> 5)'))
        same(nearest('d.id, vector_l2_distance(q.emb, d.emb) AS s', 10, 'DISTANCE vector_l2_distance(q.emb, d.emb)').replace('EXACT', 'APPROX'))
        same(nearest('d.id', 3, 'DISTANCE vector_cosine_similarity(q.emb, d.emb)'))
        same(nearest('d.id', 1, 'SIMILARITY vector_l2_distance(q.emb, d.emb)'))
    }

    @Test
    void everyColumnOfBothSidesComesThrough() {
        same(nearest('q.text, q.emb AS qe, d.id, d.name, d.price, d.category, d.emb AS de', 4, COSINE))
        // fewer rows than k, from a filter (rows rather than batches reach the node) and from a computed column
        same(nearest('d.id, d.name', 50, COSINE, '(SELECT * FROM docs WHERE id BETWEEN 100 AND 130)'))
        same(nearest('d.n', 5, COSINE, '(SELECT upper(name) AS n, emb FROM docs WHERE category = 2)'))
        // above it, the rest of a query
        same("SELECT category, count(*) AS n, min(q) AS q FROM (${nearest('d.category', 20, COSINE)}) GROUP BY category")
    }

    @Test
    void nothingToFind() {
        ["(SELECT * FROM docs WHERE emb IS NULL)", "(SELECT * FROM docs WHERE id < 0)"].each { String docs ->
            [false, true].each { assertEquals([], rows(nearest('d.id', 10, COSINE, docs), it)) }
        }
        [false, true].each { assertEquals([], rows(nearest('d.id', 10, COSINE, 'docs', '(SELECT * FROM queries WHERE id < 0)'), it)) }
    }

    @Test
    void equalScoresGiveEqualScores() {
        // which ids is Spark's to choose; how many of each score isn't
        String by = 'SIMILARITY vector_inner_product(q.emb, d.emb)', some = '(SELECT * FROM queries WHERE id < 2)'
        same(nearest('vector_inner_product(q.emb, d.emb) AS s', 130, by, 'tied', some))
        // and no row twice
        assertEquals(260, rows(nearest('d.id', 130, by, 'tied', some), true).toSet().size())
    }

    @Test
    void writtenByHand() {
        // MAX_BY(x, score, k) over a cross join, the queries broadcast from the right
        String scored = 'SELECT q.id AS q, d.id AS d, vector_cosine_similarity(q.emb, d.emb) AS s FROM docs d CROSS JOIN queries q'
        same("SELECT q, max_by(d, s, 10) AS best FROM ($scored) GROUP BY q")
        same("SELECT q, min_by(d, s, 3) AS worst FROM ($scored) GROUP BY q")
        // queries sharing a group, their rows apart, and no shuffle to bring them together: the node's rows are sorted
        String shared = scored.replace('q.id AS q', 'q.id % 3 AS q').replace('FROM docs d', 'FROM (SELECT /*+ COALESCE(1) */ * FROM docs) d')
        same("SELECT q, max_by(d, s, 10) AS best FROM ($shared) GROUP BY q")
    }

    @Test
    void aSinglePartitionNeedsNoShuffle() {
        // Spark then makes one aggregate of the two halves, or (the second time) leaves the final one straight above
        String one = "(SELECT /*+ COALESCE(1) */ id, emb FROM docs)"
        spark.conf().set('spark.xolve.enabled', 'true')
        String plan = spark.sql(nearest('d.id', 10, COSINE, one)).queryExecution().executedPlan().toString()
        assertFalse(plan.contains('Exchange hashpartitioning'), plan)
        same(nearest('d.id', 10, COSINE, one))
        refused(nearest('d.id', 10, 'DISTANCE abs(q.id * 100.5 - d.id)', one), "not by one of Spark's vector similarities")
        spark.conf().set('spark.sql.execution.combineAdjacentAggregation', 'false')
        try { same(nearest('d.id', 10, COSINE, one)) }
        finally { spark.conf().unset('spark.sql.execution.combineAdjacentAggregation') }
    }

    @Test
    void aVectorOfAnotherLengthIsSparksError() {
        [false, true].each { boolean engine ->
            def e = assertThrows(Exception) { rows(nearest('d.id', 10, COSINE, 'ragged'), engine) }
            def messages = []
            for (Throwable t = e; t != null; t = t.cause) messages << t.message
            assertTrue(messages.any { it?.contains('VECTOR_DIMENSION_MISMATCH') }, "xolve=$engine: $messages")
        }
        same(nearest('d.id', 10, COSINE, '(SELECT * FROM ragged WHERE id <> 321)'))
    }

    @Test
    void otherShapesKeepSparksPlanWithTheReason() {
        refused(nearest('d.id', 3, 'DISTANCE abs(q.id * 100.5 - d.id)'), "not by one of Spark's vector similarities")
        refused(nearest('d.id', 3, 'SIMILARITY vector_cosine_similarity(d.emb, d.emb) + d.id'), "not by one of Spark's vector similarities")
        refused(nearest('d.id', 3, COSINE).replace('JOIN', 'LEFT OUTER JOIN'), 'LeftOuter')
        // the larger side is never broadcast here, so with the queries the larger the groups are the streamed side's
        refused(nearest('d.id', 3, COSINE, '(SELECT /*+ BROADCAST */ * FROM queries)', '(SELECT * FROM docs WHERE id BETWEEN 10 AND 60)'), 'the queries must be the side Spark broadcasts')
        spark.conf().set('spark.sql.autoBroadcastJoinThreshold', '-1')
        try { refused(nearest('d.id', 3, COSINE), 'not from a join with a broadcast side') }
        finally { spark.conf().unset('spark.sql.autoBroadcastJoinThreshold') }
        spark.conf().set('spark.xolve.nearest', 'false')
        try { same(nearest('d.id', 3, COSINE), false) }
        finally { spark.conf().unset('spark.xolve.nearest') }
    }
}
