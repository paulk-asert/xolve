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

import static org.junit.jupiter.api.Assertions.*

/**
 * Spark 4.3's vector functions (VECTOR_COSINE_SIMILARITY, VECTOR_INNER_PRODUCT, VECTOR_L2_DISTANCE)
 * run by Spark alone and by Xolve's kernels, compared row by row and bit for bit: Xolve computes them
 * in Spark's arithmetic. The vectors have 21 dimensions (two blocks of eight and a tail), and among
 * them are NULL vectors, zero vectors (a NULL cosine), vectors with a NULL element (evaluated by
 * Spark) and, in a second table, one of the wrong length (Spark's error, where Spark raises it).
 */
class SparkVectorTest {
    static SparkSession spark
    @TempDir
    static Path dir
    static final int DIM = 21
    static String Q, Q2

    /** a pseudo-random float per (id, j), from SQL alone so Spark writes the table itself */
    static String element(String scale) { "CAST((sin(id * 12.9898 + j * 78.233) * 43758.5453 % 1) * $scale AS FLOAT)" }

    @BeforeAll
    static void start() { start('cpu') }

    static void start(String backend) {
        spark = SparkSession.builder().master('local[2]').appName('xolve-vectors')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', backend)
                .config('spark.sql.shuffle.partitions', '2')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        String scale = 'IF(id % 7 = 0, 1000, 1)'
        String emb = """CASE WHEN id % 97 = 0 THEN NULL
                             WHEN id % 211 = 5 THEN array_repeat(CAST(0 AS FLOAT), $DIM)
                             WHEN id % 89 = 7 THEN transform(sequence(0, ${DIM - 1}), j -> IF(j = 3, CAST(NULL AS FLOAT), ${element(scale)}))
                             ELSE transform(sequence(0, ${DIM - 1}), j -> ${element(scale)}) END"""
        spark.range(20_000).selectExpr('CAST(id AS INT) id', 'CAST(id % 5 AS INT) category', "$emb AS emb".toString())
                .write().mode('overwrite').parquet(dir.resolve('docs').toString())
        spark.read().parquet(dir.resolve('docs').toString()).createOrReplaceTempView('docs')
        // one row of 20 dimensions among 21s
        spark.range(3000).selectExpr('CAST(id AS INT) id',
                "transform(sequence(0, IF(id = 1234, ${DIM - 2}, ${DIM - 1})), j -> ${element('1')}) AS emb".toString())
                .write().mode('overwrite').parquet(dir.resolve('ragged').toString())
        spark.read().parquet(dir.resolve('ragged').toString()).createOrReplaceTempView('ragged')
        def rnd = new Random(5)
        Q = "array(${(0..<DIM).collect { String.format('%.6fF', rnd.nextGaussian()) }.join(', ')})"
        Q2 = "array(${(0..<DIM).collect { String.format('%.6fF', rnd.nextGaussian() * 3) }.join(', ')})"
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<List<Object>> rows(String sql, boolean engine, boolean ordered = false) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        def rs = spark.sql(sql).collectAsList().collect { r -> (0..<r.size()).collect { r.get(it) } }
        ordered ? rs : rs.sort { it.toString() }
    }

    /**
     * Whether this Spark computes its vector functions as Spark 4.3 does: Spark 4.2 (xolve-gluten runs
     * these tests on it) summed in float, so there they must stay with Spark, with the reason
     */
    static final boolean REPRODUCED = SparkTranslator.SparkArithmetic.PROBLEM == null

    /** Spark alone and with Xolve: the same rows, floats bit for bit */
    static void same(String sql, boolean offloaded = true, boolean ordered = false) {
        offloaded = offloaded && REPRODUCED
        def expected = rows(sql, false, ordered)
        XolvePlanning.decisions.clear()
        def actual = rows(sql, true, ordered)
        assertEquals(offloaded, XolvePlanning.decisions.any { it.startsWith('offload') }, "$sql: ${XolvePlanning.decisions}")
        assertEquals(expected.size(), actual.size(), sql)
        assertTrue(expected.size() > 0, "$sql: no rows to compare")
        expected.eachWithIndex { List<Object> e, int i ->
            def a = actual[i]
            e.eachWithIndex { Object v, int c ->
                if (v instanceof Float) assertEquals(Float.floatToRawIntBits((float) v), Float.floatToRawIntBits((float) a[c]), "$sql row $i: $e vs $a")
                else if (v instanceof Double) assertTrue(Math.abs((double) v - (double) a[c]) <= 1e-12 * Math.max(1d, Math.abs((double) v)), "$sql row $i: $e vs $a")
                else assertEquals(v, a[c], "$sql row $i: $e vs $a")
            }
        }
    }

    /**
     * Spark alone and with Xolve: the same rows, floats within tolerance(row, column): in float, a
     * dot product's error scales with the vectors' norms, not with the (cancelled) result
     */
    static void close(String sql, groovy.lang.Closure<Double> tolerance) {
        def expected = rows(sql, false)
        XolvePlanning.decisions.clear()
        def actual = rows(sql, true)
        assert XolvePlanning.decisions.any { it.startsWith('offload to gpu') }, "$sql: ${XolvePlanning.decisions}"
        assert expected.size() == actual.size()
        expected.eachWithIndex { List<Object> e, int i ->
            e.eachWithIndex { Object v, int c ->
                def a = actual[i][c]
                if (v instanceof Float) assert Math.abs((float) v - (float) a) <= tolerance(e, c), "$sql row $i: $e vs ${actual[i]}"
                else assert v == a, "$sql row $i: $e vs ${actual[i]}"
            }
        }
    }

    /**
     * On the device (gradle :xolve-spark:sparkVectorGpu): with fp64, Spark's cosine and inner product
     * bit for bit; without (Apple GPUs), refused, and with spark.xolve.allowDrift=true computed in
     * float, in a projection only.
     */
    static void main(String[] args) {
        dir = java.nio.file.Files.createTempDirectory('xolve-spark-vectors')
        start('gpu')
        spark.conf().set('spark.xolve.minCost', '0')
        String projection = "SELECT id, vector_cosine_similarity(emb, $Q) AS c, vector_inner_product(emb, $Q) AS d FROM docs"
        String filter = "SELECT id FROM docs WHERE vector_cosine_similarity(emb, $Q) > 0.3"
        try {
            XolvePlanning.decisions.clear()
            rows(projection, true)
            if (XolvePlanning.decisions.any { it.startsWith('offload to gpu') }) {
                same(projection)
                same(filter)
                println "the device has fp64: Spark's similarities bit for bit (${XolveBatchIterator.lastRanOn})"
            } else {
                assert XolvePlanning.decisions.any { it.contains('no fp64') }, XolvePlanning.decisions.toString()
                println "no fp64: ${XolvePlanning.decisions.find { it.contains('no fp64') }}"
                spark.conf().set('spark.xolve.allowDrift', 'true')
                // each vector's norm, from Spark alone, and the query's
                Map<Object, Double> norms = rows('SELECT id, vector_norm(emb, 2.0F) FROM docs', false).collectEntries { [it[0], it[1] == null ? 0d : (double) (float) it[1]] }
                double qn = (rows("SELECT vector_norm($Q, 2.0F)", false)[0][0] as float) as double
                close(projection) { List<Object> row, int c -> c == 1 ? 1e-5d : 1e-6d * Math.max(1d, norms[row[0]] * qn) }
                assert XolvePlanning.decisions.any { it.contains('spark-float-cosine') }, XolvePlanning.decisions.toString()
                println "allowDrift: ${XolvePlanning.decisions.find { it.startsWith('offload') }} (${XolveBatchIterator.lastRanOn})"
                // the best ten, as Spark orders Xolve's scores: the same rows as Spark's own
                same("SELECT id FROM docs ORDER BY vector_cosine_similarity(emb, $Q) DESC NULLS LAST, id LIMIT 10", true, true)
                assert XolvePlanning.decisions.any { it.startsWith('top k in Xolve') }, XolvePlanning.decisions.toString()
                println "allowDrift, the best ten: ${XolvePlanning.decisions.find { it.startsWith('top k') }}"
                same(filter, false)
                println "allowDrift, a filter: ${XolvePlanning.decisions.find { it.startsWith('keep') }}"
            }
            println 'Spark vector similarities on the device: as expected'
        } finally {
            stop()
        }
    }

    @Test
    void similaritiesInAProjectionAreSparksBitForBit() {
        long before = XolveBatchIterator.rowsBySpark.get()
        same("SELECT id, vector_cosine_similarity(emb, $Q) AS c, vector_inner_product(emb, $Q) AS d, vector_l2_distance($Q, emb) AS l FROM docs")
        if (!REPRODUCED) {
            assertTrue(XolvePlanning.decisions.any { it.contains('computes vectorCosineSimilarity differently from Spark 4.3') }, XolvePlanning.decisions.toString())
            return
        }
        assertTrue(XolvePlanning.decisions.any { it.contains('spark-cosine(emb, query[21])') }, XolvePlanning.decisions.toString())
        // the rows with a NULL element went to Spark: 20,000 / 89, less those with a NULL vector
        assertTrue(XolveBatchIterator.rowsBySpark.get() - before >= 200, "${XolveBatchIterator.rowsBySpark.get() - before} rows by Spark")
        // and some cosines are NULL (zero vectors), as in Spark
        assertTrue(rows("SELECT id FROM docs WHERE emb IS NOT NULL AND vector_cosine_similarity(emb, $Q) IS NULL", true).size() > 50)
    }

    @Test
    void aFilterAndArithmeticOnTheScore() {
        same("SELECT id, category FROM docs WHERE vector_cosine_similarity(emb, $Q) > 0.3 AND category = 2")
        same("SELECT id, 1 - vector_cosine_similarity($Q2, emb) AS distance FROM docs WHERE vector_l2_distance(emb, $Q2) < 1000")
    }

    @Test
    void theBestTenAndAnAggregate() {
        same("SELECT id, vector_cosine_similarity(emb, $Q) AS s FROM docs ORDER BY s DESC NULLS LAST, id LIMIT 10", true, true)
        same("SELECT category, count(*) AS n, max(vector_inner_product(emb, $Q)) AS best FROM docs WHERE category < 4 GROUP BY category")
    }

    @Test
    void aVectorOfTheWrongLengthIsSparksErrorWhereSparkRaisesIt() {
        // Spark filters row 1234 out before the similarity: no error, from either
        long before = XolveBatchIterator.rowsBySpark.get()
        same("SELECT id, vector_cosine_similarity(emb, $Q) AS s FROM ragged WHERE id <> 1234")
        assertEquals(REPRODUCED ? 1 : 0, XolveBatchIterator.rowsBySpark.get() - before)
        // and where Spark evaluates it, its error, from both
        ['false', 'true'].each { String engine ->
            spark.conf().set('spark.xolve.enabled', engine)
            def e = assertThrows(Exception) { spark.sql("SELECT id, vector_inner_product(emb, $Q) AS s FROM ragged").collectAsList() }
            def messages = []
            for (Throwable t = e; t != null; t = t.cause) messages << t.message
            assertTrue(messages.any { it?.contains('VECTOR_DIMENSION_MISMATCH') }, "xolve=$engine: $messages")
        }
    }

    @Test
    void otherShapesKeepSparksOperatorWithTheReason() {
        same("SELECT id, vector_cosine_similarity(emb, emb) AS s FROM docs", false)
        if (!REPRODUCED) return
        assertTrue(XolvePlanning.decisions.any { it.contains('VECTOR_COSINE_SIMILARITY between an ARRAY<FLOAT> column and a constant') }, XolvePlanning.decisions.toString())
        same("SELECT id, vector_norm(emb, 2.0F) AS n FROM docs", false)
        assertTrue(XolvePlanning.decisions.any { it.contains('VECTOR_NORM: not one of') }, XolvePlanning.decisions.toString())
        same("SELECT id FROM docs WHERE emb IS NULL AND category = 1", false)
        assertTrue(XolvePlanning.decisions.any { it.contains('emb: an ARRAY<FLOAT> column that no vector similarity reads') }, XolvePlanning.decisions.toString())
    }
}
