package org.apache.xolve.spark

import org.apache.spark.sql.SparkSession
import org.junit.jupiter.api.Test

import static org.junit.jupiter.api.Assertions.*
import static org.junit.jupiter.api.Assumptions.assumeTrue

/**
 * {@link SparkNearest} in a Spark with 19 MB of execution memory: the rows kept are more than that, so a
 * task puts its queries' rows out part way and starts again, and the answer is the same.
 */
class SparkNearestMemoryTest {
    @Test
    void outOfMemoryPutsTheRowsSoFarOutAndGoesOn() {
        assumeTrue(SparkTranslator.SparkArithmetic.PROBLEM == null, 'a Spark with other vector arithmetic (xolve-gluten)')
        def spark = SparkSession.builder().master('local[2]').appName('xolve-nearest-memory')
                .config('spark.sql.extensions', 'org.apache.xolve.spark.XolveSparkExtensions')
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
            def best = { boolean xolve ->
                spark.conf().set('spark.xolve.enabled', xolve.toString())
                spark.sql("""SELECT q, id, length(pad) AS n, left(pad, 1) AS digit FROM (SELECT q.id AS q, d.id, d.pad
                             FROM $queries q JOIN ${xolve ? docs : docs.replace('400000', '1')} d EXACT NEAREST 10 BY SIMILARITY vector_cosine_similarity(q.emb, d.emb))""".toString())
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
}
