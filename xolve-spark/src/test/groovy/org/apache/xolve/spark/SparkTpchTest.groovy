package org.apache.xolve.spark

import io.trino.tpch.TpchTable
import org.apache.spark.sql.SparkSession
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.*

/**
 * The 22 TPC-H queries ({@link SparkTpch}) at a hundredth of scale 1, with DECIMAL and with DOUBLE
 * amounts: the same answers as Spark alone, and Xolve taking part in nearly all of them.
 */
class SparkTpchTest {
    @Test
    void theSameAnswersWithXolveTakingPart(@TempDir Path dir) {
        def spark = SparkSession.builder().master('local[2]').appName('xolve-tpch-test')
                .config('spark.sql.extensions', 'org.apache.xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false').config('spark.xolve.backend', 'cpu')
                .config('spark.sql.shuffle.partitions', '2')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        try {
            [false, true].each { boolean doubles ->
                spark.conf().set('spark.xolve.enabled', 'false')
                TpchTable.tables.each { SparkTpch.table(spark, it, dir.resolve("tables-$doubles").toString(), 0.01d, doubles) }
                def without = []
                (1..22).each { int q ->
                    String sql = SparkTpch.query(spark, q)
                    spark.conf().set('spark.xolve.enabled', 'false')
                    def expected = spark.sql(sql).collectAsList()
                    spark.conf().set('spark.xolve.enabled', 'true')
                    XolvePlanning.decisions.clear()
                    def actual = spark.sql(sql).collectAsList()
                    assertTrue(SparkTpch.same(expected, actual), "q$q, DOUBLE amounts: $doubles")
                    if (!XolvePlanning.decisions.any { it.startsWith('offload') }) without << q
                }
                // q6 and q22 filter on DECIMAL values; q22 also looks for substrings in a list
                assertEquals(doubles ? [22] : [6, 22], without)
            }
        } finally {
            spark.stop()
        }
    }
}
