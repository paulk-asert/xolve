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
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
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
                // q22 looks for substrings in a list
                assertEquals([22], without)
            }
        } finally {
            spark.stop()
        }
    }
}
