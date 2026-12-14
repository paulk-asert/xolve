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
 * DECIMAL under the Spark rule, against Spark alone, digit for digit: arithmetic, comparisons, CASE, SUM,
 * AVG, MIN and MAX. Xolve computes in 64 bits where a batch's values allow it and hands Spark the
 * batches where they might not, so one column has both kinds: {@code mixed} is small but for a few rows
 * of 18 digits, which fall in some batches and not in others.
 */
class SparkDecimalTest {
    static SparkSession spark
    @TempDir
    static Path dir
    static final int ROWS = 20_000

    @BeforeAll
    static void start() { start('cpu') }

    static void start(String backend) {
        spark = SparkSession.builder().master('local[2]').appName('xolve-decimal')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false').config('spark.xolve.backend', backend)
                .config('spark.sql.parquet.columnarReaderBatchSize', '1000')
                .config('spark.sql.shuffle.partitions', '2')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        spark.range(0, ROWS, 1, 2).selectExpr('CAST(id AS INT) AS id', 'CAST(id % 7 AS INT) AS g', "concat('k', id % 5) AS k",
                'CAST(IF(id % 11 = 0, NULL, (id * 37 % 20001 - 10000) / 100) AS DECIMAL(5, 2)) AS tiny',
                'CAST(IF(id % 13 = 0, NULL, (id * 7919 % 1000003 - 500000) / 100) AS DECIMAL(12, 2)) AS price',
                'CAST(IF(id % 17 = 0, NULL, id % 11 / 100) AS DECIMAL(12, 2)) AS discount',
                """CAST(CASE WHEN id % 19 = 0 THEN NULL WHEN id = 4321 THEN 999999999999999999 WHEN id = 15555 THEN -999999999999999999
                        ELSE id % 1000 END AS DECIMAL(18, 0)) AS mixed""",
                'CAST(IF(id % 23 = 0, NULL, id * 123456789012345678.901) AS DECIMAL(25, 3)) AS wide', 'id AS big')
                .write().parquet(dir.resolve('t').toString())
        spark.read().parquet(dir.resolve('t').toString()).createOrReplaceTempView('t')
        // sums that pass 38 digits: for good (a), and only until a negative value brings them back (b); and one that doesn't (c)
        // and the same just past 38 digits, where 128 bits would still hold them (e, f)
        String most = '90000000000000000000000000000000000000', some = '60000000000000000000000000000000000000'
        spark.sql("""SELECT * FROM VALUES (1, 'a', $most), (2, 'a', $most), (3, 'b', $most), (4, 'b', $most), (5, 'b', -$most), (6, 'b', -$most),
                     (7, 'c', $most), (8, 'c', -$most), (9, 'c', 5), (10, 'd', NULL),
                     (11, 'e', $some), (12, 'e', $some), (13, 'f', -$some), (14, 'f', -$some), (15, 'f', $some) AS v(id, k, x)""".toString())
                .selectExpr('id', 'k', 'CAST(x AS DECIMAL(38, 0)) AS x').coalesce(1).write().parquet(dir.resolve('huge').toString())
        spark.read().parquet(dir.resolve('huge').toString()).createOrReplaceTempView('huge')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    /** the filters and arithmetic on the device (gradle :xolve-spark:sparkDecimalGpu): whole numbers, so fp64 isn't needed */
    static void main(String[] args) {
        dir = java.nio.file.Files.createTempDirectory('xolve-spark-decimal')
        start('gpu')
        try {
            spark.conf().set('spark.xolve.minCost', '0')
            ['SELECT id, price * (1 - discount) AS net, price * (1 - discount) * (1 + discount) AS charge FROM t',
             'SELECT id FROM t WHERE discount BETWEEN 0.05 AND 0.07 AND price < 24', 'SELECT id, mixed * price AS x FROM t',
             'SELECT g, sum(price * discount) AS s, avg(price) AS a FROM t WHERE price > 0 GROUP BY g'].each {
                same(it, 'offload to gpu')
                assertTrue(XolveBatchIterator.lastRanOn.contains('tornado'), XolveBatchIterator.lastRanOn)
                println "$it: Spark's digits (${XolveBatchIterator.lastRanOn})"
            }
        } finally { stop() }
    }

    static List<String> rows(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.sql(sql).collectAsList()*.toString().sort()
    }

    /** the number of batches Spark evaluated */
    static long same(String sql, String taken = 'offload to cpu') {
        def expected = rows(sql, false)
        assertTrue(expected.size() > 0, "$sql: no rows to compare")
        XolvePlanning.decisions.clear()
        long before = XolveBatchIterator.batchesBySpark.get()
        def actual = rows(sql, true)
        assertTrue(XolvePlanning.decisions.any { it.startsWith(taken) }, "$sql: ${XolvePlanning.decisions}")
        assertEquals(expected, actual, sql)
        XolveBatchIterator.batchesBySpark.get() - before
    }

    static final String AGG = 'partial aggregate in Xolve'

    @Test
    void arithmeticIsExact() {
        assertEquals(0, same('SELECT id, price * (1 - discount) AS net, price * (1 - discount) * (1 + discount) AS charge FROM t'))
        assertEquals(0, same('SELECT id, price + tiny AS a, tiny - price AS b, -tiny AS c, price + id AS d, tiny * big AS e FROM t'))
        assertEquals(0, same("SELECT id, CASE WHEN k = 'k1' THEN price * discount WHEN tiny > 0 THEN tiny ELSE 0 END AS x, CASE WHEN g = 3 THEN price END AS y FROM t"))
        same('SELECT id, CAST(tiny AS DECIMAL(20, 6)) AS a, CAST(id AS DECIMAL(14, 3)) * discount AS b FROM t')
    }

    @Test
    void comparisonsAcrossScales() {
        same('SELECT id, price FROM t WHERE discount BETWEEN 0.05 AND 0.07 AND price < 24')
        same('SELECT id FROM t WHERE price > tiny')
        same('SELECT id FROM t WHERE price = 12.345 OR price >= 4990.500')
        same('SELECT id, wide FROM t WHERE tiny IN (1.5, -100.00, 42.42) OR mixed = 999999999999999999')
        same('SELECT id FROM t WHERE price * discount > tiny * 2.5 AND NOT (mixed <= 10)')
        same('SELECT id FROM t WHERE mixed > big')
    }

    @Test
    void batchesThatMightNotFitGoToSpark() {
        // 18 digits times 100,000: more than 64 bits, in the two batches that have such a row, of twenty
        assertEquals(2, same('SELECT id, mixed * price AS x, price AS p FROM t'))
        assertEquals(2, same("SELECT id, mixed * price AS x, k, g > 3 AS b, discount * 2 AS d FROM t WHERE mixed * 100000 > price AND k <> 'k2'"))
        assertEquals(2, same('SELECT id, k FROM t WHERE mixed * price > 1000'))
        assertEquals(2, same('SELECT g, sum(mixed * price) AS s, avg(mixed * price) AS a, min(mixed * price) AS lo, max(mixed * price) AS hi, count(mixed * price) AS n FROM t GROUP BY g', AGG))
        assertEquals(2, same('SELECT k, sum(mixed * price) AS s FROM t WHERE mixed * price <> 5 GROUP BY k', AGG))
        assertEquals(2, same('SELECT sum(mixed * price) AS s FROM t', AGG))
    }

    @Test
    void aggregates() {
        same('SELECT k, g, sum(price) AS s, avg(price) AS a, min(price) AS lo, max(price) AS hi, count(price) AS n, sum(price * (1 - discount)) AS net FROM t WHERE id > 5 GROUP BY k, g', AGG)
        same('SELECT sum(tiny) AS s, avg(tiny) AS a, min(tiny) AS lo, max(tiny) AS hi FROM t WHERE id < 15000', AGG)   // Spark sums these as BIGINT
        same('SELECT g, sum(mixed) AS s, avg(mixed) AS a, min(mixed) AS lo, max(mixed) AS hi FROM t WHERE id > 1 GROUP BY g', AGG)
        same('SELECT g, sum(wide) AS s, avg(wide) AS a, min(wide) AS lo, max(wide) AS hi FROM t WHERE id > 1 GROUP BY g', AGG)
        same('SELECT tiny, count(*) AS n, sum(price) AS s FROM t WHERE id > 1 GROUP BY tiny', AGG)
        same('SELECT discount, k, count(*) AS n, max(tiny) AS m FROM t WHERE id > 1 GROUP BY discount, k', AGG)
        // no rows, and nothing but NULLs
        same('SELECT sum(price) AS s, avg(price) AS a, min(price) AS lo FROM t WHERE id < 0', AGG)
        same('SELECT g, sum(price) AS s, avg(price) AS a, max(wide) AS hi FROM t WHERE price IS NULL AND wide IS NULL GROUP BY g', AGG)
    }

    @Test
    void sumsStraightOverATable() {
        // nothing to filter or compute: the columns go to the aggregate as they are, by default too
        ['cpu', 'gpu'].each { String backend ->
            spark.conf().set('spark.xolve.backend', backend)
            try {
                same('SELECT g, sum(price) AS s, avg(wide) AS a, count(tiny) AS n FROM t GROUP BY g', AGG)
                same('SELECT k, tiny, sum(price) AS s FROM t GROUP BY k, tiny', AGG)
                same('SELECT sum(price) AS s, max(mixed) AS m FROM (SELECT price, mixed, k FROM t)', AGG)
                // what Spark is quick at stays with it: a BIGINT sum, a MAX
                ['SELECT g, sum(id) AS s FROM t GROUP BY g', 'SELECT g, max(price) AS m FROM t GROUP BY g'].each {
                    XolvePlanning.decisions.clear()
                    def actual = rows(it, true)
                    assertFalse(XolvePlanning.decisions.any { it.startsWith('offload') }, "$it: ${XolvePlanning.decisions}")
                    assertEquals(rows(it, false), actual)
                }
            } finally { spark.conf().set('spark.xolve.backend', 'cpu') }
        }
    }

    @Test
    void aRepeatedSubqueryIsComputedOnce() {
        def reused = { String sql, boolean engine ->
            spark.conf().set('spark.xolve.enabled', engine.toString())
            def ds = spark.sql(sql)
            ds.collectAsList()
            String plan = ds.queryExecution().executedPlan().toString().split('== Initial Plan ==')[0]
            assertEquals(engine, plan.contains('Xolve'), plan)
            plan.contains('ReusedExchange')
        }
        // the same aggregate twice: over the table, over an expression, over a filter with a string test
        ["SELECT g, sum(price) AS s FROM t GROUP BY g", "SELECT g, sum(price * (1 - discount)) AS s FROM t WHERE id > 5 GROUP BY g",
         "SELECT g, avg(price) AS s FROM t WHERE k = 'k1' AND price > 10 GROUP BY g"].each { String sub ->
            ['true', 'false'].each { String adaptive ->
                spark.conf().set('spark.sql.adaptive.enabled', adaptive)
                try {
                    String twice = "SELECT a.g, a.s, b.s AS t FROM ($sub) a JOIN ($sub) b ON a.g = b.g"
                    same(twice, AGG)
                    assertTrue(reused(twice, false), "Spark alone: $twice")
                    assertTrue(reused(twice, true), "with Xolve: $twice (adaptive $adaptive)")
                    // nearly the same is not the same
                    ['id > 5': 'id > 6', "'k1'": "'k2'", 'price * (1 - discount)': 'price * (1 + discount)', 'sum(price) AS': 'sum(tiny * 1.00) AS', 'avg(price)': 'sum(price)'].each { String x, String y ->
                        if (!sub.contains(x)) return
                        String other = "SELECT a.g, a.s, b.s AS t FROM ($sub) a JOIN (${sub.replace(x, y)}) b ON a.g = b.g"
                        same(other, AGG)
                        assertFalse(reused(other, true), other)
                    }
                } finally { spark.conf().unset('spark.sql.adaptive.enabled') }
            }
        }
    }

    @Test
    void sumsPast38Digits() {
        String sql = 'SELECT k, sum(x) AS s, count(x) AS n FROM huge WHERE id > 0 GROUP BY k', avg = 'SELECT k, avg(x) AS a, max(x) AS m, min(x) AS l FROM huge WHERE id > 0 GROUP BY k'
        spark.conf().set('spark.sql.ansi.enabled', 'false')
        try {
            same(sql, AGG)
            ['[a,null,2]', '[b,null,4]', '[e,null,2]', '[f,null,3]'].each { assertTrue(rows(sql, true).contains(it), rows(sql, true).toString()) }
            same(avg, AGG)
        } finally { spark.conf().unset('spark.sql.ansi.enabled') }
        // in ANSI mode, Spark's default, an error, and Spark's own
        [false, true].each { boolean engine ->
            def e = assertThrows(Exception) { rows(sql, engine) }
            def messages = []
            for (Throwable t = e; t != null; t = t.cause) messages << t.message
            assertTrue(messages.any { it?.contains('ARITHMETIC_OVERFLOW') || it?.contains('NUMERIC_VALUE_OUT_OF_RANGE') || it?.contains('verflow') }, "xolve=$engine: $messages")
        }
        same("SELECT k, sum(x) AS s FROM huge WHERE id BETWEEN 7 AND 10 GROUP BY k", AGG)
    }

    @Test
    void theDefaultSettingsTakeTheSumsSparkIsSlowAt() {
        // backend=gpu is the default; there is no GPU runtime in this JVM, and these are too cheap for one
        spark.conf().set('spark.xolve.backend', 'gpu')
        try {
            same('SELECT g, sum(price * (1 - discount)) AS s, avg(price) AS a FROM t WHERE id > 5 GROUP BY g', 'offload to cpu')
            assertTrue(XolvePlanning.decisions.any { it.startsWith(AGG) }, XolvePlanning.decisions.toString())
            // what Spark is quick at stays with it: short DECIMALs (summed as BIGINT), DOUBLEs, filters
            ['SELECT g, sum(tiny) AS s FROM t WHERE id > 5 GROUP BY g', 'SELECT g, sum(CAST(id AS DOUBLE)) AS s, max(price) AS m FROM t WHERE id > 5 GROUP BY g',
             'SELECT id FROM t WHERE price > 10'].each {
                XolvePlanning.decisions.clear()
                def actual = rows(it, true)
                assertFalse(XolvePlanning.decisions.any { it.startsWith('offload') }, "$it: ${XolvePlanning.decisions}")
                assertEquals(rows(it, false), actual)
            }
        } finally { spark.conf().set('spark.xolve.backend', 'cpu') }
    }

    @Test
    void joinsCarryDecimals() {
        String d = "(SELECT id AS n, tiny AS t2, price AS p2, concat('row ', id) AS name FROM t WHERE id < 900)"
        same("SELECT t.id, t.tiny, t.price, t.mixed, d.t2, d.p2, d.name FROM t JOIN $d d ON t.mixed = d.n", 'keep')   // a DECIMAL key is Spark's
        same("SELECT t.id, t.tiny, t.price, t.mixed, d.t2, d.p2, d.name FROM t LEFT JOIN $d d ON t.id = d.n", 'offload join')
        same("SELECT t.id, t.price, d.p2 FROM t JOIN (SELECT id % 50 AS n, price AS p2 FROM t WHERE id < 300) d ON t.id = d.n", 'offload join')
    }

    @Test
    void whatRoundsIsSparksWithTheReason() {
        [['SELECT id, price / 3 AS x FROM t', 'DIVIDE'], ['SELECT id, CAST(price AS DECIMAL(10, 1)) AS x FROM t', 'CAST from decimal(12,2) to decimal(10,1)'],
         ['SELECT id, wide * 1.5 AS x FROM t', 'more than 18 digits'], ['SELECT id, CAST(price AS DOUBLE) * 2 AS x FROM t', 'DECIMAL converted to DOUBLE'],
         ['SELECT id, CAST(tiny AS DECIMAL(30, 16)) * CAST(price AS DECIMAL(30, 16)) AS x FROM t', 'which rounds'],
         ['SELECT id, round(price, 1) AS x FROM t', 'ROUND']].each { String sql, String reason ->
            def expected = rows(sql, false)
            XolvePlanning.decisions.clear()
            assertEquals(expected, rows(sql, true), sql)
            assertTrue(XolvePlanning.decisions.any { it.startsWith('keep') && it.contains(reason) }, "$sql: ${XolvePlanning.decisions}")
        }
    }
}
