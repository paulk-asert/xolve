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
 * Spark's ORDER BY ... LIMIT over a Xolve node ({@link SparkTopK}): the same rows in the same order as
 * Spark alone, with far fewer of them reaching Spark's node. The values have what makes ordering hard:
 * NaN, both zeros, infinities, NULLs, the extreme integers, and few distinct values (ties). Each
 * ORDER BY ends with the unique id, so there is one right answer.
 */
class SparkTopKTest {
    static SparkSession spark
    @TempDir
    static Path dir
    static final int ROWS = 60_000

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master('local[2]').appName('xolve-topk')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', 'cpu')
                .config('spark.xolve.batchSize', '4096')
                .config('spark.sql.parquet.columnarReaderBatchSize', '1024')
                .config('spark.sql.shuffle.partitions', '2')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        String odd = '''CASE id % 997 WHEN 1 THEN NULL WHEN 2 THEN double('NaN') WHEN 3 THEN double('Infinity')
                        WHEN 4 THEN double('-Infinity') WHEN 5 THEN 0.0D WHEN 6 THEN -0.0D'''
        spark.range(0, ROWS, 1, 3).selectExpr('CAST(id AS INT) id',
                "$odd ELSE sin(id * 12.9898) * 1000 END AS d".toString(),
                "CAST($odd ELSE sin(id * 78.233) * 100 END AS FLOAT) AS f".toString(),
                'CAST(CASE WHEN id % 991 = 1 THEN NULL WHEN id = 77 THEN -2147483648 WHEN id = 78 THEN 2147483647 ELSE id * 7919 % 100003 END AS INT) AS i',
                'CASE WHEN id % 983 = 1 THEN NULL WHEN id = 79 THEN -9223372036854775808 WHEN id = 80 THEN 9223372036854775807 ELSE id * 7919 % 100003 END AS l',
                'CAST(id % 5 AS DOUBLE) AS tied', 'CAST(id AS DOUBLE) AS rising',
                "date_add(DATE'2020-01-01', CAST(id * 31 % 4001 AS INT)) AS day", "concat('row ', id) AS name")
                .write().mode('overwrite').parquet(dir.resolve('t').toString())
        spark.read().parquet(dir.resolve('t').toString()).createOrReplaceTempView('t')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<List<Object>> rows(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.sql(sql).collectAsList().collect { r -> (0..<r.size()).collect { r.get(it) } }
    }

    /** the same answer in order, with Xolve as the scan and over Spark's; returns the rows that reached Spark's node (the fewest) */
    static long same(String sql, boolean pruned = true) {
        def expected = rows(sql, false)
        assertTrue(expected.size() > 0, "$sql: no rows to compare")
        long fewest = Long.MAX_VALUE
        ['true', 'false'].each { String scan ->
            spark.conf().set('spark.xolve.scan', scan)
            XolvePlanning.decisions.clear()
            long before = XolveBatchIterator.rowsOut.get()
            def actual = rows(sql, true)
            fewest = Math.min(fewest, XolveBatchIterator.rowsOut.get() - before)
            assertEquals(pruned, XolvePlanning.decisions.any { it.startsWith('top k in Xolve') }, "$sql: ${XolvePlanning.decisions}")
            // by their text, which tells -0.0 from 0.0 and has NaN equal to itself
            assertEquals(expected*.toString(), actual*.toString(), "$sql (spark.xolve.scan=$scan)")
        }
        spark.conf().unset('spark.xolve.scan')
        fewest
    }

    @Test
    void everyDirectionAndNullOrderIsSparks() {
        ['d + 0.0D', 'f * 2.0F'].each { String value ->
            ['ASC NULLS FIRST', 'ASC NULLS LAST', 'DESC NULLS FIRST', 'DESC NULLS LAST'].each { String order ->
                [1, 7, 100, 1000].each { int k ->
                    long out = same("SELECT id, $value AS score FROM t ORDER BY score $order, id LIMIT $k")
                    assertTrue(out < ROWS / 4, "$value $order LIMIT $k: $out of $ROWS rows reached Spark")
                }
            }
        }
    }

    @Test
    void passedThroughKeysOfOtherTypes() {
        ['i', 'l', 'day'].each { String key ->
            ['ASC', 'DESC', 'ASC NULLS LAST', 'DESC NULLS FIRST'].each { String order ->
                same("SELECT id, $key, name, d * 2 AS twice FROM t ORDER BY $key $order, id LIMIT 20")
            }
        }
    }

    @Test
    void tiesGoToTheOtherKeys() {
        // 12,000 rows tie for best: all of them are Spark's to order
        long out = same('SELECT id, tied * 1.0D AS score, name FROM t ORDER BY score DESC, name DESC LIMIT 10')
        assertTrue(out >= 12_000, "$out")
    }

    @Test
    void bothZerosTie() {
        // the zeros are the best there are, so the cut falls among them: -0.0 and 0.0 tie in Spark, and the id
        // decides. The largest ids win, which come last, when the bar is already at zero
        def ids = { List<List<Object>> rs -> rs.collect { it[1].toString() } as Set }
        ['WHERE d <= 0 ORDER BY score DESC, id DESC', 'WHERE d >= 0 ORDER BY score, id DESC'].each { String rest ->
            String sql = "SELECT id, d * 2.0D AS score FROM t $rest LIMIT 10"
            same(sql)
            assertEquals(['0.0', '-0.0'] as Set, ids(rows(sql, true)), sql)
        }
    }

    @Test
    void theScoreNeedNotBeSelected() {
        // Spark then evaluates it inside its own node; it goes into Xolve's, with the columns still needed
        assertTrue(same('SELECT id, name FROM t ORDER BY d * 3 DESC, id LIMIT 10') < ROWS / 4)
        same('SELECT name, f + 1 AS more FROM t WHERE i > 1000 ORDER BY d * 3, f * 2.0F DESC, id LIMIT 10 OFFSET 5')
        same('SELECT id FROM t ORDER BY d * 3 DESC NULLS FIRST, abs(d * 3), id LIMIT 100')
        assertTrue(XolvePlanning.decisions.any { it.contains('_xolve_sort_key') }, XolvePlanning.decisions.toString())
        // an expression Xolve refuses stays in Spark's node
        same('SELECT id FROM t ORDER BY length(name) DESC, id LIMIT 10', false)
    }

    @Test
    void offsetFiltersAndMoreThanThereAre() {
        same('SELECT id, d * 3 AS score FROM t ORDER BY score DESC, id LIMIT 10 OFFSET 25')
        same('SELECT id, d * 3 AS score FROM t WHERE i > 50000 AND f < 10 ORDER BY score DESC, id LIMIT 10')
        same('SELECT id, name FROM t WHERE d * 3 > 2990 ORDER BY id DESC LIMIT 10')
        same('SELECT id, d * 3 AS score FROM t WHERE i < 300 ORDER BY score, id LIMIT 5000')
    }

    @Test
    void rowsInTheWorstOrder() {
        // every row beats those before it, but a batch raises the bar before its rows pass: about k a batch
        assertTrue(same('SELECT id, rising * 2 AS score FROM t ORDER BY score DESC LIMIT 10') <= 10 * (ROWS / 1024 + 3))
        // and the other way, the first k settle it
        assertTrue(same('SELECT id, rising * 2 AS score FROM t ORDER BY score LIMIT 10') <= 60)
    }

    @Test
    void theRestStaysWithSparkWithTheReason() {
        def refused = { String sql, String why ->
            same(sql, false)
            assertTrue(XolvePlanning.decisions.any { it.contains("every row goes to Spark's top k: $why") }, XolvePlanning.decisions.toString())
        }
        refused('SELECT id, name, d * 2 AS s FROM t ORDER BY name DESC LIMIT 5', 'the first sort key name is string')
        refused("SELECT id, d * 2 AS s FROM t ORDER BY s, id LIMIT ${SparkTopK.MAX_LIMIT + 1}", 'LIMIT 100001 is above 100000')
        spark.conf().set('spark.xolve.topK', 'false')
        same('SELECT id, d * 2 AS s FROM t ORDER BY s, id LIMIT 5', false)
        spark.conf().unset('spark.xolve.topK')
    }
}
