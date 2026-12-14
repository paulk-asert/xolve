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

/**
 * Spark's broadcast hash joins, run by Spark and by Xolve (XolveJoinExec), compared row by row: every
 * join type Xolve takes, INT, BIGINT, string and composite keys, NULL keys, keys missing on either side,
 * one-to-many matches, and an aggregate over a join. With and without adaptive query execution.
 */
class SparkJoinTest {
    static SparkSession spark
    @TempDir
    static Path dir

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master('local[2]').appName('xolve-joins')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', 'cpu')
                .config('spark.sql.ansi.enabled', 'false')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        def view = { String name, org.apache.spark.sql.Dataset df ->
            df.write().mode('overwrite').parquet(dir.resolve(name).toString())
            spark.read().parquet(dir.resolve(name).toString()).createOrReplaceTempView(name)
        }
        view('fact', spark.range(60_000).selectExpr('CAST(id AS INT) id',
                'IF(id % 41 = 0, NULL, CAST(id % 8 AS INT)) region', 'CAST(id % 4 AS INT) channel',
                'CAST(id % 997 AS BIGINT) * 10000000000 acct', "CONCAT('customer ', CAST(id % 300 AS STRING)) name",
                'CAST(RAND(1) * 100 AS FLOAT) price', 'RAND(2) * 1000 amount').repartition(3))
        view('regions', spark.range(7).selectExpr('CAST(id AS INT) region', "CONCAT('region ', CAST(id AS STRING)) rname",
                'IF(id = 4, NULL, CAST(id * 0.4 AS FLOAT)) weight'))
        // (region, channel): some pairs missing, (3, 1) and (5, 2) twice
        view('rates', spark.sql('SELECT CAST(r AS INT) region, CAST(c AS INT) channel, CAST(r * 1.5 + c AS DOUBLE) AS rate FROM ' +
                '(SELECT r.id r, c.id c FROM range(8) r CROSS JOIN range(4) c) WHERE (r + c) % 5 != 0 ' +
                'UNION ALL SELECT 3, 1, CAST(99.5 AS DOUBLE) UNION ALL SELECT 5, 2, CAST(77.25 AS DOUBLE)'))
        view('accounts', spark.range(0, 997, 3).selectExpr('id * 10000000000 acct', 'CAST(id % 13 AS DOUBLE) score'))
        view('vip', spark.range(0, 300, 7).selectExpr("CONCAT('customer ', CAST(id AS STRING)) name", 'CAST(id % 3 + 1 AS INT) level'))
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<List<Object>> rows(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.sql(sql).collectAsList().collect { r -> (0..<r.size()).collect { r.get(it) } }.sort { it.toString() }
    }

    /** Spark alone and with Xolve: the same rows (doubles within 1e-9 relative: sums are added in another order) */
    static void same(String sql, boolean joinOffloaded = true) {
        [true, false].each { boolean aqe ->
            spark.conf().set('spark.sql.adaptive.enabled', aqe.toString())
            def expected = rows(sql, false)
            XolvePlanning.decisions.clear()
            def actual = rows(sql, true)
            assert XolvePlanning.decisions.any { it.startsWith('offload join') } == joinOffloaded, "$sql (AQE $aqe): ${XolvePlanning.decisions}"
            assert expected.size() == actual.size(), "$sql (AQE $aqe): Spark ${expected.size()} rows, Xolve ${actual.size()}"
            assert expected.size() > 0
            expected.eachWithIndex { List<Object> e, int i ->
                def a = actual[i]
                e.eachWithIndex { Object v, int c ->
                    if (v instanceof Double) assert Math.abs((double) v - (double) a[c]) <= 1e-9 * Math.max(1d, Math.abs((double) v)), "$sql row $i: $e vs $a"
                    else assert v == a[c], "$sql (AQE $aqe) row $i: $e vs $a"
                }
            }
        }
    }

    @Test
    void joinTypes() {
        same('SELECT /*+ BROADCAST(d) */ f.id, f.price, d.rname, d.weight, d.region FROM fact f JOIN regions d ON f.region = d.region')
        same('SELECT /*+ BROADCAST(d) */ f.id, f.region, d.rname, d.weight FROM fact f LEFT JOIN regions d ON f.region = d.region')
        same('SELECT /*+ BROADCAST(d) */ d.rname, f.id FROM regions d RIGHT JOIN fact f ON f.region = d.region')
        same('SELECT /*+ BROADCAST(d) */ f.id, f.amount FROM fact f LEFT SEMI JOIN regions d ON f.region = d.region')
        same('SELECT /*+ BROADCAST(d) */ f.id, f.region FROM fact f LEFT ANTI JOIN regions d ON f.region = d.region')
    }

    @Test
    void keysBeyondOneInt() {
        // composite, and one-to-many: two pairs match twice
        same('SELECT /*+ BROADCAST(r) */ f.id, f.region, f.channel, r.rate FROM fact f JOIN rates r ON f.region = r.region AND f.channel = r.channel')
        same('SELECT /*+ BROADCAST(a) */ f.id, f.acct, a.score FROM fact f JOIN accounts a ON f.acct = a.acct')
        same('SELECT /*+ BROADCAST(v) */ f.id, f.name, v.level FROM fact f LEFT JOIN vip v ON f.name = v.name')
    }

    @Test
    void anAggregateOverAJoin() {
        same('SELECT /*+ BROADCAST(d) */ d.rname, COUNT(*) n, SUM(f.amount) s FROM fact f JOIN regions d ON f.region = d.region GROUP BY d.rname')
    }

    @Test
    void aConditionBesidesTheKeysStaysWithSpark() {
        same('SELECT /*+ BROADCAST(d) */ f.id, d.rname FROM fact f JOIN regions d ON f.region = d.region AND f.price > d.weight * 50', false)
        assert XolvePlanning.decisions.any { it.contains('a join condition besides the keys') }, "${XolvePlanning.decisions}"
    }
}
