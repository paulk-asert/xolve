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
 * Column types beyond INT, FLOAT and DOUBLE under the Spark rule: DATE and BIGINT in filters, NULL
 * tests of any type, IN over numbers and dates, DECIMAL and TIMESTAMP columns carried through a filter,
 * and DATE and BIGINT columns through a broadcast join. Each answer is Spark's, row for row.
 */
class SparkTypesTest {
    static SparkSession spark
    @TempDir
    static Path dir

    @BeforeAll
    static void start() { start('cpu') }

    /** the same filters on the device (gradle :xolve-spark:sparkTypesGpu), whatever they cost */
    static void main(String[] args) {
        dir = java.nio.file.Files.createTempDirectory('xolve-spark-types')
        start('gpu')
        try {
            spark.conf().set('spark.xolve.minCost', '0')
            ["day >= DATE'1994-01-01' AND day < DATE'1994-04-01'", 'big = 9007199254740993', 'big > 9007199254740992',
             'big <= -9223372036854775808 OR big = 9223372036854775807', 'big < id', 'big IN (3, 77, 9007199254740993)',
             'money IS NULL AND wide IS NOT NULL'].each {
                same("SELECT $ALL FROM t WHERE $it", 'offload to gpu')
                println "$it: Spark's rows (${XolveBatchIterator.lastRanOn})"
            }
            // FLOATs so near 0 that a device may take them for 0: Spark's rows, unless told they needn't be
            spark.range(0, 20_000, 1, 2).selectExpr('CAST(id AS INT) AS id', 'CAST(IF(id % 5 = 0, 1e-40, IF(id % 7 = 0, 0, id - 10000)) AS FLOAT) AS f').write().parquet(dir.resolve('tiny').toString())
            spark.read().parquet(dir.resolve('tiny').toString()).createOrReplaceTempView('tiny')
            def rows = { boolean engine, String flush ->
                spark.conf().set('spark.xolve.enabled', engine.toString())
                spark.conf().set('spark.xolve.flushTiny', flush)
                spark.sql('SELECT id FROM tiny WHERE f = 0').collectAsList()*.toString().sort()
            }
            boolean flushed = xolve.exec.TinyValues.flushedByDevice()
            ['false', 'true'].each { String scan ->
                spark.conf().set('spark.xolve.scan', scan)
                assertEquals(rows(false, 'false'), rows(true, 'false'))
                assertEquals(flushed ? 'on cpu (tiny values)' : 'on tornado', XolveBatchIterator.lastRanOn)
                assertEquals(flushed, rows(false, 'false') != rows(true, 'true'))
                assertEquals('on tornado', XolveBatchIterator.lastRanOn)
            }
            println "f = 0 over tiny FLOATs: Spark's rows (${flushed ? 'the device takes them for 0, so on the CPU' : 'on the device'})"
        } finally { stop() }
    }

    static void start(String backend) {
        spark = SparkSession.builder().master('local[2]').appName('xolve-types')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false').config('spark.xolve.backend', backend)
                .config('spark.sql.shuffle.partitions', '2')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        // whole numbers either side of 2^53 and at the ends of 64 bits, where a comparison in double goes wrong
        spark.range(0, 20_000, 1, 2).selectExpr('CAST(id AS INT) AS id',
                """CASE id WHEN 1 THEN 9007199254740992 WHEN 2 THEN 9007199254740993 WHEN 3 THEN -9223372036854775808
                   WHEN 4 THEN 9223372036854775807 ELSE IF(id % 11 = 0, NULL, id % 500) END AS big""",
                "IF(id % 13 = 0, NULL, date_add(DATE'1992-01-01', CAST(id % 2500 AS INT))) AS day",
                "IF(id % 17 = 0, NULL, CAST(id % 900 AS DECIMAL(7, 2)) / 4) AS small",
                "CAST(IF(id % 19 = 0, NULL, id * 12345.67 - 100000) AS DECIMAL(15, 2)) AS money",
                "CAST(IF(id % 23 = 0, NULL, id * 1234567890123456789.12345) AS DECIMAL(38, 5)) AS wide",
                "IF(id % 29 = 0, NULL, timestamp_seconds(id * 1000)) AS at", "concat('type ', id % 7) AS name", 'id % 3 = 0 AS flag')
                .write().parquet(dir.resolve('t').toString())
        spark.read().parquet(dir.resolve('t').toString()).createOrReplaceTempView('t')
        // keys that repeat, keys no row has, a NULL key, and NULL values beside the keys
        spark.range(0, 700, 1, 1).selectExpr('IF(id = 650, NULL, id % 600) AS k', "IF(id % 5 = 0, NULL, date_add(DATE'2000-01-01', CAST(id AS INT))) AS since",
                'IF(id % 7 = 0, NULL, id * 10000000000) AS amount', "IF(id % 9 = 0, NULL, concat('größe ', id)) AS label", 'CAST(id AS INT) AS n')
                .write().parquet(dir.resolve('d').toString())
        spark.read().parquet(dir.resolve('d').toString()).createOrReplaceTempView('d')
        // eight files, each with a dictionary of its own: code 0 is another string in each
        spark.range(0, 20_000, 1, 8).selectExpr('CAST(id AS INT) AS id', "concat('kind ', id DIV 2500 + id % 3) AS kind")
                .write().parquet(dir.resolve('s').toString())
        spark.read().parquet(dir.resolve('s').toString()).createOrReplaceTempView('s')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<String> rows(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.sql(sql).collectAsList()*.toString().sort()
    }

    static void same(String sql, String taken = 'offload to cpu') {
        def expected = rows(sql, false)
        assertTrue(expected.size() > 0, "$sql: no rows to compare")
        XolvePlanning.decisions.clear()
        def actual = rows(sql, true)
        assertTrue(XolvePlanning.decisions.any { it.startsWith(taken) }, "$sql: ${XolvePlanning.decisions}")
        assertEquals(expected, actual, sql)
    }

    static final String ALL = 'id, big, day, small, money, wide, at, name, flag'

    @Test
    void datesInFilters() {
        same("SELECT $ALL FROM t WHERE day >= DATE'1994-01-01' AND day < DATE'1994-01-01' + INTERVAL 3 MONTHS")
        same("SELECT id, day FROM t WHERE day = DATE'1992-01-01' OR day > DATE'1998-11-01'")
        same("SELECT id FROM t WHERE NOT (day <= DATE'1998-01-01')")
        same("SELECT id, CASE WHEN day < DATE'1995-06-17' THEN 1.5D ELSE 2.5D END AS x FROM t")
        same("SELECT id FROM t WHERE day IN (DATE'1992-03-01', DATE'1996-02-29', DATE'1969-12-31')")
    }

    @Test
    void bigintsCompareIn64Bits() {
        same('SELECT id, big FROM t WHERE big = 9007199254740993')
        same('SELECT id, big FROM t WHERE big > 9007199254740992')
        same('SELECT id, big FROM t WHERE big <= -9223372036854775808 OR big = 9223372036854775807')
        same('SELECT id FROM t WHERE big < id')                       // an INT column widened
        same('SELECT id, big FROM t WHERE big IN (3, 77, 9007199254740993)')
        same('SELECT id, CAST(big AS DOUBLE) * 0.5D AS half FROM t')
    }

    @Test
    void nullTestsOfAnyType() {
        ['big', 'day', 'small', 'money', 'wide', 'at', 'flag'].each {
            same("SELECT $ALL FROM t WHERE $it IS NOT NULL AND id < 4000")
            if (it != 'flag') same("SELECT $ALL FROM t WHERE $it IS NULL AND id < 4000")
        }
        // tested and read in one node, in both orders
        same("SELECT id FROM t WHERE big IS NOT NULL AND big > 100 AND day IS NOT NULL")
        same("SELECT id FROM t WHERE (big > 490 OR id < 50) AND (big IS NULL OR day < DATE'1993-01-01')")
    }

    @Test
    void stringsWithAndWithoutADictionary() {
        same("SELECT id, name FROM t WHERE name = 'type 3' AND id > 100")
        same("SELECT id FROM t WHERE name IN ('type 1', 'type 6') OR name LIKE '%2'")
        same("SELECT n FROM d WHERE label LIKE '%öße 1%' OR label IS NULL")
        // Spark's scan, and the files read by one task, so one test sees every dictionary
        spark.conf().set('spark.xolve.scan', 'false')
        spark.conf().set('spark.sql.files.minPartitionNum', '1')
        spark.conf().set('spark.sql.files.openCostInBytes', '1')
        try { same("SELECT id, kind FROM s WHERE kind = 'kind 4'") }
        finally { ['spark.sql.files.minPartitionNum', 'spark.sql.files.openCostInBytes', 'spark.xolve.scan'].each { spark.conf().unset(it) } }
    }

    @Test
    void joinsCarryingDatesAndBigints() {
        long built = SparkJoin.tablesBuilt.get()
        same('SELECT t.id, t.day, t.big, d.since, d.amount, d.label, d.n FROM t JOIN d ON t.big = d.k WHERE t.id < 9000', 'offload join')
        assertEquals(1, SparkJoin.tablesBuilt.get() - built, 'one table for the tasks of an executor')
        same('SELECT t.id, t.day, d.since, d.amount, d.label FROM t LEFT JOIN (SELECT * FROM d WHERE n < 600) d ON t.big = d.k', 'offload join')
        same('SELECT t.id, t.day FROM t LEFT SEMI JOIN d ON t.big = d.k', 'offload join')
        same('SELECT t.id, t.day FROM t LEFT ANTI JOIN d ON t.big = d.k', 'offload join')
        same('SELECT t.id, d.since, d.label FROM t JOIN d ON t.big = d.k AND t.id = d.n', 'offload join')
    }

    @Test
    void whatIsStillSparksWithTheReason() {
        [['SELECT id, unix_timestamp(at) AS x FROM t', 'TIMESTAMP'],
         ['SELECT id, CAST(id AS BIGINT) + 1 AS x FROM t', 'bigint'], ["SELECT id FROM t WHERE big IN (${(1..20).join(', ')})".toString(), 'IN with 20 values']].each { String sql, String reason ->
            def expected = rows(sql, false)
            XolvePlanning.decisions.clear()
            assertEquals(expected, rows(sql, true), sql)
            assertTrue(XolvePlanning.decisions.any { it.startsWith('keep') && it.contains(reason) }, "$sql: ${XolvePlanning.decisions}")
        }
    }
}
