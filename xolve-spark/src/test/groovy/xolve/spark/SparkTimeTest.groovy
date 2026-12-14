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

import java.nio.file.Files
import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.*

/**
 * Dates and times under the Spark rule, in sessions of several time zones: parts, truncation, intervals
 * and casts, filtered, computed, grouped and sorted. Each answer is Spark's, row for row.
 */
class SparkTimeTest {
    static SparkSession spark
    @TempDir
    static Path dir

    /** the usual changes, at midnight, by half an hour; and none */
    static final List<String> ZONES = ['America/New_York', 'America/Havana', 'Australia/Lord_Howe', 'UTC', 'Asia/Kolkata']

    @BeforeAll
    static void start() { start('cpu') }

    static void start(String backend) {
        spark = SparkSession.builder().master('local[2]').appName('xolve-time')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions').config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', backend).config('spark.xolve.minCost', '0').config('spark.sql.shuffle.partitions', '2').getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.conf().set('spark.xolve.enabled', 'false')
        spark.conf().set('spark.sql.session.timeZone', 'UTC')
        // a moment every 37 minutes and a bit for two years and more, so on both sides of every change, and some of other ages
        spark.range(0, 30_000, 1, 2).selectExpr('CAST(id AS INT) AS id',
                "IF(id % 19 = 0, NULL, timestamp_micros(1735689600000000 + id * 2237000123)) AS ts",
                "timestamp_micros(CASE WHEN id % 10 = 3 THEN (id - 15000) * 400000000001 ELSE 1735689600000000 + (id * 7919 % 30000) * 2237000000 END) AS u",
                "IF(id % 23 = 0, NULL, CAST(timestamp_micros(1735689600000000 + id * 1800000000) AS TIMESTAMP_NTZ)) AS n",
                "IF(id % 13 = 0, NULL, date_add(DATE'1990-01-01', CAST(id * 7 % 25000 AS INT))) AS d", 'CAST(id % 5 AS INT) AS k', 'CAST(id AS DOUBLE) / 8 AS v')
                .write().parquet(dir.resolve('t').toString())
        spark.read().parquet(dir.resolve('t').toString()).createOrReplaceTempView('t')
        // and times no zone's rules here go to
        spark.range(0, 5_000, 1, 1).selectExpr('CAST(id AS INT) AS id', "timestamp_micros(IF(id = 4321, 400000000000000000, 1735689600000000 + id)) AS ts", "IF(id = 99, DATE'+20000-02-03', DATE'2025-01-31') AS d")
                .write().parquet(dir.resolve('far').toString())
        spark.read().parquet(dir.resolve('far').toString()).createOrReplaceTempView('far')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<String> rows(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.sql(sql).collectAsList()*.toString().sort()
    }

    static void same(String sql, String zone, String taken = 'offload to cpu') {
        spark.conf().set('spark.sql.session.timeZone', zone)
        def expected = rows(sql, false)
        assertTrue(expected.size() > 0, "$sql: no rows to compare")
        XolvePlanning.decisions.clear()
        def actual = rows(sql, true)
        assertTrue(XolvePlanning.decisions.any { it.startsWith(taken) }, "$sql: ${XolvePlanning.decisions}")
        if (expected != actual) (0..<expected.size()).each { assertEquals(expected[it], actual[it], "$zone: $sql") }
        assertEquals(expected.size(), actual.size(), "$zone: $sql")
    }

    static final List<String> VALUES = ['hour(ts)', 'minute(u)', 'second(ts)', 'hour(n)', 'year(ts)', 'month(u)', 'quarter(d)', 'day(ts)', 'dayofyear(d)', 'weekofyear(u)', 'extract(YEAROFWEEK FROM d)', 'dayofweek(d)', 'weekday(ts)', 'year(n)',
                                        'to_date(ts)', 'CAST(n AS DATE)', 'CAST(d AS TIMESTAMP)', 'CAST(n AS TIMESTAMP)', 'CAST(u AS TIMESTAMP_NTZ)', 'CAST(d AS TIMESTAMP_NTZ)',
                                        "date_trunc('YEAR', u)", "date_trunc('quarter', ts)", "date_trunc('MM', ts)", "date_trunc('week', u)", "date_trunc('DAY', ts)", "date_trunc('dd', u)", "date_trunc('HOUR', ts)", "date_trunc('MINUTE', u)", "date_trunc('SECOND', ts)",
                                        "trunc(d, 'MONTH')", "trunc(d, 'week')", "trunc(ts, 'yy')", "trunc(d, 'QUARTER')", 'last_day(d)', 'add_months(d, 1)', 'add_months(ts, -13)', 'date_add(d, 45)', 'date_sub(ts, 3)', 'datediff(ts, d)', 'datediff(u, ts)',
                                        "ts + INTERVAL '1' DAY", "ts + INTERVAL '24' HOUR", "u - INTERVAL '5' HOUR", "ts + INTERVAL '1 02:30:15.5' DAY TO SECOND", "ts - INTERVAL '1' MONTH", "u + INTERVAL '1-6' YEAR TO MONTH", "n + INTERVAL '1' DAY", "n - INTERVAL '2' MONTH",
                                        "d + INTERVAL '1' MONTH", "ts + make_interval(0, 1, 0, 2, 3, 4, 5.5)"]

    static final List<String> FILTERS = ["ts >= TIMESTAMP'2026-03-08 02:30:00'", "u < TIMESTAMP'2025-11-02 01:30:00'", 'hour(ts) BETWEEN 9 AND 17', "to_date(ts) = DATE'2025-11-02'", "ts > u", "n > TIMESTAMP_NTZ'2025-06-01 00:00:00'", 'month(d) IN (2, 11)',
                                         "date_trunc('DAY', u) = TIMESTAMP'2025-04-06 00:00:00'", "u + INTERVAL '1' DAY > ts AND year(u) = 2026", 'weekday(ts) >= 5 OR hour(ts) < 6', 'ts > CAST(n AS TIMESTAMP)', "CASE WHEN k > 2 THEN hour(ts) > 3 ELSE d > DATE'2000-01-01' END"]

    static void compare(List<String> zones, String taken) {
        zones.each { String zone ->
            VALUES.each { same("SELECT id, $it AS x FROM t", zone, taken) }
            FILTERS.each { same("SELECT id, ts, u, n, d FROM t WHERE $it", zone, taken) }
        }
    }

    @Test
    void sparksRows() { compare(ZONES, 'offload to cpu') }

    @Test
    void groupedAndSorted() {
        ['America/New_York', 'America/Havana'].each { String zone ->
            ['SELECT hour(ts) AS h, count(*), sum(v) FROM t GROUP BY hour(ts)', "SELECT date_trunc('DAY', ts) AS x, count(*), max(u), min(d) FROM t GROUP BY date_trunc('DAY', ts)", 'SELECT to_date(u) AS x, k, count(*), min(ts), max(n) FROM t GROUP BY to_date(u), k',
             "SELECT n, count(*) FROM t WHERE hour(n) = 3 GROUP BY n", "SELECT max(ts), min(u), max(d), min(n) FROM t WHERE year(ts) = 2026"].each {
                same(it, zone)
                assertTrue(XolvePlanning.decisions.any { String s -> s.contains('partial aggregate') && !s.startsWith('keep') }, "$it: ${XolvePlanning.decisions}")
            }
            spark.conf().set('spark.sql.session.timeZone', zone)
            def q = "SELECT id, ts + INTERVAL '1' DAY AS x FROM t WHERE ts IS NOT NULL ORDER BY x DESC LIMIT 20"
            assertEquals(rows(q, false), rows(q, true))
        }
    }

    /** a batch with a time past the year 9999 is Spark's to evaluate, and the rest aren't */
    @Test
    void farTimes() {
        ["SELECT id, hour(ts) AS x FROM far", "SELECT id, date_trunc('MONTH', ts) AS x, to_date(ts) AS y FROM far", "SELECT id, year(d) AS x, add_months(d, 1) AS y FROM far", "SELECT id, ts FROM far WHERE ts + INTERVAL '1' DAY > TIMESTAMP'2025-01-02 00:00:00'"].each {
            long before = XolveBatchIterator.batchesBySpark.get()
            same(it, 'America/New_York')
            assertTrue(XolveBatchIterator.batchesBySpark.get() > before, it)
        }
        long before = XolveBatchIterator.batchesBySpark.get()
        same('SELECT id, hour(ts) AS x, year(d) AS y FROM t', 'America/New_York')
        assertEquals(before, XolveBatchIterator.batchesBySpark.get())
    }

    @Test
    void whatIsLeftToSpark() {
        ["SELECT id, CAST(ts AS DOUBLE) AS x FROM t": 'CAST from timestamp to double', "SELECT id, CAST(ts AS BIGINT) AS x FROM t": 'CAST from timestamp to bigint', "SELECT id, date_trunc('MILLISECOND', ts) AS x FROM t": 'DATE_TRUNC to',
         'SELECT id, date_add(d, k) AS x FROM t': 'by', 'SELECT id, year(d) * 100 + month(d) AS x FROM t': '', "SELECT id, date_format(ts, 'yyyy') AS x FROM t": ''].each { String q, String why ->
            spark.conf().set('spark.sql.session.timeZone', 'America/New_York')
            def expected = rows(q, false)
            XolvePlanning.decisions.clear()
            assertEquals(expected, rows(q, true))
            assertTrue(XolvePlanning.decisions.any { it.contains('keep') && it.toLowerCase().contains(why.toLowerCase()) }, "$q: ${XolvePlanning.decisions}")
        }
    }

    static void main(String[] args) {
        dir = Files.createTempDirectory('xolve-spark-time')
        start('gpu')
        try {
            compare(['America/New_York', 'America/Havana'], 'offload to gpu')
            // by default a query isn't taken for its dates and times alone, but they don't keep other work from being taken
            spark.conf().unset('spark.xolve.minCost')
            def decided = { String sql -> XolvePlanning.decisions.clear(); spark.sql(sql).collectAsList(); XolvePlanning.decisions.toList() }
            assertTrue(decided('SELECT id, hour(ts) AS x FROM t').any { it.startsWith('keep') && it.contains('for dates and times') })
            String x = 'CAST(hour(ts) AS FLOAT) * CAST(k AS FLOAT)', heavy = (1..220).inject(x) { String sum, int i -> "($sum * CAST(0.5 AS FLOAT) + CAST($i AS FLOAT))" }
            assertTrue(decided("SELECT id, $heavy AS x FROM t".toString()).any { it.startsWith('offload to gpu') })
            println "Spark's rows for ${VALUES.size()} expressions and ${FILTERS.size()} filters, in two time zones (${XolveBatchIterator.lastRanOn})"
        } finally { stop() }
    }
}
