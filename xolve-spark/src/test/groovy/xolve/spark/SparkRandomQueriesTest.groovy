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

import dev.hegel.Database
import dev.hegel.Hegel
import dev.hegel.HealthCheck
import dev.hegel.Reporter
import dev.hegel.Settings
import dev.hegel.TestCase
import org.apache.spark.sql.SparkSession
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Files
import java.nio.file.Path

import static dev.hegel.Generators.*
import static org.junit.jupiter.api.Assertions.*

/**
 * Random queries (filters, projections, GROUP BY) over a table of awkward values, each answered by Spark with
 * Xolve and without: the same rows to the last bit, or an error from both. Hegel draws the queries, and cuts one
 * that fails down to a small one.
 * <p>
 * A longer run, with a seed of its own: {@code ./gradlew :xolve-spark:sparkRandom -Pargs="cases=5000 seed=7 backend=cpu"}.
 */
class SparkRandomQueriesTest {
    static SparkSession spark
    @TempDir
    static Path dir

    @BeforeAll
    static void start() { start('cpu') }

    static void start(String backend) {
        spark = SparkSession.builder().master('local[2]').appName('xolve-random')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions').config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', backend).config('spark.xolve.minCost', '0').config('spark.sql.shuffle.partitions', '2').getOrCreate()
        spark.sparkContext().setLogLevel('OFF')   // an error Spark raises is an answer here
        spark.conf().set('spark.xolve.enabled', 'false')
        spark.conf().set('spark.sql.session.timeZone', 'UTC')
        // known and not fixed: an Apple GPU takes a subnormal FLOAT for 0, so f = 0 is true of 1e-40 there (NOTES.md)
        String tiny = backend == 'cpu' ? '1e-40' : '1e-30'
        // h: a number that looks random and isn't; several files, and more rows than one of Spark's batches
        spark.range(0, 12_000, 1, 3).selectExpr('id', 'pmod(hash(id), 1000003) AS h', 'pmod(hash(id, 7), 1000003) AS g').selectExpr(
                'CASE h % 11 WHEN 0 THEN NULL WHEN 1 THEN 2147483647 WHEN 2 THEN -2147483648 WHEN 3 THEN 0 WHEN 4 THEN 16777217 ELSE CAST(h - 500000 AS INT) END AS i',
                'CAST(g % 201 - 100 AS INT) AS j', 'CAST(h % 7 AS INT) AS k',
                'CASE g % 13 WHEN 0 THEN NULL WHEN 1 THEN 9223372036854775807L WHEN 2 THEN -9223372036854775807L WHEN 3 THEN 9007199254740993L ELSE (g - 500000L) * 4099 END AS l',
                "CASE h % 17 WHEN 0 THEN NULL WHEN 1 THEN CAST('NaN' AS FLOAT) WHEN 2 THEN CAST('-0.0' AS FLOAT) WHEN 3 THEN CAST(0 AS FLOAT) WHEN 4 THEN CAST('Infinity' AS FLOAT) WHEN 5 THEN CAST('-Infinity' AS FLOAT) WHEN 6 THEN CAST($tiny AS FLOAT) ELSE CAST((g - 500000) / 1000 AS FLOAT) END AS f",
                "CASE g % 17 WHEN 0 THEN NULL WHEN 1 THEN CAST('NaN' AS DOUBLE) WHEN 2 THEN CAST('-0.0' AS DOUBLE) WHEN 3 THEN 0D WHEN 4 THEN CAST('Infinity' AS DOUBLE) WHEN 5 THEN CAST('-Infinity' AS DOUBLE) WHEN 6 THEN 1e300D ELSE (h - 500000) / 1000D END AS d",
                'IF(h % 9 = 0, NULL, (g - 500000) / 8D) AS v',
                'IF(g % 8 = 0, NULL, CAST((h - 500000) / 100 AS DECIMAL(9,2))) AS m',
                'CASE h % 12 WHEN 0 THEN NULL WHEN 1 THEN 99999999999999.9999BD WHEN 2 THEN -99999999999999.9999BD ELSE CAST((g - 500000) / 16 AS DECIMAL(18,4)) END AS n',
                "CASE g % 10 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'a' WHEN 3 THEN 'ab' WHEN 4 THEN 'b%' WHEN 5 THEN 'B_c' WHEN 6 THEN 'é' WHEN 7 THEN 'ab ' WHEN 8 THEN '😀' ELSE concat('a', CAST(h % 50 AS STRING)) END AS s",
                "CASE h % 14 WHEN 0 THEN NULL WHEN 1 THEN DATE'1582-10-15' WHEN 2 THEN DATE'9999-12-31' WHEN 3 THEN DATE'2024-02-29' ELSE date_add(DATE'1990-01-31', CAST(g % 20000 AS INT)) END AS dt",
                "CASE g % 14 WHEN 0 THEN NULL WHEN 1 THEN TIMESTAMP'1883-11-18 12:03:58' WHEN 2 THEN TIMESTAMP'9999-12-30 23:59:59.999999' ELSE timestamp_micros(1735689600000000 + g * 63000000L + h) END AS ts",
                "IF(h % 15 = 0, NULL, CAST(timestamp_micros(1735689600000000 + h * 1800000000L) AS TIMESTAMP_NTZ)) AS tn",
                'IF(g % 6 = 0, NULL, g % 2 = 0) AS b')
                .write().parquet(dir.resolve('t').toString())
        spark.read().parquet(dir.resolve('t').toString()).createOrReplaceTempView('t')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    // ---- the queries: SQL text, by type; the first of each choice is the simplest, which is where shrinking goes ----

    static String pick(TestCase tc, List<String> from) { tc.draw(sampledFrom(from)) }

    /** one of the ways to write an expression: of the first `leaves` at depth 0, as a unit that can shrink to another */
    static String one(TestCase tc, int depth, int leaves, List<Closure<String>> ways) {
        tc.draw(composite { TestCase c -> ways[(int) c.draw(integers().min(0).max((depth > 0 ? ways.size() : leaves) - 1))].call().toString() })
    }

    static String floating(TestCase tc, int n) {
        one(tc, n, 3, [
                { pick(tc, ['v', 'd', 'f', 'j', 'i', 'l']) },
                { pick(tc, ['0D', '1D', '-1.5D', '0.1D', '1e-3D', '1e300D', "CAST('NaN' AS DOUBLE)", "CAST('-0.0' AS DOUBLE)"]) },
                { "CAST(${pick(tc, ['i', 'l', 'd', 'j'])} AS FLOAT)" },
                { "(${floating(tc, n - 1)} ${pick(tc, ['+', '-', '*'])} ${real(tc, n - 1)})" },
                { "(${real(tc, n - 1)} / ${floating(tc, n - 1)})" },
                { "(- ${real(tc, n - 1)})" },
                { "${pick(tc, ['abs', 'sqrt', 'ln', 'exp', 'sin', 'cos', 'tan', 'atan', 'tanh'])}(${real(tc, n - 1)})" },
                { "pow(${real(tc, n - 1)}, ${pick(tc, ['2D', '0.5D', '-1D', 'j'])})" },
                { "CASE WHEN ${condition(tc, n - 1)} THEN ${real(tc, n - 1)} ELSE ${real(tc, n - 1)} END" },
                { "CASE WHEN ${condition(tc, n - 1)} THEN ${real(tc, n - 1)} END" }
        ])
    }

    /** certainly FLOAT or DOUBLE: whole-number arithmetic is Spark's to do, so a query with it would show nothing */
    static String real(TestCase tc, int n) { "CAST(${floating(tc, n)} AS DOUBLE)" }

    static String decimal(TestCase tc, int n) {
        one(tc, n, 2, [
                { pick(tc, ['m', 'n']) },
                { pick(tc, ['0.5BD', '1BD', '-1.25BD', '99.99BD', '0.0001BD']) },
                { "(${decimal(tc, n - 1)} ${pick(tc, ['+', '-', '*'])} ${decimal(tc, n - 1)})" },
                { "(- ${decimal(tc, n - 1)})" },
                { "CASE WHEN ${condition(tc, n - 1)} THEN ${decimal(tc, n - 1)} ELSE ${decimal(tc, n - 1)} END" },
                { "CASE WHEN ${condition(tc, n - 1)} THEN ${decimal(tc, n - 1)} END" }
        ])
    }

    static String date(TestCase tc, int n) {
        one(tc, n, 2, [
                { 'dt' },
                { pick(tc, ["DATE'2024-02-29'", "DATE'1990-01-31'", "DATE'2026-11-01'"]) },
                { "to_date(${time(tc, n - 1)})" },
                { "${pick(tc, ['date_add', 'date_sub', 'add_months'])}(${date(tc, n - 1)}, ${pick(tc, ['1', '-1', '31', '-13'])})" },
                { "trunc(${date(tc, n - 1)}, '${pick(tc, ['YEAR', 'QUARTER', 'MONTH', 'WEEK'])}')" },
                { "last_day(${date(tc, n - 1)})" },
                { "(${date(tc, n - 1)} + INTERVAL '${pick(tc, ['1', '-1', '14'])}' MONTH)" }
        ])
    }

    static String time(TestCase tc, int n) {
        one(tc, n, 3, [
                { 'ts' },
                { 'tn' },
                { pick(tc, ["TIMESTAMP'2026-03-08 02:30:00'", "TIMESTAMP'2026-11-01 01:30:00'", "TIMESTAMP_NTZ'2025-07-01 00:00:00'"]) },
                { "date_trunc('${pick(tc, ['YEAR', 'QUARTER', 'MONTH', 'WEEK', 'DAY', 'HOUR', 'MINUTE', 'SECOND'])}', ${time(tc, n - 1)})" },
                { "(${time(tc, n - 1)} + INTERVAL ${pick(tc, ["'1' DAY", "'24' HOUR", "'-5' HOUR", "'1 02:30:15.5' DAY TO SECOND", "'-1' MONTH", "'1-6' YEAR TO MONTH"])})" },
                { "CAST(${time(tc, n - 1)} AS ${pick(tc, ['TIMESTAMP', 'TIMESTAMP_NTZ'])})" },
                { "CAST(${date(tc, n - 1)} AS ${pick(tc, ['TIMESTAMP', 'TIMESTAMP_NTZ'])})" }
        ])
    }

    /** INTEGER: a part of a date or a time */
    static String part(TestCase tc, int n) {
        one(tc, 1, 3, [
                { "${pick(tc, ['year', 'month', 'day', 'quarter', 'dayofyear', 'weekofyear', 'dayofweek', 'weekday'])}(${date(tc, n - 1)})" },
                { "${pick(tc, ['hour', 'minute', 'second', 'year', 'day'])}(${time(tc, n - 1)})" },
                { "datediff(${date(tc, n - 1)}, ${date(tc, n - 1)})" }
        ])
    }

    static String compare(TestCase tc) { pick(tc, ['<', '=', '<=', '>', '>=', '<>']) }

    static String condition(TestCase tc, int n) {
        one(tc, n, 8, [
                { "(${pick(tc, ['j', 'i', 'k', 'l'])} ${compare(tc)} ${pick(tc, ['0', '1', '-1', '2147483647', '16777217', '9007199254740993', '0.5D'])})" },
                { "(${pick(tc, ['v', 'd', 'f'])} ${compare(tc)} ${pick(tc, ['0D', '1D', '-0.1D', "CAST('NaN' AS DOUBLE)", 'v', 'd', 'f', 'j', 'i', 'l'])})" },
                { "(${pick(tc, ['i', 'l', 'f', 'd', 'm', 's', 'dt', 'ts', 'b', 'j'])} IS ${pick(tc, ['NULL', 'NOT NULL'])})" },
                { "(s ${compare(tc)} ${pick(tc, ["'a'", "''", "'ab'", "'é'", "'zz'"])})" },
                { "(s LIKE ${pick(tc, ["'a%'", "'%b_'", "'_'", "'%'", "''", "'b\\\\%'", "'%a%'"])})" },
                { "(s IN (${pick(tc, ["'a'", "'a', 'ab '", "'', 'é', 'nope'"])}))" },
                { "(${pick(tc, ['k', 'j', 'i', 'l'])} IN (${pick(tc, ['1', '0, 3, 2147483647', '-1, 5'])}))" },
                { "(m ${compare(tc)} ${pick(tc, ['0BD', '12.5BD', 'n', '0.0001BD'])})" },
                { "(NOT ${condition(tc, n - 1)})" },
                { "(${condition(tc, n - 1)} ${pick(tc, ['AND', 'OR'])} ${condition(tc, n - 1)})" },
                { "(${floating(tc, n - 1)} ${compare(tc)} ${floating(tc, n - 1)})" },
                { "(${decimal(tc, n - 1)} ${compare(tc)} ${decimal(tc, n - 1)})" },
                { "(${date(tc, n - 1)} ${compare(tc)} ${date(tc, n - 1)})" },
                { "(${time(tc, n - 1)} ${compare(tc)} ${time(tc, n - 1)})" },
                { "(${part(tc, n - 1)} ${compare(tc)} ${pick(tc, ['1', '7', '2025', '-5'])})" },
                { "(${real(tc, n - 1)} IS NULL)" }
        ])
    }

    /** plus: ' + 0D' for no -0.0 among the values */
    static String value(TestCase tc, int n, String plus = '') {
        one(tc, 1, 7, [
                { pick(tc, ['k', 'i', 'j', 'l', "f$plus".toString(), "d$plus".toString(), 'v', 'm', 'n', 's', 'dt', 'ts', 'tn', 'b']) },
                { "${real(tc, n)}$plus" }, { decimal(tc, n) }, { part(tc, n) }, { date(tc, n) }, { time(tc, n) }, { condition(tc, n) }
        ])
    }

    /**
     * Only sums that are exact whatever order they are added up in: whole numbers, DECIMALs, and v's eighths. MIN and MAX
     * give the first of 0.0 and -0.0, which can differ from run to run, so they see only 0.0 (DESIGN.md §5zg).
     */
    static String aggregate(TestCase tc, int n) {
        one(tc, 1, 6, [
                { 'count(*)' },
                { "sum(${pick(tc, ['j', 'k', 'v', 'm', 'n', 'i'])})" },
                { "${pick(tc, ['min', 'max'])}(${value(tc, n, ' + 0D')})" },
                { "count(${value(tc, n)})" },
                { "${pick(tc, ['sum', 'avg'])}(${decimal(tc, n)})" },
                { "${pick(tc, ['sum', 'avg'])}(CASE WHEN ${condition(tc, n)} THEN ${pick(tc, ['v', 'j', 'm'])} END)" }
        ])
    }

    static String query(TestCase tc) {
        def where = tc.draw(booleans()) ? " WHERE ${condition(tc, 2)}" : ''
        int width = tc.draw(integers().min(1).max(3))
        if (!tc.draw(booleans())) return "SELECT ${(0..<width).collect { "${value(tc, 2)} AS c$it" }.join(', ')} FROM t$where"
        def keys = tc.draw(lists(sampledFrom('k', 's', 'b', 'j', 'dt', 'year(dt)', 'k = 3', 'm')).maxSize(2)).unique()
        def columns = keys + (0..<width).collect { "${aggregate(tc, 1)} AS a$it" }
        "SELECT ${columns.join(', ')} FROM t$where${keys ? " GROUP BY ${keys.join(', ')}" : ''}"
    }

    // ---- two answers ----

    /** the rows, sorted, as text (which tells 0.0 from -0.0), or the error */
    static List<String> answer(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        try {
            spark.sql(sql).collectAsList()*.toString().sort()
        } catch (Exception e) {
            def condition = e instanceof org.apache.spark.SparkThrowable ? ((org.apache.spark.SparkThrowable) e).condition : null
            ["ERROR ${condition ?: e}".toString()]
        }
    }

    static Map check(long cases, long seed) {
        int asked = 0, taken = 0, errors = 0
        String smallest = null
        long start = System.nanoTime()
        def report = Hegel.run({ TestCase tc ->
            def sql = query(tc)
            def zone = tc.draw(sampledFrom('UTC', 'America/New_York', 'America/Havana', 'Australia/Lord_Howe'))
            def ansi = tc.draw(booleans()), scan = tc.draw(booleans())
            spark.conf().set('spark.xolve.scan', scan.toString())
            spark.conf().set('spark.sql.session.timeZone', zone)
            spark.conf().set('spark.sql.ansi.enabled', ansi.toString())
            def expected = answer(sql, false)
            XolvePlanning.decisions.clear()
            def actual = answer(sql, true)
            asked++
            if (XolvePlanning.decisions.any { it.startsWith('offload') }) taken++
            if (expected[0]?.startsWith('ERROR')) errors++
            if (expected == actual) return
            def missing = new ArrayList<>(expected), extra = new ArrayList<>(actual)
            expected.each { extra.remove((Object) it) }
            actual.each { missing.remove((Object) it) }
            smallest = "$sql\n  time zone $zone, ANSI ${ansi ? 'on' : 'off'}, ${scan ? "Xolve's scan if it can" : "Spark's scan"}; ${missing.size()} of Spark's ${expected.size()} rows differ" +
                    "\n  Spark: ${missing.take(5)}\n  Xolve: ${extra.take(5)}\n  ${XolvePlanning.decisions.join('\n  ')}"
            throw new AssertionError((Object) 'the answers differ')
        }, new Settings().testCases(cases).seed(seed).database(Database.disabled()).suppressHealthCheck(HealthCheck.values()), Reporter.silent())
        [report: report, smallest: smallest, asked: asked, taken: taken, errors: errors, ms: (System.nanoTime() - start).intdiv(1_000_000)]
    }

    static void report(Map r, long seed) {
        println "random queries, seed $seed: ${r.report.status()} ${r.report.error().orElse('')}, ${r.asked} asked, ${r.taken} with work for Xolve, ${r.errors} errors in Spark, ${r.ms} ms"
        if (r.smallest) println r.smallest
    }

    @Test
    void sameAnswers() {
        def r = check(150, 1)
        report(r, 1)
        assertTrue(r.report.passed(), "${r.report.error().orElse('')}\n${r.smallest}")
        assertTrue(r.taken > r.asked.intdiv(2), "Xolve had work in only ${r.taken} of ${r.asked} queries, so this shows little")
    }

    static void main(String[] args) {
        def options = args.collectEntries { it.split('=', 2).toList() }
        long seed = (options.seed ?: System.nanoTime()) as long
        dir = Files.createTempDirectory('xolve-random')
        start((String) options.backend ?: 'cpu')
        try {
            if (options.queries) {   // a file of queries to ask again, one to a line, over both scans
                new File((String) options.queries).readLines().findAll().each { String sql ->
                    [false, true].each { boolean scan ->
                        spark.conf().set('spark.xolve.scan', scan.toString())
                        def expected = answer(sql, false), actual = answer(sql, true)
                        println "${expected == actual ? 'same' : 'DIFFERENT'}, ${scan ? 'Xolve' : 'Spark'}'s scan: $sql\n  ${(expected - actual).take(5)} ${(actual - expected).take(5)}"
                    }
                }
                return
            }
            def r = check((options.cases ?: 2000) as long, seed)
            report(r, seed)
            if (!r.report.passed()) System.exit(1)
        } finally {
            stop()
            dir.toFile().deleteDir()
        }
    }
}
