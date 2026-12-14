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
package xolve.sql

import org.apache.calcite.jdbc.CalciteConnection
import org.apache.calcite.sql.type.SqlTypeName
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend
import xolve.expr.TimeFn

import java.nio.file.Path
import java.sql.DriverManager
import java.time.Clock
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit

import static org.junit.jupiter.api.Assertions.assertThrows

/**
 * TIMESTAMPs in SQL: against Calcite's own execution where it can say (whole milliseconds), and against
 * java.time for what it can't (microseconds) or means otherwise.
 */
class TimestampSqlTest {
    @TempDir
    static Path dir
    static XolveSql engine
    static List<Map<String, Object>> events, micros

    static final List<String> QUERIES = [
        'SELECT id, ts, d FROM events',
        "SELECT id FROM events WHERE ts >= TIMESTAMP '2026-02-01 00:00:00' AND ts < TIMESTAMP '2026-02-03 12:30:00.5'",
        "SELECT id FROM events WHERE ts BETWEEN TIMESTAMP '2026-01-30 00:00:00' AND TIMESTAMP '2026-01-31 00:00:00'",
        "SELECT COUNT(*) AS n FROM events WHERE ts IS NULL OR ts <> TIMESTAMP '2026-01-30 21:17:03'",
        "SELECT id FROM events WHERE ts IN (TIMESTAMP '2026-01-30 21:17:03', TIMESTAMP '2026-01-30 21:23:31.033')",
        'SELECT id, EXTRACT(YEAR FROM ts) AS y, EXTRACT(MONTH FROM ts) AS m, EXTRACT(DAY FROM ts) AS d, EXTRACT(HOUR FROM ts) AS h, EXTRACT(MINUTE FROM ts) AS mi, EXTRACT(SECOND FROM ts) AS s FROM events',
        'SELECT id, HOUR(ts) AS h, EXTRACT(WEEK FROM ts) AS w, EXTRACT(ISODOW FROM ts) AS dow, EXTRACT(DOY FROM ts) AS doy FROM events WHERE MINUTE(ts) < 10',
        'SELECT FLOOR(ts TO HOUR) AS h, COUNT(*) AS n, SUM(v) AS s FROM events GROUP BY FLOOR(ts TO HOUR)',
        'SELECT FLOOR(ts TO DAY) AS b, COUNT(*) AS n FROM events GROUP BY FLOOR(ts TO DAY) ORDER BY b DESC LIMIT 3',
        'SELECT id, FLOOR(ts TO SECOND) AS s, FLOOR(ts TO MINUTE) AS m, FLOOR(ts TO MONTH) AS mo, FLOOR(ts TO QUARTER) AS q, FLOOR(ts TO YEAR) AS y FROM events',
        'SELECT EXTRACT(HOUR FROM ts) AS h, MIN(ts) AS lo, MAX(ts) AS hi, COUNT(ts) AS n FROM events GROUP BY EXTRACT(HOUR FROM ts)',
        'SELECT k, MIN(ts) AS lo, MAX(ts) AS hi FROM events GROUP BY k HAVING MAX(ts) > TIMESTAMP \'2026-02-01 00:00:00\'',
        'SELECT k, EXTRACT(HOUR FROM MAX(ts)) AS h, FLOOR(MIN(ts) TO DAY) AS b FROM events GROUP BY k',
        'SELECT CAST(ts AS DATE) AS b, COUNT(*) AS n FROM events GROUP BY CAST(ts AS DATE)',
        'SELECT id FROM events WHERE CAST(ts AS DATE) = d',
        'SELECT id FROM events WHERE ts > CAST(d AS TIMESTAMP)',
        'SELECT id FROM events WHERE ts > d',
        "SELECT id, ts + INTERVAL '90' MINUTE AS a, ts - INTERVAL '3 04:05:06.789' DAY TO SECOND AS b, ts + INTERVAL '1' MONTH AS c, ts - INTERVAL '1-2' YEAR TO MONTH AS e FROM events",
        "SELECT id, d + INTERVAL '2' DAY AS a, d - INTERVAL '1' MONTH AS b FROM events",
        "SELECT COUNT(*) AS n FROM events WHERE ts > TIMESTAMP '2026-02-05 00:00:00' - INTERVAL '36' HOUR",
        'SELECT id, ts FROM events ORDER BY ts DESC LIMIT 7',
        'SELECT id, ts FROM events ORDER BY ts LIMIT 9',
        "SELECT id, CASE WHEN k = 1 THEN ts WHEN k = 2 THEN TIMESTAMP '2000-01-01 00:00:00' END AS c FROM events",
        'SELECT e.id, o.opened FROM events e JOIN openings o ON e.k = o.k WHERE e.ts > o.opened',
        'SELECT e.id, o.opened, o.d FROM events e LEFT JOIN openings o ON e.k = o.k',
        'SELECT DISTINCT ts FROM events WHERE id < 500',
        "SELECT MIN(ts) AS lo, MAX(ts) AS hi, COUNT(*) AS n FROM events WHERE id < 0",
    ]

    @BeforeAll
    static void data() {
        def start = LocalDateTime.of(2026, 1, 30, 21, 17, 3)
        events = (0..<3_000).collect { int i -> [id: i, ts: i % 11 == 5 ? null : start.plus(i * 388_033L, ChronoUnit.MILLIS), d: LocalDate.of(2026, 1, 30).plusDays(i % 20), k: i % 5, v: (float) (i % 40)] }
        def stored = { List<Map<String, Object>> rows -> rows.collect { r -> r.collectEntries { k, v -> [k, v instanceof LocalDateTime ? TimeFn.micros(v) : v instanceof LocalDate ? (int) v.toEpochDay() : v] } as Map<String, Object> } }
        XolveSqlTest.write(dir.resolve('events.parquet'), 'message e { required int32 id; optional int64 ts (TIMESTAMP(MICROS,false)); required int32 d (DATE); required int32 k; required float v; }', stored(events))
        XolveSqlTest.write(dir.resolve('openings.parquet'), 'message o { required int32 k; optional int64 opened (TIMESTAMP(MILLIS,false)); required int32 d (DATE); }',
                (0..3).collect { [k: it, opened: it == 2 ? null : (Object) TimeFn.micros(start.plusDays(it * 3)).intdiv(1000).longValue(), d: (int) LocalDate.of(2026, 1, 1 + it).toEpochDay()] as Map<String, Object> })
        micros = (0..<2_000).collect { int i -> [id: i, ts: start.plus(i * 7_777_777L, ChronoUnit.MICROS)] }
        XolveSqlTest.write(dir.resolve('micros.parquet'), 'message m { required int32 id; required int64 ts (TIMESTAMP(MICROS,false)); }', stored(micros))
        engine = tables(new XolveSql())
    }

    static XolveSql tables(XolveSql sql) { ['events', 'openings', 'micros'].each { sql.table(it, dir.resolve("${it}.parquet")) }; sql }

    static List<List<Object>> run(String sql, XolveSql on = engine) { on.execute(sql, new CpuBackend()).rows }

    @Test
    void asCalciteHasIt() {
        def props = new Properties()
        [lex: 'JAVA', quoting: 'DOUBLE_QUOTE', caseSensitive: 'false'].each { k, v -> props.setProperty(k, v) }
        DriverManager.getConnection('jdbc:calcite:', props).withCloseable { conn ->
            def calcite = conn.unwrap(CalciteConnection)
            ['events', 'openings'].each { calcite.rootSchema.add(it, engine.tables[it]) }
            QUERIES.each { String sql ->
                List<List<Object>> expected = []
                calcite.createStatement().withCloseable { st ->
                    def rs = st.executeQuery(sql)
                    int n = rs.metaData.columnCount
                    while (rs.next()) expected << (1..n).collect { rs.getObject(it) }
                }
                def actual = run(sql)
                boolean ordered = sql.contains('ORDER BY')
                def norm = { List<List<Object>> rows -> rows.collect { r -> r.collect { it instanceof java.sql.Timestamp ? it.toLocalDateTime() : it instanceof java.sql.Date ? it.toLocalDate() : it } } }
                XolveSqlTest.compare(sql, ordered ? norm(expected) : XolveSqlTest.sort(norm(expected)), ordered ? actual : XolveSqlTest.sort(actual))
            }
        }
    }

    @Test
    void microsecondsAreKept() {
        assert run('SELECT id, ts FROM micros') == micros.collect { [it.id, it.ts] }
        def at = micros[1234].ts
        assert run("SELECT id FROM micros WHERE ts = TIMESTAMP '${at.toString().replace('T', ' ')}'") == [[1234]]
        assert run("SELECT id FROM micros WHERE ts >= TIMESTAMP '${at.plusNanos(1000).toString().replace('T', ' ')}' ORDER BY id LIMIT 1") == [[1235]]
        assert run("SELECT COUNT(*) FROM micros WHERE ts < '2026-01-30 22:00:00'") == [[micros.count { it.ts < LocalDateTime.of(2026, 1, 30, 22, 0) } as long]]
        assert run('SELECT MIN(ts), MAX(ts) FROM micros') == [[micros[0].ts, micros[-1].ts]]
        assert run("SELECT TIMESTAMP '2026-01-02 03:04:05.123456' AS t") == [[LocalDateTime.of(2026, 1, 2, 3, 4, 5, 123_456_000)]]
        def sql = engine.execute("SELECT id FROM micros WHERE ts > TIMESTAMP '2026-03-01 00:00:00' - INTERVAL '1' DAY", new CpuBackend())
        assert sql.rows == [] && sql.profile.any { it.contains('pruned') }            // the subtraction is done before the scan
    }

    @Test
    void xolvesOwnFunctions() {
        def some = events.findAll { it.ts != null }
        def one = { String e -> run("SELECT id, $e AS v FROM events WHERE ts IS NOT NULL").collectEntries { [it[0], it[1]] } }
        def by = { Closure c -> some.collectEntries { [it.id, c(it.ts)] } }
        assert one("XOLVE_DATE_TRUNC('week', ts)") == by { it.truncatedTo(ChronoUnit.DAYS).with(java.time.DayOfWeek.MONDAY) }
        assert one("XOLVE_DATE_TRUNC('minute', ts)") == by { it.truncatedTo(ChronoUnit.MINUTES) }
        assert one("XOLVE_DATEADD('month', 1, ts)") == by { it.plusMonths(1) }
        assert one("XOLVE_DATEADD('second', -100000, ts)") == by { it.minusSeconds(100_000) }
        def from = LocalDateTime.of(2025, 12, 31, 23, 59, 59)
        assert one("XOLVE_DATEDIFF('hour', TIMESTAMP '2025-12-31 23:59:59', ts)") == by { (int) ChronoUnit.HOURS.between(from.truncatedTo(ChronoUnit.HOURS), it.truncatedTo(ChronoUnit.HOURS)) }
        assert one("XOLVE_DATEDIFF('month', DATE '2025-12-31', ts)") == by { it.monthValue }
        // past an INTEGER: refused, not wrapped round
        assert assertThrows(RexToXolve.Refused) { one("XOLVE_DATEDIFF('second', TIMESTAMP '1900-01-01 00:00:00', ts)") }.message.contains('INTEGER')
    }

    @Test
    void nowIsOncePerStatementInTheSessionsZone() {
        def sql = tables(new XolveSql()).clock(Clock.fixed(Instant.parse('2026-01-31T20:00:00.123456Z'), ZoneOffset.UTC))
        def now = { -> run('SELECT CURRENT_TIMESTAMP AS a, LOCALTIMESTAMP AS b, CURRENT_TIMESTAMP(0) AS c, CURRENT_DATE AS d FROM events LIMIT 1', sql)[0] }
        def utc = LocalDateTime.of(2026, 1, 31, 20, 0, 0, 123_456_000)
        assert now() == [utc, utc, utc.truncatedTo(ChronoUnit.SECONDS), utc.toLocalDate()]
        assert run('SELECT COUNT(*) FROM events WHERE ts <= CURRENT_TIMESTAMP', sql) == [[events.count { it.ts != null && it.ts <= utc } as long]]
        assert run("SELECT COUNT(*) FROM events WHERE ts > CURRENT_TIMESTAMP - INTERVAL '6' HOUR AND ts <= CURRENT_TIMESTAMP", sql) ==
                [[events.count { it.ts != null && it.ts > utc.minusHours(6) && it.ts <= utc } as long]]
        sql.timeZone('Australia/Brisbane')
        assert now()[0] == utc.plusHours(10) && now()[3] == LocalDate.of(2026, 2, 1)
    }

    @Test
    void boundAndTyped() {
        String q = 'SELECT COUNT(*) AS n FROM events WHERE ts >= ? AND d = ?'
        assert engine.parameterTypes(q) == [SqlTypeName.TIMESTAMP, SqlTypeName.DATE]
        def from = LocalDateTime.of(2026, 2, 1, 1, 2, 3, 456_789_000), day = LocalDate.of(2026, 2, 3)
        assert run(XolveSql.bind(q, [from, day])) == [[events.count { it.ts != null && it.ts >= from && it.d == day } as long]]
    }

    @Test
    void refusedWithTheReason() {
        ["SELECT ts + INTERVAL '0.0005' SECOND AS t FROM events"                  : 'finer than a millisecond',
         'SELECT SUM(EXTRACT(MILLISECOND FROM ts)) AS s FROM events'              : 'MILLISECOND',
         'SELECT EXTRACT(HOUR FROM d) AS h FROM events'                           : 'HOUR',
         'SELECT FLOOR(ts TO WEEK) AS w FROM events'                              : "XOLVE_DATE_TRUNC('week', d)",
         "SELECT id FROM events WHERE ts > TIMESTAMP '2026-01-01 00:00:00.1234567'": 'finer than a microsecond',
         'SELECT CAST(ts AS TIMESTAMP(0)) AS t FROM events'                       : 'drops digits',
         'SELECT (ts - TIMESTAMP \'2026-01-01 00:00:00\') DAY AS i FROM events'   : 'XOLVE_DATEDIFF',
         "SELECT id FROM events WHERE ts > 'yesterday'"                           : 'yesterday',
         'SELECT a.id FROM events a JOIN events b ON a.ts = b.ts'                 : 'joins on integer and string keys'].each { q, why ->
            def e = assertThrows(RexToXolve.Refused, { run(q) }, q)
            assert e.message.contains(why), "$q: $e.message"
        }
    }
}
