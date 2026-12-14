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

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.NanoTime
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import xolve.exec.CpuBackend
import xolve.expr.TimeFn

import java.nio.file.Files
import java.nio.file.Path
import java.time.*
import java.time.temporal.ChronoUnit
import java.time.temporal.IsoFields

import static org.junit.jupiter.api.Assertions.assertThrows

/** TIMESTAMP WITH TIME ZONE in SQL, in sessions of several time zones, against java.time. */
class ZonedTimestampSqlTest {
    @TempDir
    static Path dir
    static List<Map<String, Object>> rows

    static final List<String> ZONES = ['America/New_York', 'Australia/Lord_Howe', 'America/Havana', 'UTC', 'Asia/Kolkata']

    static {
        def r = new Random(23)
        // a year or so of moments, many of them in the hours round the changes of the clocks above
        def changes = ZONES.collectMany { z -> def rules = ZoneId.of(z).rules; def found = []; for (def t = rules.nextTransition(Instant.parse('2025-01-01T00:00:00Z')); t != null && t.instant < Instant.parse('2026-12-31T00:00:00Z'); t = rules.nextTransition(t.instant)) found << t.instant; found }
        def some = { -> r.nextInt(3) == 0 ? changes[r.nextInt(changes.size())].plus(r.nextInt(10_800_000) - 5_400_000, ChronoUnit.MILLIS) : Instant.parse('2025-01-01T00:00:00Z').plus((long) (r.nextDouble() * 6e13), ChronoUnit.MICROS) }
        rows = (0..<12_000).collect { int i -> [id: i, ts: i % 17 == 4 ? null : some(), u: some(), n: LocalDateTime.of(2025, 1, 1, 0, 0).plusMinutes(r.nextInt(900_000)), d: LocalDate.of(2025, 1, 1).plusDays(r.nextInt(700)), k: r.nextInt(5)] }.withIndex().collect { row, i -> i < ZONES.size() ? row + [u: NOON.atZone(ZoneId.of(ZONES[i])).toInstant()] : i == 9 ? row + [u: PARIS] : row }.toSorted { it.u } as List<Map<String, Object>>
    }

    static XolveSql open(String zone) {
        def file = dir.resolve('t.parquet')
        if (!Files.exists(file)) {
            def type = MessageTypeParser.parseMessageType('message m { required int32 id; optional int96 ts; required int64 u (TIMESTAMP(MICROS,true)); required int64 n (TIMESTAMP(MICROS,false)); required int32 d (DATE); required int32 k; }')
            def factory = new SimpleGroupFactory(type)
            ExampleParquetWriter.builder(new LocalOutputFile(file)).withConf(new PlainParquetConfiguration()).withType(type).withRowGroupSize(60_000L).build().withCloseable { w ->
                rows.each { row ->
                    def g = factory.newGroup().append('id', (int) row.id)
                    if (row.ts != null) { def z = row.ts.atOffset(ZoneOffset.UTC); g.append('ts', new NanoTime((int) (z.toLocalDate().toEpochDay() + 2_440_588L), z.toLocalTime().toNanoOfDay())) }
                    w.write(g.append('u', TimeFn.micros((Instant) row.u)).append('n', TimeFn.micros((LocalDateTime) row.n)).append('d', (int) row.d.toEpochDay()).append('k', (int) row.k))
                }
            }
        }
        new XolveSql().timeZone(zone).table('t', file)
    }

    /** expressions, and what they are of a row, whose moments are given as the zone's: ZonedDateTimes */
    static final Map<String, Closure> VALUES = [
            'ts': { it.ts?.toOffsetDateTime() }, 'EXTRACT(HOUR FROM ts)': { it.ts?.hour }, 'MINUTE(ts)': { it.ts?.minute }, 'YEAR(u)': { it.u.year }, 'EXTRACT(DOY FROM u)': { it.u.dayOfYear }, 'EXTRACT(WEEK FROM u)': { it.u.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR) },
            'CAST(ts AS DATE)': { it.ts?.toLocalDate() }, 'CAST(ts AS TIMESTAMP)': { it.ts?.toLocalDateTime() }, 'CAST(n AS TIMESTAMP WITH TIME ZONE)': { it.n.atZone(it.u.zone).toOffsetDateTime() }, 'CAST(d AS TIMESTAMP WITH LOCAL TIME ZONE)': { it.d.atStartOfDay(it.u.zone).toOffsetDateTime() },
            'FLOOR(ts TO HOUR)': { it.ts?.truncatedTo(ChronoUnit.HOURS)?.toOffsetDateTime() }, 'FLOOR(u TO DAY)': { it.u.toLocalDate().atStartOfDay(it.u.zone).toOffsetDateTime() }, "XOLVE_DATE_TRUNC('month', u)": { it.u.toLocalDate().withDayOfMonth(1).atStartOfDay(it.u.zone).toOffsetDateTime() },
            "u + INTERVAL '1' DAY": { it.u.plusDays(1).toOffsetDateTime() }, "u + INTERVAL '24' HOUR": { it.u.plusHours(24).toOffsetDateTime() }, "u - INTERVAL '1 2:30' DAY TO MINUTE": { it.u.minusDays(1).minusMinutes(150).toOffsetDateTime() }, "u - INTERVAL '1' MONTH": { it.u.minusMonths(1).toOffsetDateTime() },
            "XOLVE_DATEADD('week', 2, u)": { it.u.plusWeeks(2).toOffsetDateTime() }, "XOLVE_DATEDIFF('day', ts, u)": { it.ts == null ? null : (int) ChronoUnit.DAYS.between(it.ts.toLocalDate(), it.u.toLocalDate()) },
            "XOLVE_DATEDIFF('hour', u, u + INTERVAL '1' DAY)": { (int) ChronoUnit.HOURS.between(it.u.truncatedTo(ChronoUnit.HOURS), it.u.plusDays(1).truncatedTo(ChronoUnit.HOURS)) },
            "CASE WHEN k > 2 THEN u ELSE ts END": { (it.k > 2 ? it.u : it.ts)?.toOffsetDateTime() }, 'COALESCE(ts, u)': { (it.ts ?: it.u).toOffsetDateTime() }, 'CASE WHEN k > 2 THEN u ELSE n END': { (it.k > 2 ? it.u : it.n.atZone(it.u.zone)).toOffsetDateTime() }]

    static final LocalDateTime NOON = LocalDateTime.of(2025, 6, 1, 12, 0)
    static final Instant PARIS = Instant.parse('2025-06-01T10:00:00Z')

    static final Map<String, Closure> FILTERS = [
            "u >= TIMESTAMP '2026-03-08 02:30:00'": { it.u >= LocalDateTime.of(2026, 3, 8, 2, 30).atZone(it.u.zone) }, "u < '2025-11-02 01:30:00'": { it.u < LocalDateTime.of(2025, 11, 2, 1, 30).atZone(it.u.zone) }, "u > DATE '2026-01-31'": { it.u > LocalDate.of(2026, 1, 31).atStartOfDay(it.u.zone) },
            "u > TIMESTAMP '2026-01-31 10:30:00+02:00'": { it.u.toInstant() > Instant.parse('2026-01-31T08:30:00Z') }, "u > CAST('2026-01-31 10:30:00Z' AS TIMESTAMP WITH TIME ZONE)": { it.u.toInstant() > Instant.parse('2026-01-31T10:30:00Z') },
            "TIMESTAMP WITH TIME ZONE '2026-01-31 10:30:00 Europe/Paris' <= u": { it.u.toInstant() >= Instant.parse('2026-01-31T09:30:00Z') }, 'ts < u': { it.ts != null && it.ts.toInstant() < it.u.toInstant() }, 'u > n': { it.u > it.n.atZone(it.u.zone) }, 'u < d': { it.u < it.d.atStartOfDay(it.u.zone) },
            "CAST(u AS DATE) = DATE '2025-11-02'": { it.u.toLocalDate() == LocalDate.of(2025, 11, 2) }, "CAST(u AS DATE) BETWEEN DATE '2026-03-08' AND DATE '2026-04-05'": { it.u.toLocalDate() >= LocalDate.of(2026, 3, 8) && it.u.toLocalDate() <= LocalDate.of(2026, 4, 5) }, 'YEAR(u) = 2025 AND MONTH(u) = 11': { it.u.year == 2025 && it.u.monthValue == 11 },
            // each way a constant can be written, alone and in one range with another
            "u = TIMESTAMP '2025-06-01 12:00:00'": { it.u == NOON.atZone(it.u.zone) }, "u = CAST('2025-06-01 12:00:00' AS TIMESTAMP WITH LOCAL TIME ZONE)": { it.u == NOON.atZone(it.u.zone) }, "u = TIMESTAMP WITH LOCAL TIME ZONE '2025-06-01 12:00:00'": { it.u == NOON.atZone(it.u.zone) },
            "u = CAST(TIMESTAMP '2025-06-01 12:00:00' AS TIMESTAMP WITH LOCAL TIME ZONE)": { it.u == NOON.atZone(it.u.zone) }, "u IN ('2025-06-01 12:00:00', '2025-06-01 12:00:00 Europe/Paris')": { it.u == NOON.atZone(it.u.zone) || it.u.toInstant() == PARIS }, "u IN (TIMESTAMP '2025-06-01 12:00:00', TIMESTAMP '2025-06-02 12:00:00')": { it.u == NOON.atZone(it.u.zone) },
            "u = '2025-06-01 12:00:00 Europe/Paris'": { it.u.toInstant() == PARIS }, "u > TIMESTAMP '2025-05-20 12:00:00' AND u < CAST('2025-06-01 12:00:00 Europe/Paris' AS TIMESTAMP WITH LOCAL TIME ZONE)": { it.u > LocalDateTime.of(2025, 5, 20, 12, 0).atZone(it.u.zone) && it.u.toInstant() < PARIS },
            "u BETWEEN '2025-06-01 12:00:00 Europe/Paris' AND TIMESTAMP '2025-06-03 12:00:00'": { it.u.toInstant() >= PARIS && it.u <= LocalDateTime.of(2025, 6, 3, 12, 0).atZone(it.u.zone) }, "u NOT BETWEEN TIMESTAMP '2025-02-01 00:00:00' AND TIMESTAMP '2026-10-01 00:00:00Z'": { it.u < LocalDateTime.of(2025, 2, 1, 0, 0).atZone(it.u.zone) || it.u.toInstant() > Instant.parse('2026-10-01T00:00:00Z') },
            'EXTRACT(HOUR FROM ts) IN (1, 2)': { it.ts?.hour in [1, 2] }, 'ts IS NULL': { it.ts == null }, "NOT (CAST(u AS DATE) > DATE '2025-04-06')": { it.u.toLocalDate() <= LocalDate.of(2025, 4, 6) }, "u IN (TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-02-01 00:00:00')": { false },
            "FLOOR(u TO DAY) = TIMESTAMP '2025-04-06 00:00:00'": { it.u.toLocalDate() == LocalDate.of(2025, 4, 6) }]

    static int check(XolveSql sql, String zone, xolve.exec.Backend b) {
        def id = ZoneId.of(zone)
        def zoned = rows.collect { r -> r + [ts: r.ts?.atZone(id), u: r.u.atZone(id)] }.toSorted { it.id }
        VALUES.each { String e, Closure of ->
            def got = sql.execute("SELECT id, $e AS v FROM t".toString(), b).rows.toSorted { it[0] }
            zoned.eachWithIndex { r, int i -> def want = of(r); assert got[i][1] == want, "$zone: $e of $r is $want, not ${got[i][1]}" }
        }
        FILTERS.each { String f, Closure keep ->
            assert sql.execute("SELECT id FROM t WHERE $f".toString(), b).rows*.get(0).toSorted() == zoned.findAll(keep)*.id, "$zone: $f"
        }
        VALUES.size() + FILTERS.size()
    }

    @Test
    void asJavaTimeHasIt() { ZONES.each { check(open(it), it, new CpuBackend()) } }

    @Test
    void groupedSortedAndJoined() {
        ZONES.each { String zone ->
            def id = ZoneId.of(zone), sql = open(zone), one = { String q -> sql.execute(q, new CpuBackend()).rows }
            // a day is one group however many midnights its clock shows
            def days = rows.groupBy { it.u.atZone(id).toLocalDate() }
            assert one('SELECT FLOOR(u TO DAY) AS starts, COUNT(*) AS n, MIN(ts) AS a, MAX(u) AS b FROM t GROUP BY FLOOR(u TO DAY) ORDER BY starts') == days.sort().collect { d, g ->
                [d.atStartOfDay(id).toOffsetDateTime(), g.size() as long, g*.ts.findAll { it != null }.min()?.atZone(id)?.toOffsetDateTime(), g*.u.max().atZone(id).toOffsetDateTime()] }
            assert one("SELECT EXTRACT(HOUR FROM ts) AS h, COUNT(*) AS n FROM t WHERE ts IS NOT NULL GROUP BY EXTRACT(HOUR FROM ts) HAVING MAX(ts) > TIMESTAMP '2025-06-01 00:00:00'").toSorted { it[0] } ==
                    rows.findAll { it.ts != null }.groupBy { it.ts.atZone(id).hour }.sort().collect { h, g -> [h, g.size() as long] }
            assert one('SELECT id, u FROM t ORDER BY u DESC, id LIMIT 5') == rows.toSorted { a, b -> b.u <=> a.u ?: a.id <=> b.id }.take(5).collect { [it.id, it.u.atZone(id).toOffsetDateTime()] }
            assert one('SELECT ts FROM t ORDER BY ts DESC NULLS LAST LIMIT 3')*.get(0) == rows*.ts.findAll { it != null }.sort().reverse().take(3)*.atZone(id)*.toOffsetDateTime()
            assert one('SELECT MAX(EXTRACT(HOUR FROM u)) FROM t') == [[23]] && one("SELECT MIN(u) + INTERVAL '1' DAY FROM t")[0][0] == rows*.u.min().atZone(id).plusDays(1).toOffsetDateTime()
            // carried and computed with on both sides of a join
            def latest = rows.groupBy { it.k }.collectEntries { k, g -> [k, g*.u.max()] }
            def joined = one("SELECT a.id, b.u, a.ts FROM t a JOIN (SELECT k, MAX(u) AS u FROM t GROUP BY k) b ON a.k = b.k WHERE a.ts > b.u - INTERVAL '40' DAY AND a.id < 4000").toSorted { it[0] }
            assert joined == rows.findAll { it.id < 4000 && it.ts != null && it.ts.atZone(id) > latest[it.k].atZone(id).minusDays(40) }.toSorted { it.id }.collect { [it.id, latest[it.k].atZone(id).toOffsetDateTime(), it.ts.atZone(id).toOffsetDateTime()] }
            def self = one('SELECT a.id, b.u, EXTRACT(HOUR FROM b.u) FROM t a JOIN t b ON a.id = b.id WHERE a.id < 300 AND b.u > a.n').toSorted { it[0] }
            assert self == rows.findAll { it.id < 300 && it.u.atZone(id) > it.n.atZone(id) }.toSorted { it.id }.collect { [it.id, it.u.atZone(id).toOffsetDateTime(), it.u.atZone(id).hour] }
        }
    }

    @Test
    void rowGroupsAreRuledOut() {
        def sql = open('America/New_York')
        ["u > TIMESTAMP '2026-10-01 00:00:00'", "CAST(u AS DATE) = DATE '2025-11-02'", "YEAR(u) < 2025", "u + INTERVAL '3' HOUR < TIMESTAMP '2025-02-01 00:00:00'"].each {
            def plan = sql.execute("SELECT id FROM t WHERE $it".toString(), new CpuBackend()).profile.join(' ')
            assert plan.contains('pruned'), "$it: $plan"
        }
    }

    /** the statement's moment is one, in the hour the clock shows twice too */
    @Test
    void now() {
        def sql = open('America/New_York')
        ['2025-11-02T05:30:00.123456Z', '2025-11-02T06:30:00.123456Z', '2026-03-08T07:00:00Z'].each { String at ->
            def t = Instant.parse(at), id = ZoneId.of('America/New_York')
            sql.clock(Clock.fixed(t, id))
            [['u > CURRENT_TIMESTAMP', { it.u > t }], ["u > CURRENT_TIMESTAMP - INTERVAL '2' HOUR", { it.u > t.minusSeconds(7200) }], ["u > CURRENT_TIMESTAMP - INTERVAL '1' DAY", { it.u > t.atZone(id).minusDays(1).toInstant() }],
             ['CAST(u AS DATE) = CURRENT_DATE', { it.u.atZone(id).toLocalDate() == t.atZone(id).toLocalDate() }]].each { String f, Closure keep ->
                assert sql.execute("SELECT id FROM t WHERE $f".toString(), new CpuBackend()).rows*.get(0).toSorted() == rows.findAll(keep)*.id.toSorted(), "$f at $at"
            }
            assert sql.execute('SELECT CURRENT_TIMESTAMP FROM t WHERE id = 1', new CpuBackend()).rows == [[LocalDateTime.ofInstant(t, id)]]
        }
    }

    @Test
    void constantsAndParameters() {
        def sql = open('Asia/Kolkata'), one = { String q -> sql.execute(q, new CpuBackend()).rows }
        def at = OffsetDateTime.parse('2026-01-31T10:30:00+05:30')
        assert one("SELECT TIMESTAMP '2026-01-31 05:00:00Z', TIMESTAMP '2026-01-31 07:00:00+02', CAST('2026-01-31 10:30:00' AS TIMESTAMP WITH TIME ZONE), TIMESTAMP '2026-01-31 10:30:00' FROM t WHERE id = 3") == [[at, at, at, at.toLocalDateTime()]]
        assert one("SELECT TIMESTAMP '2026-01-31 05:00:00Z'") == [[at]]
        [Instant.parse('2026-01-31T05:00:00Z'), at, at.atZoneSameInstant(ZoneId.of('Europe/Paris')), Instant.parse('2026-01-31T05:00:00.120001Z')].each { v ->
            assert one(XolveSql.bind('SELECT COUNT(*) FROM t WHERE u > ?', [v])) == [[rows.count { it.u > (v instanceof Instant ? v : v.toInstant()) } as long]]
        }
        assert sql.parameterTypes('SELECT id FROM t WHERE u > ?')*.name() == ['TIMESTAMP_WITH_LOCAL_TIME_ZONE']
    }

    @Test
    void refusedRatherThanWrong() {
        def sql = open('UTC')
        ['SELECT CAST(u AS VARCHAR) FROM t': "engines don't agree", 'SELECT a.id FROM t a JOIN t b ON a.u = b.u': 'integer and string keys', 'SELECT SUM(id) FROM t WHERE u > 5': null, "SELECT id FROM t WHERE u > '2026-01-31 10:30:00 Mars/Olympus'": 'Mars/Olympus',
         "SELECT id FROM t WHERE u > 'yesterday'": "isn't a date and time", 'SELECT CAST(u AS BIGINT) FROM t': null].each { String q, String why ->
            def e = assertThrows(Exception, { sql.execute(q, new CpuBackend()) }, q)
            if (why != null) assert e.message.contains(why), "$q: $e.message"
        }
    }

    /** with a device: ./gradlew :xolve-sql:testZonesSqlGpu */
    static void main(String[] args) {
        dir = Files.createTempDirectory('xolve-zones-sql')
        def b = xolve.Query.backend('gpu')
        ((xolve.exec.TornadoBackend) b).minCostForGpu = 0
        println "${b.name}: " + ZONES.sum { check(open(it), it, b) } + " expressions and filters over ${rows.size()} rows in ${ZONES.size()} time zones"
    }
}
