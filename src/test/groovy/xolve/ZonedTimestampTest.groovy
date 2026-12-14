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
package xolve

import org.apache.arrow.memory.RootAllocator
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.NanoTime
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.expr.*

import java.nio.file.Files
import java.nio.file.Path
import java.time.*
import java.time.temporal.ChronoUnit

import static org.junit.jupiter.api.Assertions.assertThrows

/** TIMESTAMP WITH TIME ZONE: moments, and the dates and times zones' clocks show for them, against java.time. */
class ZonedTimestampTest {
    @TempDir
    Path dir

    static Instant at(long micros) { Instant.EPOCH.plus(micros, ChronoUnit.MICROS) }

    /** zones that change the usual way, at midnight, by half an hour, by a day, by odd amounts, or not at all */
    static final List<String> ZONES = ['America/New_York', 'Europe/London', 'America/Havana', 'Australia/Lord_Howe', 'Pacific/Apia', 'Asia/Kolkata', 'UTC', '+05:30', 'Africa/Casablanca', 'America/Sao_Paulo', 'Asia/Manila']

    /** moments of every age, and those around each of a zone's changes */
    static List<Instant> moments(String zone, int some, Random r = new Random(17)) {
        def t = ZoneTable.of(zone)
        def near = (0..<t.at.length).findAll { it < 260 }.collectMany { i -> [0L, -1L, 1L, 1_800_000_000L, -1_800_000_000L, 5_400_000_000L, -5_400_000_000L, (r.nextLong() % 90_000_000_000L)].collect { at(t.at[i] + it) } }
        near + (0..<some).collect { at((r.nextLong() % 250_000_000_000_000_000L)) } + [LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999_999_000).toInstant(ZoneOffset.UTC), Instant.EPOCH]
    }

    @Test
    void everyZonesClock() {
        def r = new Random(3)
        int zones = 0, times = 0
        ZoneId.availableZoneIds.each { String zone ->
            def t = ZoneTable.of(zone), id = ZoneId.of(zone)
            zones++
            def cases = (0..<t.at.length).findAll { it < 300 || r.nextInt(200) == 0 }.collectMany { i -> [t.at[i] - 1, t.at[i], t.at[i] + 1, t.at[i] + r.nextLong() % 10_000_000_000L] } + (0..<50).collect { r.nextLong() % 250_000_000_000_000_000L }
            cases.each { long m ->
                times++
                def shown = LocalDateTime.ofInstant(at(m), id)
                assert TimeFn.dateTime(t.local(m)) == shown, "$zone $m"
                // and back, from what is shown, skipped, or shown twice
                [shown, shown.plusMinutes(20), shown.minusMinutes(50)].each { assert at(t.moment(TimeFn.micros(it))) == it.atZone(id).toInstant(), "$zone $it" }
            }
        }
        assert zones > 500 && times > 100_000
    }

    /** a filter on what a clock shows, as one on the moments: what files are pruned by */
    @Test
    void asRangesOfMoments() {
        def r = new Random(5)
        ZONES.each { String zone ->
            def t = ZoneTable.of(zone), ts = new Col('ts')
            def shown = [TimeFn.date(TimeFn.local(ts, zone)), TimeFn.part('year', TimeFn.local(ts, zone)), TimeFn.trunc('hour', TimeFn.local(ts, zone)), TimeFn.trunc('month', TimeFn.local(ts, zone)), TimeFn.local(ts, zone)]
            def moments = moments(zone, 20, r).findAll { it.atZone(ZoneOffset.UTC).year in 1800..2200 }
            moments.shuffle(r)
            moments.take(60).each { Instant m ->
                shown.each { Expr f ->
                    def v = RowEvaluator.eval(f, [ts: m])
                    def lit = new Lit((Number) v, v instanceof Integer ? 'int' : 'long')
                    ['==', '!=', '<', '<=', '>', '>='].each { String op ->
                        def written = new Cmp(op, f, lit), range = Ranges.pruning(written)
                        if (zone != 'UTC' && !(f instanceof Cast && zone == '+05:30')) assert !range.toString().contains('offset'), "$zone: $written is $range"
                        ([m] + (0..<12).collect { m.plus(r.nextLong() % 100_000_000_000L, ChronoUnit.MICROS) }).each { x ->
                            assert RowEvaluator.eval(range, [ts: x]) == RowEvaluator.eval(written, [ts: x]), "$zone: $written is $range, at $x"
                        }
                    }
                }
            }
        }
    }

    static void write(Path file, String type, List<Object> values) {
        def schema = MessageTypeParser.parseMessageType("message m { required int32 id; optional $type ts; }")
        def factory = new SimpleGroupFactory(schema)
        ExampleParquetWriter.builder(new LocalOutputFile(file)).withConf(new PlainParquetConfiguration()).withType(schema).withRowGroupSize(60_000L).build().withCloseable { w ->
            values.eachWithIndex { v, int i ->
                def g = factory.newGroup().append('id', i)
                if (v instanceof NanoTime) g.append('ts', v) else if (v != null) g.append('ts', (long) v)
                w.write(g)
            }
        }
    }

    static NanoTime int96(Instant t) { def u = t.atOffset(ZoneOffset.UTC); new NanoTime((int) (u.toLocalDate().toEpochDay() + 2_440_588L), u.toLocalTime().toNanoOfDay()) }

    static long micros(Instant t) { TimeFn.micros(t) }

    /** every function, in every zone, in kernels, over an INT96 file */
    static int check(Backend b, Path dir, List<String> zones = ZONES, int some = 1500) {
        int n = 0
        zones.each { String zone ->
            def id = ZoneId.of(zone), all = moments(zone, some)
            def values = all.withIndex().collect { v, i -> i % 13 == 5 ? null : v }
            def file = dir.resolve("${zone.replaceAll(/\W/, '_')}.parquet")
            write(file, 'int96', values.collect { it == null ? null : int96(it) })
            def ts = new Col('ts')
            Map<String, List> cases = [
                    shown: [TimeFn.local(ts, zone), { it.toLocalDateTime() }], hour: [TimeFn.part('hour', TimeFn.local(ts, zone)), { it.hour }], minute: [TimeFn.part('minute', TimeFn.local(ts, zone)), { it.minute }],
                    date: [TimeFn.date(TimeFn.local(ts, zone)), { (int) it.toLocalDate().toEpochDay() }], year: [TimeFn.part('year', TimeFn.local(ts, zone)), { it.year }], isodow: [TimeFn.part('isodow', TimeFn.local(ts, zone)), { it.dayOfWeek.value }],
                    tminute: [TimeFn.truncMoment('minute', ts, zone), { it.truncatedTo(ChronoUnit.MINUTES).toInstant() }], thour: [TimeFn.truncMoment('hour', ts, zone), { it.truncatedTo(ChronoUnit.HOURS).toInstant() }],
                    tday: [TimeFn.truncMoment('day', ts, zone), { it.toLocalDate().atStartOfDay(id).toInstant() }], tmonth: [TimeFn.truncMoment('month', ts, zone), { it.toLocalDate().withDayOfMonth(1).atStartOfDay(id).toInstant() }],
                    phours: [TimeFn.addMoment('hour', 30, ts, zone), { it.plusHours(30).toInstant() }], pdays: [TimeFn.addMoment('day', -1, ts, zone), { it.plusDays(-1).toInstant() }], pmonths: [TimeFn.addMoment('month', 7, ts, zone), { it.plusMonths(7).toInstant() }],
                    days: [TimeFn.diffMoments('day', TimeFn.instantOf(Instant.parse('2020-03-08T12:00:00Z')), ts, zone), { ChronoUnit.DAYS.between(Instant.parse('2020-03-08T12:00:00Z').atZone(id).toLocalDate(), it.toLocalDate()) }]]
            // a few at a time: a device's task takes only so many columns
            List<Map> rows = values.indices.collect { [:] }
            cases.keySet().collate(b.name == 'cpu' ? 20 : 3).each { List<String> some3 ->
                def ran = Query.parquet(file).project([id: 'id'] + some3.collectEntries { [it, cases[it][0]] }).execute(b)
                if (b.name != 'cpu') assert ran.profile.any { it.contains('on tornado') }, "$some3 in $zone: $ran.profile"
                assert ran.rows.size() == values.size()
                ran.rows.each { rows[it.id].putAll(it) }
            }
            values.eachWithIndex { v, i ->
                def z = v?.atZone(id)
                // java.time's year has no room for what is taken from the first, or added to the last
                cases.each { k, c ->
                    def got = rows[i][k], want = v == null ? null : c[1].call(z)
                    if (got instanceof LocalDate) got = (int) got.toEpochDay()
                    assert got == want, "$zone: $k of $v ($z) is $want, not $got, on $b.name"
                    n++
                }
            }
            // filters, kept off none of the rows they should have
            def noon = values.findAll { it != null && it.atZone(id).hour == 12 }.size()
            assert Query.parquet(file).filter(new Cmp('==', TimeFn.part('hour', TimeFn.local(ts, zone)), new Lit(12, 'int'))).execute(b).rows.size() == noon
        }
        n
    }

    @Test
    void inKernels() { assert check(new CpuBackend(), dir) > 100_000 }

    @Test
    void howeverAFileKeepsThem() {
        def r = new Random(9)
        // few values, so in a dictionary, and many, so not
        [40, 5000].each { int distinct ->
            def some = (0..<distinct).collect { at((r.nextLong() % 4_000_000_000_000_000L).intdiv(1000) * 1000) }
            def values = (0..<9000).collect { it % 11 == 3 ? null : some[r.nextInt(distinct)] }
            ['int96': { int96(it) }, 'int64 (TIMESTAMP(MICROS,true))': { micros(it) }, 'int64 (TIMESTAMP(MILLIS,true))': { micros(it).intdiv(1000) }, 'int64 (TIMESTAMP(NANOS,true))': { micros(it) * 1000 }].each { String type, Closure stored ->
                def file = dir.resolve("${type.replaceAll(/\W/, '')}${distinct}.parquet")
                def (String kept, String how) = type.contains(' ') ? type.split(' ', 2) : [type, '']
                write(file, "$kept ts $how; optional int32 x".replace(' ts ', ' ts '), values.collect { it == null ? null : stored(it) }, true)
                def rows = Query.parquet(file).project(id: 'id', ts: 'ts').execute(new CpuBackend()).rows.sort { it.id }
                assert rows*.ts == values, type
                new RootAllocator().withCloseable { a -> new xolve.ops.ParquetScan([file], ['ts'], a).withCloseable { s ->
                    s.fastDecoder = false
                    int i = 0
                    for (def b = s.next(); b != null; b = s.next()) for (int k = 0; k < b.rowCount; k++, i++) assert (b.vector('ts').isNull(k) ? null : at((long) b.vector('ts').getObject(k))) == values[i]
                    assert i == values.size()
                } }
                // the DSL: compared with a moment, grouped, sorted and written
                def cut = some.toSorted()[distinct.intdiv(2)], kinds = values.findAll { it != null && it >= cut }
                def q = { Query.parquet(file).filter("ts >= instant('$cut')") }
                assert q().execute(new CpuBackend()).rows.size() == kinds.size()
                assert Query.parquet(file).aggregate(['ts'], xolve.ops.HashAggregate.count()).execute(new CpuBackend()).rows.collectEntries { [it.ts, it.count] } == values.countBy { it }
                assert Query.parquet(file).aggregate([], xolve.ops.HashAggregate.min('ts'), xolve.ops.HashAggregate.max('ts')).execute(new CpuBackend()).rows == [[min_ts: some.min() in values ? some.min() : values.findAll { it }.min(), max_ts: values.findAll { it }.max()]]
                def out = dir.resolve("out-${file.fileName}")
                q().write(out, new CpuBackend())
                assert Query.parquet(out).execute(new CpuBackend()).rows*.ts.sort() == kinds.sort()
                if (kept == 'int64' && distinct > 40) assert q().execute(new CpuBackend()).rows.size() == kinds.size()
            }
        }
    }

    static void write(Path file, String column, List<Object> values, boolean given) {
        def schema = MessageTypeParser.parseMessageType("message m { required int32 id; optional $column; }")
        def factory = new SimpleGroupFactory(schema)
        ExampleParquetWriter.builder(new LocalOutputFile(file)).withConf(new PlainParquetConfiguration()).withType(schema).build().withCloseable { w ->
            values.eachWithIndex { v, int i ->
                def g = factory.newGroup().append('id', i)
                if (v instanceof NanoTime) g.append('ts', v) else if (v != null) g.append('ts', (long) v)
                w.write(g)
            }
        }
    }

    @Test
    void refusedRatherThanWrong() {
        def file = dir.resolve('r.parquet')
        write(file, 'int96', [int96(Instant.parse('2026-01-31T10:30:00Z'))])
        def refused = { String f, String why -> def e = assertThrows(IllegalArgumentException, { Query.parquet(file).filter(f).execute(new CpuBackend()) }, f); assert e.message.contains(why), e.message }
        refused('hour(ts) == 10', 'depend on the zone')
        refused("ts > timestamp('2026-01-31 10:30:00')", 'is compared with another')
        refused('ts > 5', 'is compared with another')
        refused('ts * 2 > 5', 'arithmetic on a TIMESTAMP')
        write(dir.resolve('fine.parquet'), 'int96', [new NanoTime(2_440_588, 1_500L)])
        assert assertThrows(UnsupportedOperationException) { Query.parquet(dir.resolve('fine.parquet')).execute(new CpuBackend()) }.message.contains('finer than')
    }

    /** Spark 2's files, and later ones it was told to write as those, have times before 1900 in another calendar */
    @Test
    void sparksOlderCalendar() {
        def old = Instant.parse('1899-12-31T23:59:59Z'), recent = Instant.parse('1900-01-01T00:00:00Z')
        def file = { String name, Map<String, String> says, Instant at, LocalDate day ->
            def f = dir.resolve(name + '.parquet')
            Files.deleteIfExists(f)
            def type = MessageTypeParser.parseMessageType('message m { required int96 a; required int64 b (TIMESTAMP(MICROS,true)); required int32 d (DATE); required int32 id; }')
            ExampleParquetWriter.builder(new LocalOutputFile(f)).withConf(new PlainParquetConfiguration()).withType(type).withExtraMetaData(says).build().withCloseable { w ->
                w.write(new SimpleGroupFactory(type).newGroup().append('a', int96(at)).append('b', micros(at)).append('d', (int) day.toEpochDay()).append('id', 7))
            }
            f
        }
        def read = { Path f, String c -> Query.parquet(f).project((c): c).execute(new CpuBackend()).rows[0][c] }
        def then = LocalDate.of(1582, 10, 14), since = LocalDate.of(1582, 10, 15)
        [[[:], []], [['org.apache.spark.version': '4.3.0'], []], [['org.apache.spark.version': '2.4.8'], ['a', 'b', 'd']], [['org.apache.spark.version': '3.0.1'], ['a']],
         [['org.apache.spark.version': '3.5.0', 'org.apache.spark.legacyINT96': ''], ['a']], [['org.apache.spark.version': '3.5.0', 'org.apache.spark.legacyDateTime': ''], ['b', 'd']]].each { Map says, List<String> refused ->
            def f = file('old', says, old, then)
            ['a', 'b', 'd'].each { String c ->
                if (c in refused) assert assertThrows(UnsupportedOperationException, { read(f, c) }, "$c $says").message.contains('older calendar')
                else assert read(f, c) == (c == 'd' ? then : old), "$c $says"
            }
            assert read(f, 'id') == 7
            f = file('recent', says, recent, since)
            assert [read(f, 'a'), read(f, 'b'), read(f, 'd')] == [recent, recent, since]
        }
    }

    /** with a device: ./gradlew testZonesGpu */
    static void main(String[] args) {
        def b = TornadoBackend.available() ? new TornadoBackend(minCostForGpu: 0) : new CpuBackend()
        println "$b.name: ${check(b, Files.createTempDirectory('xolve-zones'))} dates and times by the clocks of ${ZONES.size()} zones, as java.time has them"
    }
}
