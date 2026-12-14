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

import groovy.transform.CompileStatic
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.types.pojo.Field
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.expr.*
import xolve.io.TableCache
import xolve.memory.DeviceColumn
import xolve.ops.ComputeOperator
import xolve.ops.ValuesScan

import java.nio.file.Path
import java.time.DayOfWeek
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.temporal.ChronoUnit
import java.time.temporal.IsoFields

import static org.junit.jupiter.api.Assertions.assertThrows
import static xolve.expr.Exprs.col
import static xolve.ops.HashAggregate.*

/**
 * TIMESTAMPs against java.time: every function on the CPU (and, from main, on the GPU: testTimesGpu), over
 * the ordinary, the edges of days and units, before 1970, and year 1 to year 9999; and in files: the three
 * units, NULLs, dictionary and plain pages, pruning, the cache, GROUP BY, MIN and MAX, top k, joins, written
 * and read back.
 */
class TimestampTest {
    @TempDir
    static Path dir

    static final Expr T = col('t'), U = col('u')
    static final Map<String, List> FUNCTIONS = ([
            date       : [TimeFn.date(T), { LocalDateTime t, u -> (int) t.toLocalDate().toEpochDay() }],
            hour       : [TimeFn.part('hour', T), { LocalDateTime t, u -> t.hour }],
            minute     : [TimeFn.part('minute', T), { LocalDateTime t, u -> t.minute }],
            second     : [TimeFn.part('second', T), { LocalDateTime t, u -> t.second }],
            year       : [TimeFn.part('year', T), { LocalDateTime t, u -> t.year }],
            month      : [TimeFn.part('month', T), { LocalDateTime t, u -> t.monthValue }],
            isodow     : [TimeFn.part('isodow', T), { LocalDateTime t, u -> t.dayOfWeek.value }],
            week       : [TimeFn.part('week', T), { LocalDateTime t, u -> t.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR) }],
            t_second   : [TimeFn.trunc('second', T), { LocalDateTime t, u -> t.truncatedTo(ChronoUnit.SECONDS) }],
            t_minute   : [TimeFn.trunc('minute', T), { LocalDateTime t, u -> t.truncatedTo(ChronoUnit.MINUTES) }],
            t_hour     : [TimeFn.trunc('hour', T), { LocalDateTime t, u -> t.truncatedTo(ChronoUnit.HOURS) }],
            t_day      : [TimeFn.trunc('day', T), { LocalDateTime t, u -> t.truncatedTo(ChronoUnit.DAYS) }],
            t_week     : [TimeFn.trunc('week', T), { LocalDateTime t, u -> t.truncatedTo(ChronoUnit.DAYS).with(DayOfWeek.MONDAY) }],
            t_month    : [TimeFn.trunc('month', T), { LocalDateTime t, u -> t.truncatedTo(ChronoUnit.DAYS).withDayOfMonth(1) }],
            t_quarter  : [TimeFn.trunc('quarter', T), { LocalDateTime t, u -> t.truncatedTo(ChronoUnit.DAYS).withDayOfMonth(1).withMonth(t.month.firstMonthOfQuarter().value) }],
            t_year     : [TimeFn.trunc('year', T), { LocalDateTime t, u -> t.truncatedTo(ChronoUnit.DAYS).withDayOfYear(1) }],
            a_second   : [TimeFn.add('second', -90, T), { LocalDateTime t, u -> t.minusSeconds(90) }],
            a_hour     : [TimeFn.add('hour', 30, T), { LocalDateTime t, u -> t.plusHours(30) }],
            a_day      : [TimeFn.add('day', -40, T), { LocalDateTime t, u -> t.minusDays(40) }],
            a_month    : [TimeFn.add('month', 1, T), { LocalDateTime t, u -> t.plusMonths(1) }],
            a_year     : [TimeFn.add('year', -4, T), { LocalDateTime t, u -> t.minusYears(4) }],
            d_second   : [TimeFn.diff('second', T, U), { LocalDateTime t, u -> ChronoUnit.SECONDS.between(t.truncatedTo(ChronoUnit.SECONDS), u.truncatedTo(ChronoUnit.SECONDS)) }],
            d_hour     : [TimeFn.diff('hour', T, U), { LocalDateTime t, u -> ChronoUnit.HOURS.between(t.truncatedTo(ChronoUnit.HOURS), u.truncatedTo(ChronoUnit.HOURS)) }],
            d_day      : [TimeFn.diff('day', T, U), { LocalDateTime t, u -> (int) ChronoUnit.DAYS.between(t.toLocalDate(), u.toLocalDate()) }],
            d_month    : [TimeFn.diff('month', T, U), { LocalDateTime t, u -> (int) ChronoUnit.MONTHS.between(t.toLocalDate().withDayOfMonth(1), u.toLocalDate().withDayOfMonth(1)) }],
    ] as Map<String, List>)

    static final LocalDateTime FIRST = LocalDateTime.of(5, 1, 1, 0, 0), LAST = LocalDateTime.of(9998, 1, 1, 0, 0)

    static List<Map<String, Object>> instants(int n) {
        def rnd = new Random(11)
        long lo = TimeFn.micros(FIRST), hi = TimeFn.micros(LAST), recent = TimeFn.micros(LocalDateTime.of(2026, 1, 1, 0, 0))
        def any = { -> lo + (long) (rnd.nextDouble() * (hi - lo)) }
        def edges = [0L, 1L, -1L]
        // either side of the boundary of every unit, near and far
        [TimeFn.SECOND, TimeFn.MINUTE, TimeFn.HOUR, TimeFn.DAY].each { long unit ->
            400.times {
                long at = Math.floorDiv(it % 2 ? any() : recent + rnd.nextInt(1_000_000_000) * 100_000L, unit) * unit
                edges.addAll([at - 1, at, at + 1])
            }
        }
        (0..<n).collect { int i ->
            long t = i < edges.size() ? edges[i] : i % 3 == 0 ? any() : recent + (long) ((rnd.nextDouble() - 0.5d) * 1e15d)
            [t: i % 101 == 100 ? null : t, u: i % 97 == 96 ? null : (i % 2 ? any() : recent + rnd.nextInt())] as Map<String, Object>
        }
    }

    /** where the kernels ran */
    static final Set<String> ran = [] as Set

    /** three functions at a time (a GPU kernel takes only so many buffers) */
    static long check(Backend backend, List<Map<String, Object>> rows, Map<String, List> functions) {
        long n = 0
        def alloc = new RootAllocator()
        Map<String, Expr> outputs = [t: T, u: U] + functions.collectEntries { k, v -> [k, v[0]] }
        def op = new ComputeOperator(new ValuesScan([DeviceColumn.timestamp('t'), DeviceColumn.timestamp('u')], rows.iterator(), alloc, 1 << 14), null, outputs, backend, alloc)
        try {
            for (def b = op.next(); b != null; b = op.next()) {
                functions.each { String name, List f ->
                    FieldVector v = b.vector(name), t = b.vector('t'), u = b.vector('u')
                    boolean two = ((Expr) f[0]).columns.size() > 1
                    for (int r = 0; r < b.rowCount; r++) {
                        def want = t.isNull(r) || (two && u.isNull(r)) ? null : f[1].call(t.getObject(r), u.getObject(r))
                        def got = v.getObject(r)
                        assert got == want, "$name of ${t.getObject(r)}${two ? " to ${u.getObject(r)}" : ''} on ${backend.name}"
                        if (want != null) assert got.class == want.class, name
                    }
                }
                n += b.rowCount
                ran << op.stats.detail
            }
        } finally {
            op.close()
            alloc.close()
        }
        n
    }

    @Test
    void everyFunctionAsJavaTimeHasIt() {
        assert check(new CpuBackend(), instants(60_000), FUNCTIONS) == 60_000
    }

    @Test
    void theHostAgreesAndConstantsFold() {
        instants(3_000).findAll { it.t != null && it.u != null }.each { r ->
            def t = TimeFn.dateTime((long) r.t), u = TimeFn.dateTime((long) r.u)
            assert TimeFn.micros(t) == r.t
            FUNCTIONS.each { name, f ->
                def want = f[1].call(t, u)
                def number = want instanceof LocalDateTime ? TimeFn.micros(want) : want
                assert RowEvaluator.eval((Expr) f[0], [t: r.t, u: r.u]) == number, name
                assert RowEvaluator.eval((Expr) f[0], [t: t, u: u]) == number, name           // date-times, as host rows hold them
                def folded = Simplifier.simplify(Rewrites.substitute((Expr) f[0], [t: new Lit((long) r.t, 'long'), u: new Lit((long) r.u, 'long')] as Map<String, Expr>))
                assert folded instanceof Lit && folded.value == number, name
            }
        }
    }

    // ---- files

    static final LocalDateTime START = LocalDateTime.of(2026, 1, 30, 21, 17, 3)
    static final int N = 20_000

    /** every 10th NULL, else start + i * 97.003 s, which each unit can hold */
    static LocalDateTime at(int i) { i % 10 == 3 ? null : START.plus(i * 97_003L, ChronoUnit.MILLIS) }

    static Path file(String unit, boolean dictionary = false) {
        def path = dir.resolve("$unit${dictionary ? '-dict' : ''}.parquet")
        long scale = [MILLIS: 1_000L, MICROS: 1L, NANOS: -1_000L][unit]
        def rows = (0..<N).collect { int i ->
            def t = at(dictionary ? i % 50 : i)
            long us = t == null ? 0 : TimeFn.micros(t)
            [id: i, ts: t == null ? null : (Object) (scale > 0 ? us.intdiv(scale) as long : us * 1_000L), k: i % 4] as Map<String, Object>
        }
        JoinTest.write(path, "message m { required int32 id; optional int64 ts (TIMESTAMP($unit,false)); required int32 k; }", rows)
        path
    }

    static Map<String, Path> paths = [:]

    @BeforeAll
    static void files() {
        ['MILLIS', 'MICROS', 'NANOS'].each { paths[it] = file(it); paths["$it-dict".toString()] = file(it, true) }
    }

    @AfterEach
    void off() { TableCache.disable() }

    static run(Query q) { q.batchSize(4096).execute(new CpuBackend()).rows }

    @Test
    void theThreeUnitsReadTheSame() {
        paths.each { String name, Path p ->
            def expected = (0..<N).collect { at(name.endsWith('dict') ? it % 50 : it) }
            [true, false].each { boolean fast ->
                def alloc = new RootAllocator()
                def scan = new xolve.ops.ParquetScan([p], ['id', 'ts'], alloc, 4096)
                scan.fastDecoder = fast
                def got = []
                for (def b = scan.next(); b != null; b = scan.next()) (0..<b.rowCount).each { got << b.vector('ts').getObject(it) }
                assert scan.decodedBy.ts == (fast ? 'pages' : 'ColumnReader')
                scan.close(); alloc.close()
                assert got == expected, "$name, fast: $fast"
            }
            TableCache.enable('50MB')
            2.times { assert run(Query.parquet(p))*.ts == expected, name }
            TableCache.disable()
        }
    }

    @Test
    void aNanosecondThatIsntAWholeMicrosecondStopsTheQuery() {
        def p = dir.resolve('fine.parquet')
        JoinTest.write(p, 'message m { required int32 id; required int64 ts (TIMESTAMP(NANOS,false)); }', (0..<100).collect { [id: it, ts: 1_700_000_000_000_000_000L + (it == 77 ? 1 : 0)] as Map<String, Object> })
        def e = assertThrows(Exception) { run(Query.parquet(p)) }
        def causes = []; for (Throwable t = e; t != null; t = t.cause) causes << t.message
        assert causes.any { it?.contains('finer than the microseconds') }, causes.toString()
    }

    @Test
    void theDsl() {
        def p = paths.MICROS
        def all = (0..<N).collect { [id: it, ts: at(it), k: it % 4] }, some = all.findAll { it.ts != null }
        def ids = { String filter -> run(Query.parquet(p).filter(filter).project(id: 'id'))*.id }
        assert ids("ts >= timestamp('2026-02-05 00:00:00') && ts < timestamp('2026-02-06T12:30')") ==
                some.findAll { it.ts >= LocalDateTime.of(2026, 2, 5, 0, 0) && it.ts < LocalDateTime.of(2026, 2, 6, 12, 30) }*.id
        assert ids('hour(ts) == 9 && minute(ts) < 30') == some.findAll { it.ts.hour == 9 && it.ts.minute < 30 }*.id
        assert ids('month(ts) == 1 || ts == null') == all.findAll { it.ts == null || it.ts.monthValue == 1 }*.id
        assert ids("trunc(ts, 'day') == timestamp('2026-02-03 00:00:00')") == some.findAll { it.ts.toLocalDate() == LocalDate.of(2026, 2, 3) }*.id
        ['hour', 'day', 'week', 'month'].each { String unit ->
            def got = run(Query.parquet(p).project(b: "trunc(ts, '$unit')", k: 'k').aggregate(['b'], count(), sum('k'))).collectEntries { [it.b, [it.count, it.sum_k]] }
            def floor = FUNCTIONS["t_$unit".toString()][1]
            assert got == all.groupBy { it.ts == null ? null : floor(it.ts, null) }.collectEntries { b, rs -> [b, [rs.size() as long, rs.sum { it.k } as double]] }, unit
        }
        // sums of hours are exact, however many rows a batch has
        assert run(Query.parquet(p).project(h: 'minute(ts)', k: 'k').aggregate(['k'], sum('h'))).collectEntries { [it.k, it.sum_h] } ==
                all.groupBy { it.k }.collectEntries { k, rs -> [k, rs.sum { it.ts?.minute ?: 0 } as double] }
        ['ts + 5 > 3', 'ts > 5', "ts > date('2026-02-01')", 'sqrt(ts) > 1'].each { String bad ->
            assert assertThrows(IllegalArgumentException, { ids(bad) }, bad).message.contains('TIMESTAMP')
        }
        assert assertThrows(IllegalArgumentException) { run(Query.parquet(p).aggregate([], sum('ts'))) }.message.contains('no sum')
    }

    /** a kernel adds up a batch in float: fused where that is exact, and not where a batch's minutes could pass 2^24 */
    @Test
    void sumsOfPartsFuseOnlyWhereTheyAreExact() {
        def big = dir.resolve('big.parquet')
        int n = 900_000
        JoinTest.write(big, 'message b { required int32 k; required int64 ts (TIMESTAMP(MICROS,false)); }', (0..<n).collect { int i -> [k: i % 2, ts: (long) i * 59_000_001L] as Map<String, Object> })
        def total = { int k -> long s = 0; for (int i = k; i < n; i += 2) s += ((i * 59_000_001L).intdiv(60_000_000L) as long) % 60; s as double }
        [(1 << 16): true, (1 << 20): false].each { int batch, boolean fuses ->
            [TimeFn.part('minute', col('ts')), 'minute(ts)'].each { e ->
                def r = Query.parquet(big).project(k: 'k', m: e).aggregate(['k'], sum('m')).batchSize(batch).execute(new CpuBackend())
                assert r.rows.collectEntries { [it.k, it.sum_m] } == [0: total(0), 1: total(1)], "batches of $batch"
                assert r.profile.any { it.contains('FusedAggregate') } == fuses
            }
        }
    }

    @Test
    void aDateHasNoTimeOfDay() {
        def p = dir.resolve('days.parquet')
        JoinTest.write(p, 'message m { required int32 id; required int32 day (DATE); }', (0..<100).collect { [id: it, day: 20_000 + it] as Map<String, Object> })
        assert assertThrows(IllegalArgumentException) { run(Query.parquet(p).filter('hour(day) == 1')) }.message.contains('no time of day')
        assert run(Query.parquet(p).project(d: "trunc(day, 'day')")).size() == 100
    }

    @Test
    void minMaxGroupsAndTopKBeyondWhatADoubleHolds() {
        // neighbouring microseconds near year 9999, where a double steps by 32
        long far = TimeFn.micros(LocalDateTime.of(9999, 12, 31, 0, 0))
        def p = dir.resolve('far.parquet')
        def order = (0..<3_000).toList(); Collections.shuffle(order, new Random(2))
        JoinTest.write(p, 'message m { required int32 id; optional int64 ts (TIMESTAMP(MICROS,false)); }', order.collect { [id: it, ts: far + it] as Map<String, Object> })
        def r = run(Query.parquet(p).aggregate([], min('ts'), max('ts'), count('ts')))[0]
        assert r.min_ts == TimeFn.dateTime(far) && r.max_ts == TimeFn.dateTime(far + 2_999) && r.count_ts == 3_000
        assert run(Query.parquet(p).topK(7, 'ts'))*.id == (2_999..2_993).toList()
        assert run(Query.parquet(p).topK(7, 'ts', false))*.id == (0..6).toList()
        assert run(Query.parquet(p).aggregate(['ts'], count())).size() == 3_000
        assert run(Query.parquet(p).filter("ts > timestamp('${TimeFn.dateTime(far + 2_990)}')"))*.id.sort() == (2_991..2_999).toList()
        assert run(Query.parquet(p).filter("id < 0").aggregate([], min('ts')))[0].min_ts == null
        // the statistics are as exact
        [2_999, 3_000].each { int at ->
            def result = Query.parquet(p).filter("ts >= timestamp('${TimeFn.dateTime(far + at)}')").execute(new CpuBackend())
            assert result.rows.size() == (at == 2_999 ? 1 : 0)
            assert (result.profile.join('\n') =~ /all 1 row group\(s\) pruned/).find() == (at == 3_000)
        }
    }

    @Test
    void rowGroupsArePrunedInEachUnit() {
        ['MILLIS', 'MICROS', 'NANOS'].each { String unit ->
            def result = Query.parquet(paths[unit]).filter("ts < timestamp('2026-01-31 00:00:00')").execute(new CpuBackend())
            assert result.rows*.id == (0..<N).findAll { at(it) != null && at(it) < LocalDateTime.of(2026, 1, 31, 0, 0) }
            assert result.profile.join('\n') =~ /\d+ of \d+ row group\(s\) pruned/, result.profile.join('\n')
        }
    }

    /** the dimension's own timestamps and dates come across a join, through kernels and through a one-to-many expansion */
    @Test
    void fromAJoinsBuildSide() {
        def dim = dir.resolve('dim.parquet')
        def built = (0..2).collectMany { int k -> (0..1).collect { int j -> [k: k, opened: k == 1 && j == 1 ? null : START.plusDays(k).plusHours(j), day: LocalDate.of(2026, 1, 1 + k), j: j] } }
        JoinTest.write(dim, 'message d { required int32 k; optional int64 opened (TIMESTAMP(MICROS,false)); required int32 day (DATE); required int32 j; }',
                built.collect { [k: it.k, opened: it.opened == null ? null : (Object) TimeFn.micros(it.opened), day: (int) it.day.toEpochDay(), j: it.j] as Map<String, Object> })
        def rows = (0..<N).collect { [id: it, ts: at(it), k: it % 4] }
        [true, false].each { boolean one ->
            def side = one ? built.findAll { it.j == 0 } : built
            def expected = rows.collectMany { r -> side.findAll { it.k == r.k && r.ts != null && it.opened != null && r.ts > it.opened }.collect { [r.id, it.opened] } }
            def build = one ? Query.parquet(dim).filter('j == 0') : Query.parquet(dim)
            def got = run(Query.parquet(paths.MICROS).join(build, on: 'k', columns: ['opened', 'day']).filter('ts > opened').project(id: 'id', opened: 'opened', day: 'day'))
            assert got.collect { [it.id, it.opened] }.sort { a, b -> a[0] <=> b[0] ?: a[1] <=> b[1] } == expected, "one: $one"
        }
    }

    @Test
    void writtenAndReadBack() {
        def out = dir.resolve('out.parquet')
        Query.parquet(paths.MILLIS).project(id: 'id', ts: 'ts', hour: "trunc(ts, 'hour')").write(out, new CpuBackend())
        assert run(Query.parquet(out)) == (0..<N).collect { [id: it, ts: at(it), hour: at(it)?.truncatedTo(ChronoUnit.HOURS)] }
    }

    static void main(String[] args) {
        Backend backend = TornadoBackend.available() ? new TornadoBackend() : new CpuBackend()
        def rows = instants(300_000)
        long n = 0
        FUNCTIONS.keySet().toList().collate(3).each { names -> n = check(backend, rows, FUNCTIONS.subMap(names)) }
        println String.format('%s: %d timestamp functions over %,d instants, all as java.time has them (kernels %s)', backend.name, FUNCTIONS.size(), n, ran.join(', '))
    }
}
