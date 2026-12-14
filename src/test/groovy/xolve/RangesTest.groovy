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

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend
import xolve.expr.Cmp
import xolve.expr.Col
import xolve.expr.DateFn
import xolve.expr.Expr
import xolve.expr.ExprParser
import xolve.expr.PredLit
import xolve.expr.Lit
import xolve.expr.Ranges
import xolve.expr.Rewrites
import xolve.expr.Simplifier
import xolve.expr.TimeFn
import xolve.memory.DeviceColumn

import java.nio.file.Path
import java.time.LocalDate
import java.time.LocalDateTime

/** Filters on functions of dates as ranges of the dates: the same truth for every value, and row groups skipped by them. */
class RangesTest {
    @TempDir
    static Path dir

    static final Map SCHEMA = [d: DeviceColumn.date32('d'), ts: DeviceColumn.timestamp('ts')]

    static Expr parse(String filter) { TimeFn.resolve(ExprParser.parse(filter), SCHEMA) }

    static Boolean truth(Expr e, Map<String, Expr> values) { ((PredLit) Simplifier.simplify(Rewrites.substitute(e, values))).value }

    /** functions that never go down, and a value each takes or passes over somewhere near 2026 */
    static final Col D = new Col('d'), TS = new Col('ts')
    static Expr of(String e) { ((Cmp) parse("$e == 0")).left }
    static Lit day(String d) { new Lit((int) LocalDate.parse(d).toEpochDay(), 'int') }
    static Lit time(String t) { TimeFn.literal(LocalDateTime.parse(t)) }
    static Lit number(int n) { new Lit(n, 'int') }

    static final List<List<Expr>> RISING = [
        [of('year(d)'), number(2026)], [of('isoyear(d)'), number(2026)], [DateFn.trunc('month', D), day('2026-03-01')], [DateFn.trunc('month', D), day('2026-03-15')],
        [DateFn.trunc('week', D), day('2026-01-26')], [DateFn.trunc('quarter', D), day('2026-04-01')], [DateFn.trunc('year', D), day('2026-01-01')],
        [DateFn.add('month', 1, D), day('2026-02-28')], [DateFn.add('day', -10, D), day('2026-01-31')], [DateFn.diff('month', day('2025-11-30'), D), number(3)],
        [DateFn.diff('week', day('2025-11-30'), D), number(6)], [DateFn.diff('quarter', day('2025-11-30'), D), number(1)],
        [TimeFn.part('year', TS), number(2026)], [TimeFn.trunc('hour', TS), time('2026-01-31T10:00')], [TimeFn.trunc('hour', TS), time('2026-01-31T10:00:01')],
        [TimeFn.trunc('day', TS), time('2026-01-31T00:00')], [TimeFn.trunc('month', TS), time('2026-02-01T00:00')], [TimeFn.date(TS), day('2026-01-31')],
        [TimeFn.add('minute', 90, TS), time('2026-01-31T10:30')], [TimeFn.diff('hour', time('2026-01-01T00:00'), TS), new Lit(700L, 'long')],
        [TimeFn.ofDate(D), time('2026-01-31T00:00')], [TimeFn.ofDate(D), time('2026-01-31T12:00')],
    ]
    static final List<String> OPS = ['==', '!=', '<', '<=', '>', '>=']

    @Test
    void theSameTruthOnEveryDay() {
        def days = (LocalDate.of(2024, 12, 1).toEpochDay()..LocalDate.of(2027, 2, 1).toEpochDay()) + [LocalDate.of(1, 1, 1), LocalDate.of(1600, 2, 29), LocalDate.of(9999, 12, 31)]*.toEpochDay()
        def random = new Random(4)
        long start = TimeFn.micros(LocalDateTime.of(2025, 12, 1, 0, 0))
        def times = (0..<2_000).collect { start + (long) (random.nextDouble() * 120 * TimeFn.DAY) }
        times += ['2026-01-31T10:00', '2026-01-31T11:00', '2026-02-01T00:00', '2026-03-01T00:00', '2026-01-31T09:00'].collectMany { def t = TimeFn.micros(LocalDateTime.parse(it)); [t - 1, t, t + 1] }
        RISING.each { Expr f, Expr v ->
            def values = f.columns.first() == 'ts' ? times.collect { [ts: new Lit((long) it, 'long')] } : days.collect { [d: new Lit((int) it, 'int')] }
            def answers = OPS.collect { String op ->
                def filter = new Cmp(op, f, v), range = Ranges.pruning(filter)
                def flipped = Ranges.pruning(new Cmp(['<': '>', '<=': '>=', '>': '<', '>=': '<='][op] ?: op, v, f))
                assert bare(range), "$filter became $range"
                def all = values.collect { Map<String, Expr> at ->
                    def expected = truth(filter, at)
                    assert truth(range, at) == expected && truth(flipped, at) == expected, "$filter, as $range, at $at"
                    expected
                }
                def nothing = [d: new Lit(null, 'int'), ts: new Lit(null, 'long')]
                assert truth(range, nothing) == null && truth(filter, nothing) == null
                all
            }
            assert answers[2].toSet().size() == 2, "$f < $v is the same for every value"
        }
    }

    /** only comparisons of the column with constants */
    static boolean bare(Expr e) {
        boolean all = true
        Rewrites.transform(e) { Expr n ->
            if (n instanceof Cmp && !(n.left instanceof Col && n.right instanceof Lit)) all = false
            null
        }
        all
    }

    @Test
    void whatGoesDownIsLeftAlone() {
        ['month(d) == 2', 'week(d) > 50', 'hour(ts) < 12', 'year(d) == 2026.5', 'year(d) > 40000', 'year(d) > -20000'].collect { parse(it) }.plus([
         new Cmp('>', TimeFn.add('month', 1, TS), time('2026-01-31T10:30')),               // 30 January 23:00 comes to more than 31 January 01:00
         new Cmp('>', DateFn.diff('month', D, day('2026-01-01')), number(2)), new Cmp('==', DateFn.diff('day', D, D), number(0))]).each { Expr e ->
            assert Ranges.of(e) == e
        }
        assert Ranges.of(parse("year(d) == 2026 && month(d) == 2")).toString().contains('month')        // the one, and not the other
    }

    @Test
    void rowGroupsAreSkipped() {
        def file = dir.resolve('days.parquet')
        int n = 400_000
        def day = LocalDate.of(2020, 1, 1)
        def rows = (0..<n).collect { int i -> [id: i, d: i % 17 == 3 ? null : (int) day.plusDays(i.intdiv(160)).toEpochDay()] as Map<String, Object> }
        JoinTest.write(file, 'message m { required int32 id; optional int32 d (DATE); }', rows)
        def out = dir.resolve('small.parquet')
        Query.parquet(file).write(out, rowGroupBytes: 256 * 1024, new CpuBackend())
        Map<String, Closure> filters = ['year(d) == 2022': { it.year == 2022 }, "trunc(d, 'month') == date('2023-05-01')": { it.year == 2023 && it.monthValue == 5 },
                'year(d) != 2022': { it.year != 2022 }, '!(year(d) >= 2021)': { it.year < 2021 }, 'year(d) == 2020 || year(d) == 2022': { it.year in [2020, 2022] },
                'year(d) == 2022 && month(d) == 2': { it.year == 2022 && it.monthValue == 2 }, 'year(d) == 1999': { false }, 'month(d) == 2': { it.monthValue == 2 }]
        filters.each { String filter, Closure keep ->
            def result = Query.parquet(out).filter(filter).project(id: 'id').execute(new CpuBackend())
            assert result.rows*.id == rows.findAll { it.d != null && keep(LocalDate.ofEpochDay(it.d)) }*.id, filter
            def scan = result.profile.find { it.contains('ParquetScan') }
            assert scan.contains('pruned') == !(filter in ['month(d) == 2', 'year(d) != 2022']), "$filter: $scan"     // no row group is all 2022
            println "$filter: ${result.rows.size()} rows; $scan"
        }
    }
}
