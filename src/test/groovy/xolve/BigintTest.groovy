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
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.expr.Call
import xolve.expr.Cast
import xolve.expr.Cmp
import xolve.expr.Col
import xolve.expr.Expr
import xolve.expr.HostMath
import xolve.expr.LongArith
import xolve.expr.Rounding
import xolve.expr.WholeNumbers
import xolve.io.TableCache

import java.math.RoundingMode
import java.nio.file.Files
import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows
import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/** BIGINT columns in kernels: every value whichever way it is stored, compared and computed with in 64 bits, and never wrapped round. */
class BigintTest {
    @TempDir
    static Path dir
    static final int N = 30_000
    static final long BASE = (1L << 53) + 1

    static List<Map<String, Object>> data() {
        def random = new Random(31)
        // a: far past a double's whole numbers, in order; d: few values (a dictionary); n: with NULLs; m: to the ends of 64 bits
        (0..<N).collect { int i -> [id: i, a: BASE + i * 3L, d: 10_000_000_000L * (i % 9), n: i % 7 == 2 ? null : random.nextLong() >> 12, m: i == 5 ? Long.MIN_VALUE : i == 6 ? Long.MAX_VALUE : random.nextLong()] }
    }

    static Path file(Path dir, List rows) {
        def p = Files.createTempDirectory(dir, 'b').resolve('big.parquet')
        JoinTest.write(p, 'message m { required int32 id; required int64 a; required int64 d; optional int64 n; required int64 m; }', rows as List<Map<String, Object>>)
        p
    }

    static void check(Path path, List<Map<String, Object>> rows, Backend b) {
        Map<String, Closure> filters = [("a == ${BASE + 300}".toString()): { it.a == BASE + 300 }, ("a > ${BASE + 60_000} && a <= ${BASE + 70_001}".toString()): { it.a > BASE + 60_000 && it.a <= BASE + 70_001 }, 'd == 20000000000L': { it.d == 20_000_000_000L },
                'n < 0': { it.n != null && it.n < 0 }, 'n == null': { it.n == null }, ("m == ${Long.MIN_VALUE + 1} || m >= ${Long.MAX_VALUE}L || id == 5".toString()): { it.m == Long.MAX_VALUE || it.id == 5 }, 'm > n': { it.n != null && it.m > it.n }]
        filters.each { String f, Closure keep ->
            def out = Query.parquet(path).batchSize(4096).filter(f).execute(b).rows
            boolean same = out == rows.findAll(keep)
            assert same, "$f: ${out.size()} rows, not ${rows.count(keep)}"
        }
        // computed, as SQL makes the expressions
        Expr a = new Col('a'), n = new Col('n'), id = new Cast(new Col('id'), 'long')
        def q = Query.parquet(path).project(id: 'id', x: new LongArith('-', new LongArith('*', a, WholeNumbers.whole(3)), id), y: WholeNumbers.mod(n, id), z: WholeNumbers.quotient(a, id), w: WholeNumbers.abs(n), s: WholeNumbers.sign(n))
        q.execute(b).rows.eachWithIndex { Map r, int i ->
            def v = rows[i]
            assert r.x == v.a * 3 - v.id && r.y == (v.n == null || v.id == 0 ? null : v.n % v.id) && r.z == (v.id == 0 ? null : v.a.intdiv(v.id)) && r.w == (v.n == null ? null : Math.abs(v.n)) && r.s == (v.n == null ? null : (long) Long.signum(v.n)), "$r of $v"
        }
    }

    @Test
    void everyValue() {
        def rows = data(), path = file(dir, rows)
        check(path, rows, new CpuBackend())
        TableCache.enable('50MB')
        try { 2.times { check(path, rows, new CpuBackend()) } } finally { TableCache.disable() }
    }

    @Test
    void statisticsPruneAndProve() {
        def rows = data(), path = file(dir, rows)
        def r = Query.parquet(path).filter("a < ${BASE}".toString()).execute(new CpuBackend())
        assert r.rows == [] && r.profile.any { it.contains('pruned') }
        // a * 900 fits by the file's largest value, a * 2000 doesn't; m * 2 may not, and neither may n * d whatever is in them
        def times = { String c, long by -> Query.parquet(path).project(v: new LongArith('*', new Col(c), WholeNumbers.whole(by))).execute(new CpuBackend()).rows }
        assert times('a', 900)*.v == rows.collect { it.a * 900 }
        [['a', 2000L], ['m', 2L]].each { c, by -> assert assertThrows(WholeNumbers.TooLarge) { times(c, by) }.message.contains('could overflow 64 bits') }
        // a projection's column of the same name isn't the file's
        def again = Query.parquet(path).project(id: 'id', a: new LongArith('*', new Col('a'), WholeNumbers.whole(900))).topK(5, 'id').project(b: new LongArith('*', new Col('a'), WholeNumbers.whole(900)))
        assertThrows(WholeNumbers.TooLarge) { again.execute(new CpuBackend()) }
        // the DSL's arithmetic is in float
        assert assertThrows(UnsupportedOperationException) { Query.parquet(path).filter('a * 2 > 5').execute(new CpuBackend()) }.message.contains("'a' is a BIGINT")
        ['a > 2.5', 'a == f', 'a > f * 2', 'f < a'].each { String f ->
            assert assertThrows(UnsupportedOperationException, { Query.parquet(path).project(a: 'a', f: 'id / 2').filter(f).execute(new CpuBackend()) }, f).message.contains('BIGINT'), f
        }
        assert Query.parquet(path).filter("n > ${rows[0].n - 1} && n < ${rows[0].n + 1} && a > -${BASE}".toString()).execute(new CpuBackend()).rows*.id == [0]
        // grouped by one, and summed, it is as before
        def g = Query.parquet(path).filter('d > 0').aggregate(['d'], count(), sum('id')).execute(new CpuBackend()).rows.collectEntries { [it.d, [it.count, it.sum_id as long]] }
        assert g == rows.findAll { it.d > 0 }.groupBy { it.d }.collectEntries { k, v -> [k, [v.size() as long, v*.id.sum() as long]] }
    }

    @Test
    void roundedToTensExactly() {
        def random = new Random(37)
        100_000.times {
            long x = random.nextLong() >> random.nextInt(60)
            int d = -random.nextInt(19)
            BigDecimal up = new BigDecimal(x).setScale(d, RoundingMode.HALF_UP), down = new BigDecimal(x).setScale(d, RoundingMode.DOWN)
            boolean fits = up.abs().doubleValue() <= 9.2e18d
            if (fits) assert Rounding.round(x, (long) d) == up.longValueExact(), "ROUND($x, $d)"
            assert HostMath.trunc(x, (long) d) == down.longValueExact(), "TRUNC($x, $d)"
        }
        assert HostMath.trunc(5L, -30L) == 0L && Rounding.round(5L, -30L) == 0L
    }

    /** with a device: ./gradlew testBigintGpu */
    static void main(String[] args) {
        def b = TornadoBackend.available() ? new TornadoBackend() : new CpuBackend()
        Path to = Files.createTempDirectory('xolve-bigint')
        def rows = data()
        def path = file(to, rows)
        check(path, rows, b)
        println "${b.name}: BIGINTs compared and computed with over ${rows.size()} rows, exactly"
    }
}
