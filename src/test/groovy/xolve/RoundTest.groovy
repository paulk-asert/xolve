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
import xolve.expr.Rounding

import java.math.RoundingMode
import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/** ROUND against decimal arithmetic on the exact value of each float and double. */
class RoundTest {
    @TempDir
    static Path dir

    static double exact(double x, int d) { new BigDecimal(x).setScale(d, RoundingMode.HALF_UP).doubleValue() + 0d }

    @Test
    void theNearestToTheExactAnswer() {
        assert [[2.5d, 0, 3d], [-2.5d, 0, -3d], [0.125d, 2, 0.13d], [2.675d, 2, 2.67d], [1.005d, 2, 1d], [0.5d, 0, 1d], [0.49999999999999994d, 0, 0d], [-0.2d, 0, 0d],
                [1234.5d, -2, 1200d], [1250d, -2, 1300d], [-1250d, -2, -1300d], [49d, -2, 0d], [1e300d, 5, 1e300d], [1e22d, -21, 1e22d], [4503599627370497.5d, 0, 4503599627370498d], [8.5e15d, 1, 8.5e15d]]
                .every { double x, int d, double r -> assert Rounding.round(x, d) == r && Double.doubleToRawLongBits(Rounding.round(x, d)) != Double.doubleToRawLongBits(-0.0d), "$x, $d"; true }
        assert Double.isNaN(Rounding.round(Double.NaN, 2)) && Rounding.round(Double.NEGATIVE_INFINITY, 2) == Double.NEGATIVE_INFINITY
        def random = new Random(17)
        int ties = 0
        300_000.times {
            int d = random.nextInt(14) - 4
            // of every size, half of them decimals near or on a tie
            double x = random.nextBoolean() ? random.nextGaussian() * Math.pow(10, random.nextInt(24) - 8)
                    : Math.nextAfter(new BigDecimal(BigInteger.valueOf(random.nextInt(2_000_000) * 10L + 5), d + 1).doubleValue(), random.nextInt(3) - 1 as double)
            assert Rounding.round(x, d) == exact(x, d), "ROUND($x, $d)"
            if (new BigDecimal(x).movePointRight(d).remainder(BigDecimal.ONE).abs() == 0.5) ties++
            float f = (float) x
            if (!Float.isInfinite(f)) assert Rounding.round(f, (float) d) == (float) exact((double) f, d), "ROUND($f, $d) of a FLOAT"
        }
        assert ties > 1_000
    }

    @Test
    void inQueries() { check(dir, [new CpuBackend(), Query.backend('auto')]) }

    static void check(Path dir, List backends) {
        def path = dir.resolve('r.parquet'), random = new Random(3)
        def rows = (0..<20_000).collect { [k: it % 5, f: it % 11 == 4 ? null : (float) (random.nextInt(2_000_000) / 1000f - 1000), x: random.nextInt(400_000) / 1600d - 100] }
        JoinTest.write(path, 'message m { required int32 k; optional float f; required double x; }', rows as List<Map<String, Object>>)
        def single = { Float f, int d -> f == null ? null : (float) exact((double) f, d) }
        // sin makes the kernel dear enough for a GPU, where there is one: ROUND keeps it on the CPU, with the same answers
        backends.each { b ->
            def out = Query.parquet(path).filter('round(x, 1) >= 10').project(a: 'round(f, 2)', b: 'round(x, 1)', c: 'round(f * 2, 0)', t: 'round(f, -2)', s: 'sin(f) + sin(f * 2) + sin(f * 3)').execute(b).rows
            def want = rows.findAll { exact(it.x, 1) >= 10 }
            assert out.size() == want.size() && out.size() > 5_000
            out.eachWithIndex { Map r, int i ->
                def w = want[i]
                assert r.a == single(w.f, 2) && r.b == exact(w.x, 1) && r.c == single(w.f == null ? null : (float) (w.f * 2), 0) && r.t == single(w.f, -2), "$r, $w"
            }
            def fused = Query.parquet(path).project(k: 'k', v: 'round(f, 0)', s: 'sin(f) + sin(f * 2) + sin(f * 3)').aggregate(['k'], sum('v'), count('v', 'n'), sum('s')).execute(b)
            assert fused.profile[0].contains('FusedAggregate')
            fused.rows.each { Map r ->
                def v = rows.findAll { it.k == r.k && it.f != null }.collect { single(it.f, 0) as double }
                assert r.n == v.size() && r.sum_v == v.sum()             // whole numbers: exact in float
            }
        }
    }

    /** with a device: ./gradlew testRoundGpu */
    static void main(String[] args) {
        def backend = xolve.exec.TornadoBackend.available() ? new xolve.exec.TornadoBackend() : new CpuBackend()
        check(java.nio.file.Files.createTempDirectory('xolve-round'), [backend])
        println "$backend.name: ROUND in filters, projections and GROUP BYs, exactly as decimal arithmetic has it"
    }

    @Test
    void stringsJoined() {
        def path = dir.resolve('s.parquet'), random = new Random(5)
        def names = ['Ada', 'Łukasz', '', 'O\'Neil', '日本', null]
        def rows = (0..<9_000).collect { int i -> [id: i, a: names[random.nextInt(6)], b: names[random.nextInt(6)], c: i % 7 == 0 ? null : "long value number $i ".toString() * 12] }
        JoinTest.write(path, 'message m { required int32 id; optional binary a (UTF8); optional binary b (UTF8); optional binary c (UTF8); }', rows as List<Map<String, Object>>)
        def q = { -> Query.parquet(path).batchSize(1024).concat('ab', ' ', 'a', 'b').concat('aa', '', 'a', 'a').concat('all', '/', 'ab', 'c').concat('only', '-', 'b') }
        def join = { String by, String... s -> s.any { it == null } ? null : s.join(by) }
        q().execute(new CpuBackend()).rows.eachWithIndex { Map r, int i ->
            def w = rows[i]
            assert r.ab == join(' ', w.a, w.b) && r.aa == join('', w.a, w.a) && r.all == join('/', join(' ', w.a, w.b), w.c) && r.only == w.b
        }
        def some = q().filter("ab == 'Ada 日本' && id > 100").aggregate(['aa'], count()).execute(new CpuBackend())
        assert some.rows == [[aa: 'AdaAda', count: rows.count { it.id > 100 && it.a == 'Ada' && it.b == '日本' } as long]]
        assert some.profile.any { it.contains("Concat[ab = a || ' ' || b]") }
    }
}
