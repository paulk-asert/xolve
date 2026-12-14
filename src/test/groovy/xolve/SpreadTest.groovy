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

import java.math.MathContext
import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows
import static xolve.ops.HashAggregate.*

/** Variances and standard deviations, against exact decimal arithmetic. */
class SpreadTest {
    @TempDir
    static Path dir

    static List<Double> exact(List values) {
        def x = values.findAll { it != null }.collect { new BigDecimal((double) it) }
        if (!x) return [null, null, null, null]
        def n = x.size() as BigDecimal, mean = x.sum().divide(n, new MathContext(60)), sq = x.sum { (it - mean) ** 2 } as BigDecimal
        Double pop = sq.divide(n, MathContext.DECIMAL64).doubleValue(), sample = n == 1 ? null : sq.divide(n - 1, MathContext.DECIMAL64).doubleValue()
        [sample, pop, sample == null ? null : Math.sqrt(sample), Math.sqrt(pop)]
    }

    static void close(Map row, String c, List<Double> want) {
        ["variance_$c", "variance_pop_$c", "stddev_$c", "stddev_pop_$c"].eachWithIndex { String k, int i ->
            assert (row[k] == null) == (want[i] == null) && (want[i] == null || Math.abs(row[k] - want[i]) <= 1e-12 * want[i]), "$k: ${row[k]}, not ${want[i]}"
        }
    }

    static List all(String c) { [variance(c), variancePop(c), stddev(c), stddevPop(c)] }

    @Test
    void asExactArithmeticHasThem() {
        def path = dir.resolve('v.parquet'), random = new Random(11)
        // 3,000 groups (more than the state starts with), from one value up; f small, d far from 0 and close together, i an INT
        def rows = (0..<40_000).collect { int n -> int k = (int) (3_000 * Math.pow(random.nextDouble(), 2))
            [k: k, f: random.nextInt(9) == 0 ? null : (float) (random.nextGaussian() * 50), d: random.nextInt(9) == 0 ? null : 1e9d + random.nextDouble(), i: random.nextInt(1000) - 500] }
        JoinTest.write(path, 'message m { required int32 k; optional float f; optional double d; required int32 i; }', rows as List<Map<String, Object>>)
        ['k', null].each { String key ->
            def groups = rows.groupBy { key ? it.k : 0 }
            def out = Query.parquet(path).batchSize(4096).aggregate(key ? [key] : [], *all('f'), *all('d'), *all('i'), count()).execute(new CpuBackend()).rows
            assert out.size() == groups.size() && (key == null || out.size() > 1024)
            out.each { Map row ->
                def g = groups[key ? row.k : 0]
                assert row.count == g.size()
                ['f', 'd', 'i'].each { String c -> close(row, c, exact(g*.get(c))) }
            }
        }
        // a GROUP BY the kernel would otherwise take whole, with a filter and an expression
        def r = Query.parquet(path).filter('i > 0 && k < 50').project(k: 'k', v: 'f * 2').aggregate(['k'], stddev('v'), sum('v')).execute(new CpuBackend())
        assert !r.profile.any { it.contains('FusedAggregate') }
        r.rows.each { Map row ->
            def want = exact(rows.findAll { it.k == row.k && it.i > 0 }.collect { it.f == null ? null : (double) (it.f * 2f) })[2]
            assert (want == null && row.stddev_v == null) || Math.abs(row.stddev_v - want) <= 1e-12 * want
        }
    }

    @Test
    void noValuesOneValueAndNoNumbers() {
        def path = dir.resolve('odd.parquet')
        def values = [a: [null, null], b: [3.5d], c: [null, -2d], d: [1d, Double.POSITIVE_INFINITY], e: [Double.POSITIVE_INFINITY], f: [4d, Double.NaN], g: [7d, 7d, 7d], h: [1e200d, 1e200d]]
        JoinTest.write(path, 'message m { required binary k (UTF8); optional double x; optional int64 ts (TIMESTAMP(MICROS,false)); }',
                values.collectMany { k, v -> v.collect { [k: k, x: it] } } as List<Map<String, Object>>)
        def r = Query.parquet(path).aggregate(['k'], variance('x', 's'), variancePop('x', 'p')).execute(new CpuBackend()).rows.collectEntries { [it.k, [it.s, it.p]] }
        assert r.subMap('a', 'b', 'c', 'g', 'h') == [a: [null, null], b: [null, 0d], c: [null, 0d], g: [0d, 0d], h: [0d, 0d]]
        ['d', 'f'].each { k -> assert r[k].every { Double.isNaN(it) } }                    // as Spark and PostgreSQL have it
        assert r.e[0] == null && Double.isNaN(r.e[1])
        assert Query.parquet(path).filter('x > 5 && x < 2').aggregate([], stddev('x')).execute(new CpuBackend()).rows == [[stddev_x: null]]
        ['ts', 'k'].each { c -> assert assertThrows(IllegalArgumentException) { Query.parquet(path).aggregate([], stddev(c)).execute(new CpuBackend()) }.message.contains('a numeric column') }
    }
}
