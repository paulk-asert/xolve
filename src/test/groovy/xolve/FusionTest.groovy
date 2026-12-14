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
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.expr.Expr
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.ops.ComputeOperator
import xolve.ops.FusedAggregate
import xolve.ops.HashAggregate
import xolve.ops.Operator
import xolve.ops.ValuesScan
import org.junit.jupiter.api.Test

import static xolve.expr.Exprs.*
import static xolve.ops.HashAggregate.*

/**
 * The fused filter + projection + GROUP BY pipeline against FilterProject + HashAggregate, on data
 * with NULL keys, NULL values, a group whose values are all NULL, and odd batch sizes.
 */
class FusionTest {
    static final List FIELDS = [DeviceColumn.int32('k'), DeviceColumn.float4('x'), DeviceColumn.float4('y'), DeviceColumn.int32('n', false)]
    static final Expr FILTER = expr('x > 1 || y == null')
    static final Map<String, Expr> PROJECT = [k: col('k'), v: expr('x * y + 2'), w: expr('x > 50 ? x : -x')]
    static final List<Agg> AGGS = [sum('v'), avg('w'), min('x'), max('y'), count('v'), count(), sum('n')]

    static List<Map<String, Object>> rows(long seed, int count) {
        def rnd = new Random(seed)
        (0..<count).collect {
            int k = rnd.nextInt(7)
            [k: rnd.nextInt(20) == 0 ? null : k,                 // NULL keys
             x: rnd.nextInt(8) == 0 ? null : (Object) (float) (rnd.nextInt(10000) / 100f),
             y: k == 5 || rnd.nextInt(6) == 0 ? null : (Object) (float) (rnd.nextInt(400) / 10f),   // group 5: y always NULL
             n: rnd.nextInt(100)] as Map<String, Object>
        }
    }

    /** key null: a global aggregate */
    static List<Map<String, Object>> fused(Backend backend, List<Map<String, Object>> data, String key = 'k', Expr filter = FILTER, int batch = 4096) {
        new RootAllocator().withCloseable { alloc ->
            def scan = new ValuesScan(FIELDS, data.iterator(), alloc, batch)
            def values = AGGS.collect { Agg a -> a.column == null ? null : PROJECT[a.column] ?: col(a.column) }
            collect(new FusedAggregate(scan, filter, key, key == null ? null : [0, 6] as int[], AGGS, values, backend, alloc))
        }
    }

    static List<Map<String, Object>> unfused(List<Map<String, Object>> data, String key = 'k', Expr filter = FILTER) {
        new RootAllocator().withCloseable { alloc ->
            def scan = new ValuesScan(FIELDS, data.iterator(), alloc, 4096)
            def project = new ComputeOperator(scan, filter, PROJECT + [n: col('n'), x: col('x'), y: col('y')], new CpuBackend(), alloc)
            collect(new HashAggregate(project, key == null ? [] : [key], AGGS, alloc))
        }
    }

    static List<Map<String, Object>> collect(Operator op) {
        op.withCloseable {
            DeviceBatch b = op.next()
            Result.rowsOf(b, Integer.MAX_VALUE).sort { it.k == null ? Integer.MAX_VALUE : (int) it.k }
        }
    }

    /** max relative difference over every value; throws if groups, counts or NULLs differ */
    static double difference(List<Map<String, Object>> a, List<Map<String, Object>> b) {
        assert a*.k == b*.k
        double worst = 0
        [a, b].transpose().each { List<Map> pair ->
            pair[0].each { k, v ->
                def o = pair[1][k]
                if (v == null || o == null || v instanceof Long) { assert v == o, "$k: $v vs $o in ${pair}"; return }
                double x = (v as Number).doubleValue(), y = (o as Number).doubleValue()
                worst = Math.max(worst, Math.abs(x - y) / Math.max(1e-9d, Math.abs(y)))
            }
        }
        worst
    }

    @Test
    void fusedMatchesUnfused() {
        [1L, 2L].each { long seed ->
            def data = rows(seed, 20_000 + 37)   // a partial last batch and a partial last work item
            def f = fused(new CpuBackend(), data), u = unfused(data)
            assert f.size() == 8          // keys 0..6 and NULL
            assert f.find { it.k == 5 }.max_y == null && f.find { it.k == 5 }.count == u.find { it.k == 5 }.count
            assert difference(f, u) < 1e-5   // float partial sums vs double row sums
        }
    }

    @Test
    void globalAggregateFusedMatchesUnfused() {
        def data = rows(4, 20_000 + 37)
        def f = fused(new CpuBackend(), data, null), u = unfused(data, null)
        assert f.size() == 1 && u.size() == 1
        assert f[0].count == u[0].count && f[0].count > 0
        assert difference(f, u) < 1e-5

        // nothing selected, or no input at all: still one row, COUNT 0 and the rest NULL (SQL)
        def nothing = expr('x > 1000000')
        [[data, nothing], [[], FILTER]].each { List c ->
            def fe = fused(new CpuBackend(), (List) c[0], null, (Expr) c[1]), ue = unfused((List) c[0], null, (Expr) c[1])
            assert fe == ue && fe.size() == 1
            assert fe[0].count == 0 && fe[0].count_v == 0 && fe[0].sum_v == null && fe[0].min_x == null
        }
    }

    static void main(String[] args) {
        Backend device = TornadoBackend.available() ? new TornadoBackend(minCostForGpu: 0) : new CpuBackend()
        def data = rows(3, 200_000 + 5)
        double d = difference(fused(device, data), fused(new CpuBackend(), data))
        assert d == 0d, "fused on ${device.name} differs from the CPU by $d"
        println "fused aggregate: ${device.name} and cpu identical over ${data.size()} rows (NULL keys, NULL values, MIN/MAX/AVG/COUNT)"
        d = difference(fused(device, data, null), fused(new CpuBackend(), data, null))
        assert d == 0d, "fused global aggregate on ${device.name} differs from the CPU by $d"
        println "fused global aggregate: ${device.name} and cpu identical over ${data.size()} rows"
        // a small scan's batch is sized to its rows, no multiple of the rows per work item: the last item counts
        [7, 300, 1001].each { int n ->
            def small = rows(5, n)
            int batch = Math.max(8, (n + 7) & ~7)          // as ParquetScan now sizes a small scan's batch
            double s = difference(fused(device, small, 'k', FILTER, batch), fused(new CpuBackend(), small, 'k', FILTER, batch))
            assert s == 0d, "fused over $n rows on ${device.name} differs from the CPU by $s"
            assert difference(fused(new CpuBackend(), small, 'k', FILTER, batch), unfused(small)) < 1e-6, "fused over $n rows differs from unfused"
        }
        println "fused aggregate over 7, 300 and 1,001 rows: ${device.name} and cpu identical"
    }
}
