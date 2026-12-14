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
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.IntVector
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.expr.*
import xolve.memory.DeviceColumn
import xolve.ops.ComputeOperator
import xolve.ops.ValuesScan
import org.junit.jupiter.api.Test

import static xolve.expr.Exprs.*

/**
 * Generated kernels against the reference interpreter: random expressions over random rows full
 * of nulls and zeros. Runs on the CPU backend under `gradle test`; KernelSemanticsTest.main runs
 * the same checks on whatever backend is available (TornadoVM under the tornado launcher).
 */
class KernelSemanticsTest {
    static final List FIELDS = [DeviceColumn.float4('a'), DeviceColumn.float4('b'), DeviceColumn.int32('k', false)]

    static List<Map<String, Object>> randomRows(Random rnd, int n) {
        (0..<n).collect {
            def pick = { -> rnd.nextInt(5) == 0 ? null : (Object) ([0f, 1f, -2.5f, 10f, 3f][rnd.nextInt(5)] + rnd.nextInt(3)) }
            [a: pick(), b: pick(), k: rnd.nextInt(7) - 3] as Map<String, Object>
        }
    }

    static Expr randomExpr(Random rnd, int depth, boolean predicate) {
        if (predicate) {
            switch (depth <= 0 ? 0 : rnd.nextInt(5)) {
                case 0: return new Cmp(['>', '>=', '<', '<=', '==', '!='][rnd.nextInt(6)], randomExpr(rnd, depth - 1, false), randomExpr(rnd, depth - 1, false))
                case 1: return new Logic('and', randomExpr(rnd, depth - 1, true), randomExpr(rnd, depth - 1, true))
                case 2: return new Logic('or', randomExpr(rnd, depth - 1, true), randomExpr(rnd, depth - 1, true))
                case 3: return new Not(randomExpr(rnd, depth - 1, true))
                default: return new IsNull(randomExpr(rnd, depth - 1, false), rnd.nextBoolean())
            }
        }
        switch (depth <= 0 ? rnd.nextInt(2) : rnd.nextInt(6)) {
            case 0: return col(['a', 'b', 'k'][rnd.nextInt(3)])
            case 1: return rnd.nextInt(6) == 0 ? lit(null) : lit([0, 1, 2.5f, -1][rnd.nextInt(4)] as Number)
            case 2: return new Arith(['+', '-', '*', '/'][rnd.nextInt(4)], randomExpr(rnd, depth - 1, false), randomExpr(rnd, depth - 1, false))
            case 3:
                def fn = ['abs', 'least', 'greatest'][rnd.nextInt(3)]
                def first = randomExpr(rnd, depth - 1, false)
                return fn == 'abs' ? new Call(fn, [first]) : new Call(fn, [first, randomExpr(rnd, depth - 1, false)])
            case 4: return new Case([randomExpr(rnd, depth - 1, true)], [randomExpr(rnd, depth - 1, false)],
                    rnd.nextBoolean() ? randomExpr(rnd, depth - 1, false) : null)
            default: return when(randomExpr(rnd, depth - 1, true), randomExpr(rnd, depth - 1, false))
                    .when(randomExpr(rnd, depth - 1, true), randomExpr(rnd, depth - 1, false))
        }
    }

    /**
     * The CPU must match exactly. GPU float division and math functions need not be correctly
     * rounded (Metal compiles with fast-math), so there a small relative error is allowed.
     */
    static boolean close(float got, float expected, boolean exact) {
        if (Float.isNaN(got) || Float.isNaN(expected)) return Float.isNaN(got) && Float.isNaN(expected)
        if (ReferenceEvaluator.FloatCmp.cmp('==', got, expected)) return true
        !exact && Math.abs(got - expected) <= 1e-5f * Math.max(1f, Math.abs(expected))
    }

    /** returns the number of rows checked */
    static int check(Backend backend, long seed, int expressions = 40) {
        // exact unless the device is allowed fast-math (and then only within a small tolerance)
        boolean exact = backend instanceof CpuBackend || !Boolean.getBoolean('xolve.fastMath')
        def rnd = new Random(seed)
        int checked = 0
        expressions.times {
            def numeric = randomExpr(rnd, 3, false)
            def predicate = randomExpr(rnd, 3, true)
            def filter = rnd.nextBoolean() ? randomExpr(rnd, 2, true) : null
            def rows = randomRows(rnd, 37 + rnd.nextInt(3000))   // odd sizes: partial bytes, several batches
            new RootAllocator().withCloseable { alloc ->
                def scan = new ValuesScan(FIELDS, rows.iterator(), alloc, 1024)
                new ComputeOperator(scan, filter, [x: numeric, p: predicate, k: col('k')], backend, alloc).withCloseable { op ->
                    int base = 0
                    def batch
                    while ((batch = op.next()) != null) {
                        def x = (Float4Vector) batch.vector('x')
                        def p = (IntVector) batch.vector('p')
                        for (int r = 0; r < batch.rowCount; r++) {
                            def row = rows[base + r]
                            def where = "expr ${numeric} / ${predicate} / filter ${filter}, row ${row}"
                            if (filter != null) {
                                assert batch.isSelected(r) == (ReferenceEvaluator.eval(filter, row) == Boolean.TRUE), "filter: $where"
                            }
                            def ex = ReferenceEvaluator.eval(numeric, row)
                            if (ex == null) assert x.isNull(r), "expected NULL: $where got ${x.getObject(r)}"
                            else {
                                assert !x.isNull(r), "unexpected NULL: $where expected $ex"
                                // IEEE equality: GPUs may not preserve the sign of zero (Metal fast-math), and SQL says 0 = -0
                                assert close(x.get(r), (float) ex, exact), "value: $where expected $ex got ${x.get(r)}"
                            }
                            def ep = ReferenceEvaluator.eval(predicate, row)
                            if (ep == null) assert p.isNull(r), "expected NULL predicate: $where"
                            else assert !p.isNull(r) && p.get(r) == (ep ? 1 : 0), "predicate: $where expected $ep got ${p.getObject(r)}"
                            checked++
                        }
                        base += batch.rowCount
                    }
                }
            }
        }
        checked
    }

    @Test
    void generatedKernelsMatchReferenceOnCpu() {
        [1L, 2L, 3L].each { assert check(new CpuBackend(), it) > 0 }
    }

    @Test
    void handWrittenCases() {
        def rows = [[a: 10f, b: 0f, k: 1], [a: null, b: 2f, k: 2], [a: 4f, b: null, k: 3], [a: 9f, b: 3f, k: 0]]
        new RootAllocator().withCloseable { alloc ->
            def scan = new ValuesScan(FIELDS, rows.iterator(), alloc, 8)
            def op = new ComputeOperator(scan, expr('a > 5 || b == null'),
                    [ratio: expr('a / b'), band: expr('a >= 9 ? 1 : a >= 4 ? 2 : 3')], new CpuBackend(), alloc)
            def b = op.next()
            assert (0..3).collect { b.isSelected(it) } == [true, false, true, true]   // a null & b=2: NULL || false -> NULL
            def ratio = (Float4Vector) b.vector('ratio')
            assert (0..3).collect { ratio.getObject(it) } == [null, null, null, 3f]   // 10/0 is NULL
            def band = (Float4Vector) b.vector('band')
            assert (0..3).collect { band.getObject(it) } == [1f, 3f, 2f, 1f]         // NULL condition falls through
            op.close()
        }
    }

    static void main(String[] args) {
        Backend backend = TornadoBackend.available() ? new TornadoBackend() : new CpuBackend()
        int rows = (1L..5L).sum { long s -> check(backend, s) } as int
        println "${backend.name}: ${rows} rows checked against the reference evaluator, all match"
    }
}
