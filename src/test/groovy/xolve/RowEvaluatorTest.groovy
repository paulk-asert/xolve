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
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import xolve.exec.CpuBackend
import xolve.expr.*
import xolve.memory.DeviceColumn
import xolve.ops.ComputeOperator
import xolve.ops.ValuesScan
import org.junit.jupiter.api.Test

import static xolve.expr.Exprs.col

/**
 * The row-at-a-time evaluator against the generated CPU kernels, bit for bit: random expressions
 * (as KernelSemanticsTest), then DOUBLE arithmetic, casts, IEEE division and math functions.
 */
class RowEvaluatorTest {
    static final List FIELDS = KernelSemanticsTest.FIELDS + [DeviceColumn.float8('d')]

    @Test
    void matchesTheKernelsOnRandomExpressions() {
        def rnd = new Random(11)
        int checked = 0
        60.times {
            checked += compare(rnd, KernelSemanticsTest.randomExpr(rnd, 3, false), KernelSemanticsTest.randomExpr(rnd, 3, true),
                    rnd.nextBoolean() ? KernelSemanticsTest.randomExpr(rnd, 2, true) : null)
        }
        assert checked > 20_000
    }

    @Test
    void matchesTheKernelsOnDoublesCastsAndFunctions() {
        def rnd = new Random(12)
        def a = col('a'), b = col('b'), d = col('d'), k = col('k')
        List<Expr> numeric = [
            new Arith('*', new Cast(a, 'double'), d),
            new Arith('/ieee', a, b),
            new Arith('/ieee', d, new Cast(k, 'double')),
            new Arith('/', d, new Lit(0, 'double')),
            new Call('sqrt', [a]), new Call('exp', [b]), new Call('sin', [d]), new Call('pow', [a, new Lit(2, 'int')]),
            new Call('ln', [new Call('abs', [d])]), new Call('floor', [new Arith('*', a, new Lit(1.5, 'double'))]),
            new Cast(new Arith('+', a, b), 'double'), new Arith('+', k, new Lit(1, 'int')),
        ]
        List<Expr> predicates = [
            new Cmp('>', d, a), new Cmp('==', k, new Lit(0, 'int')), new Cmp('<', new Arith('/ieee', a, b), new Lit(1, 'int'), true),
            new Cmp('>=', new Call('sqrt', [a]), b, true),
        ]
        int checked = 0
        numeric.each { Expr n -> checked += compare(rnd, n, predicates[rnd.nextInt(predicates.size())], null) }
        assert checked > 5_000
    }

    static int compare(Random rnd, Expr numeric, Expr predicate, Expr filter) {
        List<Map<String, Object>> rows = KernelSemanticsTest.randomRows(rnd, 200 + rnd.nextInt(1500)).collect { Map<String, Object> r ->
            r.d = rnd.nextInt(6) == 0 ? null : (Object) ([0d, -1.25d, 3d, 1e10d, Double.NaN][rnd.nextInt(5)] + rnd.nextInt(3))
            // the columns' own types, as a Wayang Record holds them (Groovy made float + int a Double)
            [a: r.a == null ? null : ((Number) r.a).floatValue(), b: r.b == null ? null : ((Number) r.b).floatValue(),
             k: r.k == null ? null : ((Number) r.k).intValue(), d: r.d == null ? null : ((Number) r.d).doubleValue()] as Map<String, Object>
        }
        int checked = 0
        new RootAllocator().withCloseable { alloc ->
            def scan = new ValuesScan(FIELDS, rows.iterator(), alloc, 1024)
            new ComputeOperator(scan, filter, [x: numeric, p: predicate], new CpuBackend(), alloc).withCloseable { op ->
                int base = 0
                def batch
                while ((batch = op.next()) != null) {
                    def x = batch.vector('x'), p = (IntVector) batch.vector('p')
                    for (int r = 0; r < batch.rowCount; r++) {
                        def row = rows[base + r]
                        def where = "$numeric / $predicate / $filter, row $row"
                        if (filter != null) assert batch.isSelected(r) == (RowEvaluator.eval(filter, row) == Boolean.TRUE), "filter: $where"
                        def expected = RowEvaluator.evalOutput(numeric, { String c -> row[c] } as RowEvaluator.Row)
                        if (expected == null) assert x.isNull(r), "expected NULL: $where"
                        else if (x instanceof Float8Vector) {
                            double got = ((Float8Vector) x).get(r)
                            assert expected instanceof Double && Double.doubleToLongBits(got) == Double.doubleToLongBits((double) expected), "value: $where: kernel $got, rows $expected"
                        } else {
                            float got = ((Float4Vector) x).get(r)
                            assert expected instanceof Float && Float.floatToIntBits(got) == Float.floatToIntBits((float) expected), "value: $where: kernel $got, rows $expected"
                        }
                        def ep = RowEvaluator.eval(predicate, row)
                        if (ep == null) assert p.isNull(r), "expected NULL predicate: $where"
                        else assert !p.isNull(r) && p.get(r) == (ep ? 1 : 0), "predicate: $where expected $ep"
                        checked++
                    }
                    base += batch.rowCount
                }
            }
        }
        checked
    }
}
