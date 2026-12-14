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

import xolve.expr.*

/**
 * A deliberately naive interpreter of the IR, row at a time with Java nulls, used as the oracle
 * for generated kernels. Arithmetic is done in float (as the kernels do), so results can be
 * compared exactly.
 */
class ReferenceEvaluator {
    /**
     * Dynamic Groovy compares boxed Floats with compareTo/equals, where -0.0 != 0.0 and NaN == NaN;
     * SQL (and the statically compiled kernels) use IEEE 754 comparisons, so do these statically.
     */
    @groovy.transform.CompileStatic
    static class FloatCmp {
        static boolean cmp(String op, float l, float r) {
            switch (op) {
                case '>': return l > r
                case '>=': return l >= r
                case '<': return l < r
                case '<=': return l <= r
                case '==': return l == r
                default: return l != r
            }
        }
    }

    /** Number (Float) for numeric expressions, Boolean for predicates, null for SQL NULL */
    static Object eval(Expr e, Map<String, Object> row) {
        switch (e) {
            case Col: def v = row[e.name]; return v == null ? null : ((Number) v).floatValue()
            case Lit: return e.value == null ? null : e.value.floatValue()
            case Arith:
                Float l = num(eval(e.left, row)), r = num(eval(e.right, row))
                if (l == null || r == null) return null
                switch (e.op) {
                    case '+': return (float) (l + r)
                    case '-': return (float) (l - r)
                    case '*': return (float) (l * r)
                    case '/': return FloatCmp.cmp('==', r, 0f) ? null : (float) (l / r)
                }
            case Cmp:
                Float l = num(eval(e.left, row)), r = num(eval(e.right, row))
                if (l == null || r == null) return null
                return FloatCmp.cmp(e.op, l, r)
            case Logic:
                Boolean l = (Boolean) eval(e.left, row), r = (Boolean) eval(e.right, row)
                if (e.op == 'and') {
                    if (l == Boolean.FALSE || r == Boolean.FALSE) return false
                    return l == null || r == null ? null : true
                }
                if (l == Boolean.TRUE || r == Boolean.TRUE) return true
                return l == null || r == null ? null : false
            case Not:
                def v = (Boolean) eval(e.operand, row)
                return v == null ? null : !v
            case IsNull:
                boolean isNull = eval(e.operand, row) == null
                return e.negated ? !isNull : isNull
            case Call:
                def args = e.args.collect { num(eval(it, row)) }
                if (args.any { it == null }) return null
                switch (e.function) {
                    case 'sqrt': return (float) Math.sqrt(args[0])
                    case 'abs': return Math.abs(args[0])
                    case 'least': return Math.min(args[0], args[1])
                    case 'greatest': return Math.max(args[0], args[1])
                    default: throw new UnsupportedOperationException(e.function)
                }
            case Case:
                for (int i = 0; i < e.conditions.size(); i++) {
                    if (eval(e.conditions[i], row) == Boolean.TRUE) return eval(e.values[i], row)
                }
                return e.otherwise == null ? null : eval(e.otherwise, row)
        }
        throw new UnsupportedOperationException(e.toString())
    }

    private static Float num(Object o) {
        o == null ? null : o instanceof Boolean ? (o ? 1f : 0f) : ((Number) o).floatValue()
    }
}
