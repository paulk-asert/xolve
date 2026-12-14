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
package xolve.expr

import groovy.transform.CompileStatic

/**
 * Constant folding and simple rewrites, applied before code generation (Velox does the same).
 * Besides saving work per row, it keeps literal-only operations out of kernels: Groovy widens
 * float comparisons and arithmetic through double, which TornadoVM folds back for column values
 * but not for two literals, and a device without fp64 then rejects the kernel.
 * Statically compiled, so float semantics here match the kernels (IEEE comparisons, float math).
 */
@CompileStatic
class Simplifier {
    /** -Dxolve.identities=false keeps x * 1, x + 0... (to compare with them dropped, the default) */
    static final boolean IDENTITIES = !'false'.equals(System.getProperty('xolve.identities'))

    static Expr simplify(Expr e) {
        switch (e) {
            case Arith:
                def a = (Arith) e
                return arith(a.op, simplify(a.left), simplify(a.right))
            case Cmp:
                def c = (Cmp) e
                if (c.totalOrder) return new Cmp(c.op, simplify(c.left), simplify(c.right), true)   // no IEEE folding
                return cmp(c.op, simplify(c.left), simplify(c.right))
            case Logic:
                def g = (Logic) e
                return logic(g.op, simplify(g.left), simplify(g.right))
            case Not:
                def x = simplify(((Not) e).operand)
                if (x instanceof PredLit) return ((PredLit) x).value == null ? x : new PredLit(!((PredLit) x).value)
                return new Not(x)
            case IsNull:
                def n = (IsNull) e
                def x = simplify(n.operand)
                if (x instanceof Lit || x instanceof PredLit) {
                    boolean isNull = x instanceof Lit ? ((Lit) x).value == null : ((PredLit) x).value == null
                    return new PredLit(n.negated ? !isNull : isNull)
                }
                return new IsNull(x, n.negated)
            case Cast:
                def c = (Cast) e
                def x = simplify(c.operand)
                if (isNullLit(x)) return new Lit(null, c.type in ['timestamp', 'instant'] ? 'long' : c.type)
                if (c.type in ['long', 'timestamp', 'instant'] && x instanceof Lit && ((Lit) x).type in ['int', 'long']) return new Lit(((Lit) x).value.longValue(), 'long')
                if (c.type == 'int' && x instanceof Lit && ((Lit) x).type == 'long') return new Lit(Math.toIntExact(((Lit) x).value.longValue()), 'int')
                if (x instanceof Lit && !(c.type in ['int', 'long', 'timestamp', 'instant'])) {
                    double v = value((Lit) x)
                    return new Lit(c.type == 'double' ? (Number) v : (Number) (float) v, c.type)
                }
                return new Cast(x, c.type)
            case Call:
                def c = (Call) e
                def args = c.args.collect { simplify(it) }
                if (c.type != 'double' && args.every { it instanceof Lit && isFloat((Lit) it) }) {
                    if (args.any { ((Lit) it).value == null }) return new Lit(null)
                    def folded = fold(c.function, args.collect { ((Lit) it).value.floatValue() })
                    if (folded != null) return new Lit(folded)
                }
                return new Call(c.function, args, c.type, c.model)
            case LongArith:
                def a = (LongArith) e
                def l = simplify(a.left), r = simplify(a.right)
                if (isNullLit(l) || isNullLit(r)) return new Lit(null, 'long')
                if (isWhole(l) && isWhole(r)) {
                    long x = ((Lit) l).value.longValue(), y = ((Lit) r).value.longValue()
                    try {
                        return new Lit(a.op == '+' ? Math.addExact(x, y) : a.op == '-' ? Math.subtractExact(x, y) : Math.multiplyExact(x, y), 'long')
                    } catch (ArithmeticException ignored) { }
                }
                return new LongArith(a.op, l, r)
            case FloorDiv:
                def d = (FloorDiv) e
                def x = simplify(d.operand)
                if (isNullLit(x)) return new Lit(null, 'long')
                return isWhole(x) ? new Lit(Math.floorDiv(((Lit) x).value.longValue(), d.by), 'long') : new FloorDiv(x, d.by)
            case ClockOffset:
                def o = (ClockOffset) e
                def x = simplify(o.operand)
                if (isNullLit(x)) return new Lit(null, 'long')
                return isWhole(x) ? new Lit(o.table.offset(((Lit) x).value.longValue(), o.local), 'long') : o.over(x)
            case DateFn:
                def f = (DateFn) e
                def args = f.args.collect { simplify(it) }
                if (args.any { isNullLit(it) }) return new Lit(null, 'int')
                if (args.every { it instanceof Lit }) {
                    return new Lit(DateFn.eval(f.function, f.amount, ((Lit) args[0]).value.intValue(), args.size() > 1 ? ((Lit) args[1]).value.intValue() : 0), 'int')
                }
                return f.over(args)
            case Case:
                return caseWhen((Case) e)
            default:
                return e
        }
    }

    private static Expr arith(String op, Expr l, Expr r) {
        if (isNullLit(l) || isNullLit(r)) return new Lit(null)
        if (op == '/' && r instanceof Lit && value((Lit) r) == 0.0d) return new Lit(null)   // x / 0 is NULL (not /ieee)
        // identities: exact in float (x + 0 only turns -0 into +0, which SQL treats as equal). They
        // also dodge a TornadoVM TC 8.0.0 quirk: x / 1.0 through Groovy's double widening leaves a
        // (float) (double) x that a device without fp64 rejects
        if (!IDENTITIES) return new Arith(op, l, r)
        if ((op == '*' || op == '/') && isLit(r, 1.0f)) return l
        if (op == '*' && isLit(l, 1.0f)) return r
        if ((op == '+' || op == '-') && isLit(r, 0.0f)) return l
        if (op == '+' && isLit(l, 0.0f)) return r
        // fold float arithmetic only: double and int literals are left to the kernel's own typing
        if (l instanceof Lit && r instanceof Lit && isFloat((Lit) l) && isFloat((Lit) r)) {
            float x = ((Lit) l).value.floatValue(), y = ((Lit) r).value.floatValue()
            switch (op) {
                case '+': return new Lit(x + y)
                case '-': return new Lit(x - y)
                case '*': return new Lit(x * y)
                case '/': return y == 0.0f ? new Lit(null) : new Lit(x / y)
                case '/ieee': return new Lit(x / y)
            }
        }
        new Arith(op, l, r)
    }

    private static Expr cmp(String op, Expr l, Expr r) {
        if (isNullLit(l) || isNullLit(r)) return new PredLit(null)
        if (isWhole(l) && isWhole(r) && 'long' in [((Lit) l).type, ((Lit) r).type]) {
            return new PredLit(RowEvaluator.compare(op, Long.compare(((Lit) l).value.longValue(), ((Lit) r).value.longValue())))
        }
        if (l instanceof Lit && r instanceof Lit && ((Lit) l).type != 'long' && ((Lit) r).type != 'long') {
            // every int and float value is exact in double, so compare there
            double x = value((Lit) l), y = value((Lit) r)
            switch (op) {
                case '>': return new PredLit(x > y)
                case '>=': return new PredLit(x >= y)
                case '<': return new PredLit(x < y)
                case '<=': return new PredLit(x <= y)
                case '==': return new PredLit(x == y)
                default: return new PredLit(x != y)
            }
        }
        new Cmp(op, l, r)
    }

    private static Expr logic(String op, Expr l, Expr r) {
        Boolean dominant = op == 'and' ? Boolean.FALSE : Boolean.TRUE
        // FALSE AND x = FALSE, TRUE OR x = TRUE, whatever x is (even NULL)
        if (isPred(l, dominant) || isPred(r, dominant)) return new PredLit(dominant)
        // TRUE AND x = x, FALSE OR x = x
        if (isPred(l, !dominant)) return r
        if (isPred(r, !dominant)) return l
        if (l instanceof PredLit && r instanceof PredLit) return new PredLit(null)   // both NULL
        new Logic(op, l, r)
    }

    private static Expr caseWhen(Case c) {
        List<Expr> conds = [], vals = []
        for (int i = 0; i < c.conditions.size(); i++) {
            def cond = simplify(c.conditions[i])
            if (cond instanceof PredLit && ((PredLit) cond).value != Boolean.TRUE) continue   // never taken
            def value = simplify(c.values[i])
            if (cond instanceof PredLit) {   // always taken: it becomes the ELSE
                return conds ? new Case(conds, vals, value) : value
            }
            conds << cond
            vals << value
        }
        def otherwise = c.otherwise != null ? simplify(c.otherwise) : null
        if (!conds) return otherwise ?: (c.predicate ? (Expr) new PredLit(null) : new Lit(null))
        new Case(conds, vals, otherwise)
    }

    private static Float fold(String fn, List<Float> a) {
        switch (fn) {
            case 'abs': return Math.abs(a[0])
            case 'least': return Math.min(a[0], a[1])
            case 'greatest': return Math.max(a[0], a[1])
            case 'sqrt': return (float) Math.sqrt(a[0])
            default: return null
        }
    }

    /** identities only with float literals: x * 1.0d would make x double, which dropping it would undo */
    private static boolean isLit(Expr e, float v) {
        e instanceof Lit && ((Lit) e).value != null && isFloat((Lit) e) && ((Lit) e).value.floatValue() == v
    }

    private static boolean isFloat(Lit l) { l.type == null || l.type == 'float' }

    /** the literal's value as its own type would hold it, widened (exactly) to double */
    private static double value(Lit l) {
        l.type in ['double', 'long'] ? l.value.doubleValue() : l.type == 'int' ? (double) l.value.intValue() : (double) l.value.floatValue()
    }

    /** what is TRUE where a filter of comparisons, ANDs and ORs is FALSE */
    static Expr negate(Expr e) {
        if (e instanceof Logic) return new Logic(((Logic) e).op == 'and' ? 'or' : 'and', negate(((Logic) e).left), negate(((Logic) e).right))
        def c = (Cmp) e
        new Cmp(['>=': '<', '<': '>=', '>': '<=', '<=': '>', '==': '!=', '!=': '=='][c.op], c.left, c.right, c.totalOrder)
    }

    private static boolean isWhole(Expr e) { e instanceof Lit && ((Lit) e).value != null && ((Lit) e).type in ['int', 'long'] }

    private static boolean isNullLit(Expr e) { e instanceof Lit && ((Lit) e).value == null }

    private static boolean isPred(Expr e, Boolean v) { e instanceof PredLit && ((PredLit) e).value == v }
}
