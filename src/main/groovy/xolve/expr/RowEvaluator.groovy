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
 * The IR evaluated one row at a time, with the generated kernels' semantics: the same types
 * (ints widen to float in arithmetic, float widens to double), SQL NULLs and three-valued logic,
 * x / 0 is NULL for {@code /} and IEEE for {@code /ieee}, IEEE or total-order comparisons, and
 * functions computed as the CPU backend computes them. For engines that need a row-at-a-time
 * implementation next to a kernel (Wayang's Java lambdas) and for host-side work on a few rows
 * (expressions over aggregates, HAVING).
 * <p>
 * Values are Integer, Float, Double, Boolean or null; columns may also hold Strings, which pass
 * through a bare column reference.
 */
@CompileStatic
class RowEvaluator {
    /** columns by name; a missing column is an error, a null value is SQL NULL */
    static interface Row {
        Object get(String column)
    }

    static Object eval(Expr e, Map<String, ?> row) {
        eval(e, { String c ->
            if (!row.containsKey(c)) throw new IllegalArgumentException("no column '$c' in ${row.keySet()}")
            row[c]
        } as Row)
    }

    /** as a projection writes it: ints come out as float (the kernels' output types are float, double or bool) */
    static Object evalOutput(Expr e, Row row) {
        def v = eval(e, row)
        v instanceof Integer ? (Object) ((Integer) v).floatValue() : v
    }

    static Object eval(Expr e, Row row) {
        switch (e) {
            case Col: return row.get(((Col) e).name)
            case StrPred: return new StringMatcher((StrPred) e).testValue(row.get(((StrPred) e).column))
            case Lit: return lit((Lit) e)
            case PredLit: return ((PredLit) e).value
            case Cast:
                def c = (Cast) e
                return convert(dayCount(eval(c.operand, row)), c.type)
            case Arith: return arith((Arith) e, row)
            case Cmp: return cmp((Cmp) e, row)
            case Logic:
                def l = (Logic) e
                Boolean a = (Boolean) eval(l.left, row), b = (Boolean) eval(l.right, row)
                if (l.op == 'and') {
                    if (a == Boolean.FALSE || b == Boolean.FALSE) return false
                    return a == null || b == null ? null : true
                }
                if (a == Boolean.TRUE || b == Boolean.TRUE) return true
                return a == null || b == null ? null : false
            case Not:
                def v = (Boolean) eval(((Not) e).operand, row)
                return v == null ? null : !v
            case IsNull:
                def n = (IsNull) e
                boolean isNull = eval(n.operand, row) == null
                return n.negated ? !isNull : isNull
            case Call: return call((Call) e, row)
            case LongArith:
                def la = (LongArith) e
                def ll = dayCount(eval(la.left, row)), lr = dayCount(eval(la.right, row))
                if (ll == null || lr == null) return null
                long lx = whole(ll), ly = whole(lr)
                return la.op == '+' ? Math.addExact(lx, ly) : la.op == '-' ? Math.subtractExact(lx, ly) : Math.multiplyExact(lx, ly)
            case FloorDiv:
                def fd = dayCount(eval(((FloorDiv) e).operand, row))
                return fd == null ? null : Math.floorDiv(((Number) fd).longValue(), ((FloorDiv) e).by)
            case ClockOffset:
                def o = (ClockOffset) e
                def when = dayCount(eval(o.operand, row))
                return when == null ? null : o.table.offset(((Number) when).longValue(), o.local)
            case DateFn:
                def f = (DateFn) e
                List<Object> dates = f.args.collect { dayCount(eval(it, row)) }
                if (dates.any { it == null }) return null
                return DateFn.eval(f.function, f.amount, ((Number) dates[0]).intValue(), dates.size() > 1 ? ((Number) dates[1]).intValue() : 0)
            case VectorSimilarity:
                def vs = (VectorSimilarity) e
                return Vectors.similarity(vs.metric, (List<? extends Number>) eval(vs.column, row), vs.query, vs.dialect)
            case SpatialRelate:
                def sr = (SpatialRelate) e
                def sx = eval(sr.x, row), sy = eval(sr.y, row)
                if (sx == null || sy == null) return null
                return sr.holds(sr.shape.locate(((Number) sx).doubleValue(), ((Number) sy).doubleValue()))
            case JoinMatch:
                def m = (JoinMatch) e
                return m.table.rowOf(eval(m.key, row)) >= 0
            case JoinValue:
                def j = (JoinValue) e
                return j.table.value(j.column, j.table.rowOf(eval(j.key, row)))
            case Case:
                def c = (Case) e
                List<Object> results = c.values.collect { eval(it, row) }
                Object otherwise = c.otherwise == null ? null : eval(c.otherwise, row)
                // TIMESTAMPs and 64-bit whole numbers stay what they are
                if (!c.predicate && (results + [otherwise]).every { it == null || it instanceof java.time.LocalDateTime || it instanceof Long }) {
                    for (int i = 0; i < c.conditions.size(); i++) if (eval(c.conditions[i], row) == Boolean.TRUE) return dayCount(results[i])
                    return dayCount(otherwise)
                }
                String type = c.predicate ? 'bool' : ((List<Object>) (results + [otherwise])).inject('float') { String t, Object v -> wider(t, typeOf(v)) }
                for (int i = 0; i < c.conditions.size(); i++) {
                    if (eval(c.conditions[i], row) == Boolean.TRUE) return type == 'bool' ? results[i] : convert(results[i], type)
                }
                return type == 'bool' ? otherwise : convert(otherwise, type)
        }
        throw new UnsupportedOperationException("can't evaluate $e")
    }

    /** a DATE or TIMESTAMP as the kernels have it (rows on the host can hold dates): a day count, microseconds; anything else as it is */
    private static Object dayCount(Object v) {
        v instanceof java.time.LocalDate ? (Object) (int) ((java.time.LocalDate) v).toEpochDay()
                : v instanceof java.time.LocalDateTime ? (Object) TimeFn.micros((java.time.LocalDateTime) v)
                : v instanceof java.time.OffsetDateTime ? (Object) TimeFn.micros(((java.time.OffsetDateTime) v).toInstant())
                : v instanceof java.time.Instant ? (Object) TimeFn.micros((java.time.Instant) v) : v
    }

    private static Object lit(Lit l) {
        if (l.value == null) return null
        switch (l.type ?: 'float') {
            case 'int': return l.value.intValue()
            case 'long': return l.value.longValue()
            case 'double': return l.value.doubleValue()
            default: return l.value.floatValue()
        }
    }

    private static Object arith(Arith a, Row row) {
        def l = eval(a.left, row), r = eval(a.right, row)
        if (l == null || r == null) return null
        if (wider(typeOf(l), typeOf(r)) == 'double') {
            double x = ((Number) l).doubleValue(), y = ((Number) r).doubleValue()
            switch (a.op) {
                case '+': return x + y
                case '-': return x - y
                case '*': return x * y
                case '/': return y == 0d ? null : (Object) (x / y)
                default: return x / y
            }
        }
        // Groovy widens float arithmetic to double, even statically: narrow each result, which
        // is exact (the double result of one float operation rounds to the float result)
        float x = ((Number) l).floatValue(), y = ((Number) r).floatValue()
        switch (a.op) {
            case '+': return (float) (x + y)
            case '-': return (float) (x - y)
            case '*': return (float) (x * y)
            case '/': return y == 0f ? null : (Object) (float) (x / y)
            default: return (float) (x / y)
        }
    }

    private static Object cmp(Cmp c, Row row) {
        def l = dayCount(eval(c.left, row)), r = dayCount(eval(c.right, row))
        if (l == null || r == null) return null
        // whole numbers, one of them in 64 bits (a TIMESTAMP, a COUNT): exactly
        if ((l instanceof Long || r instanceof Long) && (l instanceof Long || l instanceof Integer) && (r instanceof Long || r instanceof Integer)) {
            return compare(c.op, Long.compare(((Number) l).longValue(), ((Number) r).longValue()))
        }
        String type = typeOf(l) in ['int', 'bool'] && typeOf(r) in ['int', 'bool'] ? 'int' : wider(typeOf(l), typeOf(r))
        if (type == 'int') return compare(c.op, Integer.compare(asInt(l), asInt(r)))
        double x = type == 'double' ? ((Number) l).doubleValue() : (double) ((Number) l).floatValue()
        double y = type == 'double' ? ((Number) r).doubleValue() : (double) ((Number) r).floatValue()
        if (c.totalOrder && (Double.isNaN(x) || Double.isNaN(y))) {
            int sign = Double.isNaN(x) ? (Double.isNaN(y) ? 0 : 1) : -1
            return compare(c.op, sign)
        }
        switch (c.op) {
            case '>': return x > y
            case '>=': return x >= y
            case '<': return x < y
            case '<=': return x <= y
            case '==': return x == y
            default: return x != y
        }
    }

    static boolean compare(String op, int sign) {
        switch (op) {
            case '>': return sign > 0
            case '>=': return sign >= 0
            case '<': return sign < 0
            case '<=': return sign <= 0
            case '==': return sign == 0
            default: return sign != 0
        }
    }

    private static Object call(Call c, Row row) {
        List<Object> args = c.args.collect { eval(it, row) }
        if (args.any { it == null }) return null
        if (c.type == 'long') {
            long a = whole(dayCount(args[0])), b = whole(dayCount(args[1]))
            switch (c.function) {
                case 'mod': return HostMath.mod(a, b)
                case 'quotient': return HostMath.quotient(a, b)
                case 'round': return Rounding.round(a, b)
                case 'trunc': return HostMath.trunc(a, b)
            }
            throw new UnsupportedOperationException("function ${c.function} of whole numbers")
        }
        String type = c.type ?: (args.any { typeOf(it) == 'double' } ? 'double' : 'float')
        double[] x = args.collect { ((Number) convert(it, type)).doubleValue() } as double[]
        double v
        switch (c.function) {
            case 'sqrt': v = Math.sqrt(x[0]); break
            case 'abs': v = Math.abs(x[0]); break
            case 'exp': v = Math.exp(x[0]); break
            case 'ln': case 'log': v = Math.log(x[0]); break
            case 'floor': v = Math.floor(x[0]); break
            case 'ceil': v = Math.ceil(x[0]); break
            case 'sin': v = Math.sin(x[0]); break
            case 'cos': v = Math.cos(x[0]); break
            case 'tan': v = Math.tan(x[0]); break
            case 'tanh': v = Math.tanh(x[0]); break
            case 'asin': v = Math.asin(x[0]); break
            case 'acos': v = Math.acos(x[0]); break
            case 'atan': v = Math.atan(x[0]); break
            case 'sign': v = Math.signum(x[0]); break
            case 'round': v = Rounding.round(x[0], x[1]); break
            case 'trunc': v = type == 'float' ? (double) HostMath.trunc((float) x[0], (float) x[1]) : HostMath.trunc(x[0], x[1]); break
            case 'mod': v = HostMath.mod(x[0], x[1]); break
            case 'log10': v = HostMath.log10(x[0]); break
            case 'logbase': v = HostMath.log(x[0], x[1]); break
            case 'atan2': v = HostMath.atan2(x[0], x[1]); break
            case 'pow': v = Math.pow(x[0], x[1]); break
            case 'least': v = Math.min(x[0], x[1]); break
            case 'greatest': v = Math.max(x[0], x[1]); break
            default: throw new UnsupportedOperationException("function ${c.function}")
        }
        type == 'double' ? (Object) v : (Object) (float) v
    }

    /** a whole number's value: a SUM of integers comes in double, and past 2^53 that needn't be the sum */
    private static long whole(Object v) {
        if ((v instanceof Double || v instanceof Float) && !(Math.abs(((Number) v).doubleValue()) < 9007199254740992d)) {
            throw new ArithmeticException("$v, past what a sum in double holds exactly")
        }
        ((Number) v).longValue()
    }

    /** Long (COUNT results, only ever on the host side) computes as double, not float */
    static String typeOf(Object v) {
        v instanceof Double || v instanceof Long ? 'double' : v instanceof Integer ? 'int' : v instanceof Boolean ? 'bool' : 'float'
    }

    private static String wider(String a, String b) {
        a == 'double' || b == 'double' ? 'double' : 'float'
    }

    private static int asInt(Object v) {
        v instanceof Boolean ? ((Boolean) v ? 1 : 0) : ((Number) v).intValue()
    }

    static Object convert(Object v, String type) {
        if (v == null) return null
        if (v instanceof Boolean) v = ((Boolean) v) ? 1 : 0
        switch (type) {
            case 'int': return ((Number) v).intValue()
            case 'long': case 'timestamp': case 'instant': return ((Number) v).longValue()
            case 'double': return ((Number) v).doubleValue()
            case 'float': return ((Number) v).floatValue()
            default: return v
        }
    }
}
