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
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xolve.memory.DeviceColumn

/**
 * Whole-number arithmetic that can't overflow: {@link LongArith} and the functions below compute in 64 bits,
 * and wrap round past them without a word. So before a query runs, each is shown to fit, whatever the rows
 * hold: from the columns' types, or if that isn't enough, from their largest values by the files' statistics.
 * One that might not fit is refused.
 */
@CompileStatic
class WholeNumbers {
    /** an expression that could pass what 64 bits hold */
    @CompileStatic
    static class TooLarge extends UnsupportedOperationException {
        TooLarge(String message) { super(message) }
    }

    /** below 2^63 by more than the rounding of a few double operations */
    private static final double LIMIT = 9.2e18d
    private static final double INT = 2147483648d
    // years to 9999 and more, in days and in microseconds
    private static final double DATE = 4e6d, TIMESTAMP = 4e17d

    // ---- making them

    /** a / b towards zero, as SQL divides integers; NULL where b is 0 */
    static Expr quotient(Expr a, Expr b) { unlessZero(b, new Call('quotient', [a, b], 'long')) }

    /** what is left of a, with its sign; NULL where b is 0 */
    static Expr mod(Expr a, Expr b) { unlessZero(b, new Call('mod', [a, b], 'long')) }

    private static Expr unlessZero(Expr b, Expr value) {
        b instanceof Lit ? value : new Case([(Expr) new Cmp('!=', b, zero())], [value], null)
    }

    static Expr abs(Expr a) { new Case([(Expr) new Cmp('<', a, zero()), new Cmp('>=', a, zero())], [(Expr) new LongArith('-', zero(), a), a], null) }

    static Expr sign(Expr a) {
        new Case([(Expr) new Cmp('>', a, zero()), new Cmp('<', a, zero()), new Cmp('==', a, zero())], [(Expr) whole(1), whole(-1), whole(0)], null)
    }

    static Lit whole(long v) { new Lit(v, 'long') }

    private static Lit zero() { whole(0) }

    // ---- comparing BIGINTs

    /**
     * The DSL's numbers are FLOATs, and one compared with a BIGINT column would round both: {@code a == 9007199254740993}
     * would be TRUE for its neighbours too. So a whole one becomes a whole number here, once the columns are known, and
     * a BIGINT compared with anything in floating point is an error. (SQL says with a CAST which it means.)
     */
    static Expr resolve(Expr e, Map<String, Field> fields) {
        if (e == null || !e.columns.any { fields[it] != null && isBigint(fields[it]) }) return e
        Rewrites.transform(e) { Expr n ->
            if (!(n instanceof Cmp)) return null
            def c = (Cmp) n
            boolean l = bigint(c.left, fields), r = bigint(c.right, fields)
            if (l == r) return null
            def other = l ? c.right : c.left
            BigDecimal v = constant(other)
            if (v != null) {
                if (v.stripTrailingZeros().scale() > 0 || v.abs() > Long.MAX_VALUE) throw new UnsupportedOperationException("$n: a BIGINT is compared with whole numbers in 64 bits")
                other = whole(v.longValueExact())
            } else if (floating(other, fields)) {
                throw new UnsupportedOperationException("$n: a BIGINT compared with a floating-point number, which would round it")
            }
            l ? new Cmp(c.op, c.left, other, c.totalOrder) : new Cmp(c.op, other, c.right, c.totalOrder)
        }
    }

    private static boolean bigint(Expr e, Map<String, Field> fields) { e instanceof Col && fields[((Col) e).name] != null && isBigint(fields[((Col) e).name]) }

    /** a number as it was written, or minus one (which is 0 - it); null if it isn't a constant, or is NULL or a whole number already */
    private static BigDecimal constant(Expr e) {
        if (e instanceof Lit) {
            def l = (Lit) e
            return l.value == null || l.type in ['int', 'long'] ? null : new BigDecimal(l.value.toString())
        }
        if (!(e instanceof Arith) || ((Arith) e).op != '-' || !(((Arith) e).left instanceof Lit) || !(((Arith) e).right instanceof Lit)) return null
        BigDecimal zero = constant(((Arith) e).left), v = constant(((Arith) e).right)
        zero == null || v == null || zero.signum() != 0 ? null : v.negate()
    }

    private static boolean floating(Expr e, Map<String, Field> fields) {
        switch (e) {
            case Col: def f = fields[((Col) e).name]; return f != null && (DeviceColumn.isFloat4(f.type) || DeviceColumn.isFloat8(f.type))
            case Arith: return true
            case Call: return ((Call) e).type != 'long'
            case Cast: return ((Cast) e).type in ['float', 'double']
            case Case: def c = (Case) e; return c.values.any { floating(it, fields) } || (c.otherwise != null && floating(c.otherwise, fields))
            case JoinValue: return ((JoinValue) e).table.column(((JoinValue) e).column).type in ['float', 'double']
        }
        false
    }

    // ---- checking them

    /** how far from 0 each column's values can be, by its type alone; only whole numbers, dates and times are in it */
    static Map<String, Double> byType(Map<String, Field> fields) {
        Map<String, Double> most = [:]
        fields.each { String name, Field f ->
            if (DeviceColumn.isInt32(f.type)) most[name] = INT
            else if (DeviceColumn.isDate32(f.type)) most[name] = DATE
            else if (DeviceColumn.isTime(f.type)) most[name] = TIMESTAMP
            else if (isBigint(f)) most[name] = DeviceColumn.largest(f)
        }
        most
    }

    static boolean isBigint(Field f) { f.type instanceof ArrowType.Int && ((ArrowType.Int) f.type).bitWidth == 64 }

    /**
     * Refuses an expression that could overflow, or that computes with a BIGINT column in floating point
     * without a CAST that says so (the DSL's arithmetic is in float, which holds whole numbers to 2^24).
     */
    static void check(Expr e, Map<String, Field> fields, Map<String, Double> most) {
        Rewrites.transform(resolve(e, fields)) { Expr n ->
            if (n instanceof LongArith || (n instanceof Call && ((Call) n).type == 'long')) bound(n, most)
            else if (n instanceof Arith) [((Arith) n).left, ((Arith) n).right].each { bare(it, n, fields) }
            else if (n instanceof Call) ((Call) n).args.each { bare(it, n, fields) }
            null
        }
    }

    private static void bare(Expr operand, Expr in, Map<String, Field> fields) {
        if (!(operand instanceof Col)) return
        def f = fields[((Col) operand).name]
        if (f != null && isBigint(f)) throw new UnsupportedOperationException("$in: '${f.name}' is a BIGINT, and this is floating point, which would round it (SQL computes with it exactly)")
    }

    /** how far from 0 the value can be; infinite if nothing says */
    private static double bound(Expr e, Map<String, Double> most) {
        switch (e) {
            case Col: return most.getOrDefault(((Col) e).name, Double.POSITIVE_INFINITY)
            case Lit: return ((Lit) e).value == null ? 0d : Math.abs(((Lit) e).value.doubleValue())
            case LongArith:
                def a = (LongArith) e
                double l = bound(a.left, most), r = bound(a.right, most), v = a.op == '*' ? (l == 0d || r == 0d ? 0d : l * r) : l + r
                if (!(v <= LIMIT)) throw new TooLarge("$e could overflow 64 bits")
                return v
            case Cast:
                def c = (Cast) e
                double v = bound(c.operand, most)
                return c.type == 'int' ? Math.min(v, INT) : v          // what fits an INTEGER is made one
            case FloorDiv: return bound(((FloorDiv) e).operand, most) / Math.abs((double) ((FloorDiv) e).by) + 1d
            case ClockOffset: return 18d * TimeFn.HOUR
            case DateFn:
                def f = (DateFn) e
                if (f.function in ['year', 'isoyear']) return 40_000d
                double dates = 0d
                f.args.each { dates += bound(it, most) }
                // a day count moved, or the difference of two, in its days at most; other parts are small
                return f.function.startsWith('trunc_') || f.function.startsWith('add_') || f.function.startsWith('diff_') ? dates + Math.abs((double) f.amount) * 31d + 400d : 400d
            case Call:
                def c = (Call) e
                if (c.type != 'long') return Double.POSITIVE_INFINITY
                def args = c.args.collect { Expr x -> bound(x, most) }
                // a round can go up by as much as the unit it rounds to
                double v = c.function == 'mod' ? Math.min(args[0], args[1]) : c.function == 'round' ? args[0] + Math.pow(10d, args[1]) : args[0]
                if (!(v <= LIMIT)) throw new TooLarge("$e could overflow 64 bits")
                return v
            case Case:
                def c = (Case) e
                double v = c.otherwise == null ? 0d : bound(c.otherwise, most)
                c.values.each { v = Math.max(v, bound(it, most)) }
                return v
            case JoinValue:
                def column = ((JoinValue) e).table.column(((JoinValue) e).column)
                return column.type == 'int' ? INT : column.type in ['timestamp', 'instant'] ? TIMESTAMP : column.type == 'bigint' ? column.largest : Double.POSITIVE_INFINITY
        }
        Double.POSITIVE_INFINITY
    }
}
