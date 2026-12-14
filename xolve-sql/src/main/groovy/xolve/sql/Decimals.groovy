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
package xolve.sql

import groovy.transform.CompileStatic
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.sql.type.SqlTypeName
import xolve.expr.*
import xolve.sql.RexToXolve.Refused
import xolve.sql.RexToXolve.Typed

import java.math.RoundingMode

/**
 * Whole numbers with decimal constants, {@code cents * 0.01}: exactly, as SQL has it, where binary floating
 * point has no 0.01. A decimal is a 64-bit whole number of units of 10^-scale, the scale known before the
 * query runs, so {@code cents * 0.01} is cents itself, at scale 2, and adding or comparing is done at the
 * larger of two scales. {@link WholeNumbers} shows that none of it overflows, or the query is refused.
 * <p>
 * A quotient isn't a decimal (1 / 3.0), and is the nearest DOUBLE. So is whatever leaves the query.
 */
@CompileStatic
class Decimals {
    private static final int MOST = 18          // digits: 10^18 fits 64 bits

    /** whether a value is held exactly: a whole number, a decimal constant, or a decimal as above */
    static boolean exact(Typed t) { t.type in ['int', 'bigint', 'decimal'] || isNull(t) }

    private static boolean isNull(Typed t) { t.expr instanceof Lit && ((Lit) t.expr).value == null }

    /** a value as whole units of some scale: a constant at the smallest that holds it */
    private static Typed units(Typed t, Object where) {
        if (!exact(t)) throw new Refused("a ${t.type} in decimal arithmetic: $where")
        if (!(t.expr instanceof Lit)) return t.type == 'decimal' ? t : new Typed(RexToXolve.whole(t, where), 'decimal', 0)
        def v = constant(t)
        if (v == null) return new Typed(new Lit(null, 'long'), 'decimal', 0)
        v = v.stripTrailingZeros()
        if (v.scale() < 0) v = v.setScale(0)
        new Typed(unscaled(v, v.scale(), where), 'decimal', v.scale())
    }

    static BigDecimal constant(Typed t) {
        def v = ((Lit) t.expr).value
        v == null ? null : new BigDecimal(v.toString())
    }

    private static Lit unscaled(BigDecimal v, int scale, Object where) {
        def n = v.movePointRight(scale).toBigIntegerExact()
        if (n.bitLength() > 63) throw new Refused("$v in decimal arithmetic, which has ${MOST} digits here (CAST a column to DOUBLE for floating point): $where")
        WholeNumbers.whole(n.longValueExact())
    }

    /** its units at a scale no smaller than its own */
    private static Expr at(Typed t, int scale, Object where) {
        int by = scale - t.scale
        if (by == 0) return t.expr
        if (t.expr instanceof Lit) {
            def v = constant(t)
            return v == null ? t.expr : unscaled(v.movePointLeft(t.scale), scale, where)
        }
        new LongArith('*', t.expr, WholeNumbers.whole(power(by, where)))
    }

    private static long power(int n, Object where) {
        if (n > MOST) throw new Refused("$n decimal places, past the $MOST Xolve computes exactly (CAST a column to DOUBLE for floating point): $where")
        BigInteger.TEN.pow(n).longValueExact()
    }

    /** the nearest DOUBLE: both the units and the power of ten are exact in one, and the division rounds once (to 2^53 units) */
    static Expr toDouble(Typed t) {
        if (t.expr instanceof Lit && ((Lit) t.expr).type != 'long') return new Lit(((Lit) t.expr).value, 'double')
        over(t.expr, t.scale)
    }

    /** a column of units, as the DOUBLE it stands for */
    static Expr over(Expr units, int scale) {
        Expr n = new Cast(units, 'double')
        scale == 0 ? n : new Arith('/ieee', n, new Lit(BigDecimal.ONE.movePointRight(scale).doubleValue(), 'double'))
    }

    // ---- arithmetic

    static Typed arith(String op, Typed left, Typed right, Object where) {
        def a = units(left, where), b = units(right, where)
        if (op == '/ieee') return quotient(a, b, where)
        if (op == '*') {
            int scale = a.scale + b.scale
            power(scale, where)
            // by one unit (* 0.01) is only a change of scale
            def (Expr x, Expr y) = [a.expr, b.expr]
            return new Typed(one(y) ? x : one(x) ? y : new LongArith('*', x, y), 'decimal', scale)
        }
        int scale = Math.max(a.scale, b.scale)
        new Typed(new LongArith(op, at(a, scale, where), at(b, scale, where)), 'decimal', scale)
    }

    private static boolean one(Expr e) { e instanceof Lit && ((Lit) e).value != null && ((Lit) e).value.longValue() == 1L }

    /** NULL where a row divides by 0, as for whole numbers */
    private static Typed quotient(Typed a, Typed b, Object where) {
        int up = Math.max(0, b.scale - a.scale), down = Math.max(0, a.scale - b.scale)
        power(Math.max(up, down), where)
        BigDecimal top = BigDecimal.ONE.movePointRight(up), bottom = BigDecimal.ONE.movePointRight(down)
        Expr by = b.expr
        if (by instanceof Lit) {
            def v = constant(b)
            if (v == null) return new Typed(new Lit(null, 'double'), 'double')
            if (v.signum() == 0) throw new Refused("a division by 0: $where")
            // in lowest terms, so that cents / 100.0 rounds once
            bottom = bottom * v
            def gcd = new BigDecimal(top.toBigInteger().gcd(bottom.toBigInteger()))
            top = top.divide(gcd)
            bottom = bottom.divide(gcd)
            by = null
        }
        Expr n = times(new Cast(a.expr, 'double'), top)
        Expr d = by == null ? new Lit(bottom.doubleValue(), 'double') : times(new Cast(by, 'double'), bottom)
        new Typed(new Arith(by == null ? '/ieee' : '/', n, d), 'double')
    }

    private static Expr times(Expr e, BigDecimal by) { by == BigDecimal.ONE ? e : new Arith('*', e, new Lit(by.doubleValue(), 'double')) }

    static Typed negate(Typed t, Object where) {
        def a = units(t, where)
        new Typed(new LongArith('-', WholeNumbers.whole(0), a.expr), 'decimal', a.scale)
    }

    static Typed mod(Typed left, Typed right, Object where) {
        def a = units(left, where), b = units(right, where)
        if (b.expr instanceof Lit && constant(b) != null && constant(b).signum() == 0) throw new Refused("a division by 0: $where")
        int scale = Math.max(a.scale, b.scale)
        new Typed(WholeNumbers.mod(at(a, scale, where), at(b, scale, where)), 'decimal', scale)
    }

    static Typed abs(Typed t, Object where) {
        def a = units(t, where)
        new Typed(WholeNumbers.abs(a.expr), 'decimal', a.scale)
    }

    static Typed sign(Typed t, Object where) { new Typed(WholeNumbers.sign(units(t, where).expr), 'decimal', 0) }

    static Typed floor(Typed t, Object where) {
        def a = units(t, where)
        a.scale == 0 ? a : new Typed(new FloorDiv(a.expr, power(a.scale, where)), 'decimal', 0)
    }

    static Typed ceil(Typed t, Object where) { units(t, where).scale == 0 ? units(t, where) : negate(floor(negate(t, where), where), where) }

    /** ROUND or TRUNC to a number of places */
    static Typed places(String function, Typed t, int places, Object where) {
        def a = units(t, where)
        places >= a.scale ? a : new Typed(new Call(function, [a.expr, (Expr) WholeNumbers.whole(places - a.scale)], 'long'), 'decimal', a.scale)
    }

    static Typed choose(List<Expr> conditions, List<Typed> values, Typed otherwise, Object where) {
        def of = values.collect { units(it, where) }
        def last = otherwise == null ? null : units(otherwise, where)
        int scale = (of + (last == null ? [] : [last])).collect { it.scale }.max() as int
        new Typed(new Case(conditions, of.collect { at(it, scale, where) }, last == null ? null : at(last, scale, where)), 'decimal', scale)
    }

    // ---- CAST AS DECIMAL(p, s)

    /** rounded to the places of the type, half away from zero; NULL where that has more digits than the type */
    static Typed cast(Typed t, RelDataType from, RelDataType to, Object where) {
        int whole = to.precision - to.scale
        if (!exact(t)) {
            if (!(t.type in ['float', 'double'])) throw new Refused("CAST to $to: $where")
            Expr x = t.type == 'float' ? new Cast(t.expr, 'double') : t.expr
            x = new Call('round', [x, (Expr) new Lit(to.scale, 'double')], 'double')
            def most = new Lit(BigDecimal.ONE.movePointRight(whole), 'double'), least = new Lit(BigDecimal.ONE.movePointRight(whole).negate(), 'double')
            return new Typed(new Case([(Expr) new Logic('and', new Cmp('<', x, most), new Cmp('>', x, least))], [x], null), 'double')
        }
        if (t.expr instanceof Lit) {
            def v = constant(t)?.setScale(to.scale, RoundingMode.HALF_UP)
            return new Typed(new Lit(v == null || v.precision() - v.scale() > whole && v.signum() != 0 ? null : v, 'double'), 'decimal', 0)
        }
        def a = places('round', t, to.scale, where)
        int digits = digits(from) + (to.scale < units(t, where).scale ? 1 : 0)          // 9.99 rounds to 10.0
        if (digits <= whole || whole + a.scale > MOST) return a
        long most = power(whole + a.scale, where)
        new Typed(new Case([(Expr) new Logic('and', new Cmp('<', a.expr, WholeNumbers.whole(most)), new Cmp('>', a.expr, WholeNumbers.whole(-most)))], [a.expr], null), 'decimal', a.scale)
    }

    /** a DOUBLE that was cast to a DECIMAL type, as the units it is the nearest DOUBLE to */
    static Typed unitsOf(Typed t, RelDataType type, Object where) {
        if (type.precision > 15) throw new Refused("a floating-point number as a $type, more digits than a DOUBLE holds: $where")
        def units = new Arith('*', t.expr, new Lit(BigDecimal.ONE.movePointRight(type.scale).doubleValue(), 'double'))
        new Typed(new Cast(new Call('round', [(Expr) units, new Lit(0, 'double')], 'double'), 'long'), 'decimal', type.scale)
    }

    // ---- CAST AS INTEGER, and the other whole-number types

    private static final Map<SqlTypeName, BigInteger> LARGEST = [(SqlTypeName.TINYINT): 127G, (SqlTypeName.SMALLINT): 32767G, (SqlTypeName.INTEGER): 2147483647G, (SqlTypeName.BIGINT): BigInteger.valueOf(Long.MAX_VALUE)]

    /**
     * The nearest whole number, a half going away from zero: the standard leaves rounding or cutting to the
     * engine, and this is what most do, and what a CAST AS DECIMAL does. NULL if the type doesn't hold it.
     */
    static Typed whole(Typed t, RelDataType from, SqlTypeName to, Object where) {
        BigInteger most = LARGEST[to], least = -most - 1G
        String type = to == SqlTypeName.BIGINT ? 'bigint' : 'int'
        if (t.expr instanceof Lit) {
            def v = constant(t)?.setScale(0, RoundingMode.HALF_UP)?.toBigInteger()
            if (v == null || v > most || v < least) return new Typed(new Lit(null, 'int'), type)
            return new Typed(new Lit(v.longValueExact(), v.bitLength() < 32 ? 'int' : 'long'), type)
        }
        if (exact(t)) {
            def a = places('round', t, 0, where)
            Expr whole = a.scale == 0 ? a.expr : new FloorDiv(a.expr, power(a.scale, where))
            boolean fits = from.sqlTypeName in LARGEST && LARGEST[from.sqlTypeName] <= most || to == SqlTypeName.BIGINT
            return new Typed(fits ? whole : within(whole, WholeNumbers.whole(least.longValueExact()), WholeNumbers.whole(most.longValueExact()), '<=', whole, most), type)
        }
        if (!(t.type in ['float', 'double'])) throw new Refused("CAST to an integer from ${t.type}: $where")
        Expr r = new Call('round', [t.type == 'float' ? (Expr) new Cast(t.expr, 'double') : t.expr, new Lit(0, 'double')], 'double')
        // 2^63 - 1 isn't a double: below 2^63, then. NaN is in no range
        new Typed(within(r, new Lit(least, 'double'), new Lit(most + 1G, 'double'), '<', new Cast(r, 'long'), most), type)
    }

    private static Expr within(Expr x, Lit least, Lit end, String op, Expr value, BigInteger most) {
        // what is in the range is itself after this division, whose remainder says to WholeNumbers how large it can be
        if (most.bitLength() < 63) value = WholeNumbers.mod(value, WholeNumbers.whole(most.longValueExact() + 2L))
        new Case([(Expr) new Logic('and', new Cmp('>=', x, least), new Cmp(op, x, end))], [value], null)
    }

    /** the most digits a type has before the point */
    private static int digits(RelDataType t) {
        switch (t.sqlTypeName) {
            case SqlTypeName.TINYINT: return 3
            case SqlTypeName.SMALLINT: return 5
            case SqlTypeName.INTEGER: return 10
            case SqlTypeName.DECIMAL: return t.precision - t.scale
        }
        Integer.MAX_VALUE - 1
    }

    // ---- comparing

    /**
     * Two exact values compared exactly. A constant goes to the other's scale rather than the other way, which
     * can't overflow: if it has more places than that, {@code x < 2.5} is {@code x <= 2} of whole numbers.
     */
    static Expr compare(String op, Typed left, Typed right, Object where) {
        if (left.expr instanceof Lit && !(right.expr instanceof Lit)) return compare(RexToXolve.FLIP[op], right, left, where)
        def a = units(left, where)
        if (!(right.expr instanceof Lit) || constant(right) == null || a.expr instanceof Lit) {
            def b = units(right, where)
            int scale = Math.max(a.scale, b.scale)
            return new Cmp(op, at(a, scale, where), at(b, scale, where))
        }
        BigDecimal v = constant(right).movePointRight(a.scale), down = v.setScale(0, RoundingMode.FLOOR)
        boolean whole = v.compareTo(down) == 0
        // past either end of 64 bits, every value is on the same side
        if (down < Long.MIN_VALUE) return op in ['==', '!='] ? same(op, a.expr) : new Cmp(op in ['>', '>='] ? '>=' : '<', a.expr, WholeNumbers.whole(Long.MIN_VALUE))
        if (down > Long.MAX_VALUE) { down = BigDecimal.valueOf(Long.MAX_VALUE); whole = false }
        if (!whole) {
            if (op in ['==', '!=']) return same(op, a.expr)
            op = op in ['>', '>='] ? '>' : '<='
        }
        new Cmp(op, a.expr, WholeNumbers.whole(down.longValueExact()))
    }

    /** what == and != are with a constant no value can be: FALSE and TRUE, or NULL of a NULL */
    private static Expr same(String op, Expr e) { new Cmp(op == '==' ? '!=' : '==', e, e) }
}
