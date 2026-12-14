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

import java.time.LocalDate

/**
 * A filter on a function of a date, as one on the date: {@code year(d) == 2022} is
 * {@code d >= 2022-01-01 && d < 2023-01-01}. Files, partitions and row groups keep the smallest and
 * largest value of a column, not of a function of it, so this is what lets them be skipped. It is for
 * pruning; the filter itself still runs as it was written.
 * <p>
 * It isn't a table of cases. A function that never goes down as the date goes up (the year, the start
 * of the month, the date of a timestamp, so many days later) reaches each value at one point, which a
 * binary search finds. Functions that do go down (the month, the hour) are left as they are.
 */
@CompileStatic
class Ranges {
    // dates far outside the years people use, and well inside what java.time and 64-bit microseconds hold
    private static final long LEAST = LocalDate.of(-9999, 1, 1).toEpochDay(), MOST = LocalDate.of(29999, 12, 31).toEpochDay()

    /** the filter with every such comparison written as a range of its column; the same rows make it TRUE, FALSE and NULL */
    static Expr of(Expr filter) {
        filter == null ? null : Rewrites.transform(filter) { Expr e -> e instanceof Cmp ? range((Cmp) e) : null }
    }

    /**
     * A filter as files and row groups are pruned by it: constants worked out, then ranges. A filter that
     * comes straight from the DSL needs the names of the TIMESTAMP columns too (TimeFn.resolve).
     */
    static Expr pruning(Expr filter, Collection<String> timestamps = []) {
        if (filter == null) return null
        def known = timestamps ? TimeFn.resolve(filter, timestamps.collectEntries { [it, xolve.memory.DeviceColumn.timestamp(it)] }) : filter
        Simplifier.simplify(of(Simplifier.simplify(known)))
    }

    /** null: leave it as it is */
    private static Expr range(Cmp c) {
        Expr f = c.left, value = Simplifier.simplify(c.right)
        String op = c.op
        if (!(value instanceof Lit)) { f = c.right; value = Simplifier.simplify(c.left); op = flip(op) }
        if (!(value instanceof Lit) || f instanceof Col || f instanceof Lit) return null
        Long v = whole((Lit) value)
        // a function of the date and time a zone's clock shows: as one of a column that holds that, for now
        ClockOffset clock = v == null || f.columns.size() != 1 ? null : clock(f)
        def shown = clock == null ? f : shown(f, clock)
        String type = v == null || shown == null ? null : clock != null && shown instanceof Col ? 'long' : columnType(shown)
        if (type == null) return null
        def col = new Col(f.columns.first())
        f = shown
        Closure<Expr> from = { long at -> clock != null ? clock.table.from(col, at) : (Expr) new Cmp('>=', col, new Lit(type == 'int' ? (Number) (int) at : (Number) at, type)) }
        Closure<Expr> before = { long at -> clock != null ? clock.table.before(col, at) : (Expr) new Cmp('<', col, new Lit(type == 'int' ? (Number) (int) at : (Number) at, type)) }
        // the first day (or microsecond) at which the function reaches v, and the first at which it passes it
        Long reaches = op in ['>', '<='] ? null : first(f, col.name, type, v)
        Long passes = op in ['>=', '<'] ? null : v == Long.MAX_VALUE ? null : first(f, col.name, type, v + 1)
        switch (op) {
            case '>=': return reaches == null ? null : from(reaches)
            case '<': return reaches == null ? null : before(reaches)
            case '>': return passes == null ? null : from(passes)
            case '<=': return passes == null ? null : before(passes)
            case '==': return reaches == null || passes == null ? null : new Logic('and', from(reaches), before(passes))
            case '!=': return reaches == null || passes == null ? null : new Logic('or', before(reaches), from(passes))
        }
        null
    }

    /** the one place e turns its column, a moment, into a date and time; null if there is none */
    private static ClockOffset clock(Expr e) {
        Set<ClockOffset> found = new HashSet<>()
        Rewrites.transform(e) { Expr n -> if (n instanceof ClockOffset) found << (ClockOffset) n; null }
        found.size() == 1 && found[0].operand instanceof Col && !found[0].local ? found[0] : null
    }

    /** e over that date and time, under the column's name; null if it reads the moment otherwise too */
    private static Expr shown(Expr e, ClockOffset clock) {
        def local = new LongArith('+', clock.operand, clock), name = ((Col) clock.operand).name, other = new Col(name + '#')
        def over = Rewrites.transform(e) { Expr n -> n == local ? other : null }
        over.columns == ([other.name] as Set) ? Rewrites.substitute(over, [(other.name): (Expr) new Col(name)]) : null
    }

    /** a literal the kernels compare exactly with a whole number, or null */
    private static Long whole(Lit l) {
        if (l.value == null) return null
        if (l.type in ['int', 'long']) return l.value.longValue()
        double d = l.inDouble()
        d == Math.rint(d) && Math.abs(d) < (1 << 24) ? (Long) (long) d : null
    }

    /**
     * 'int' (a DATE) or 'long' (a TIMESTAMP) if e is made of one column by steps none of which ever goes
     * down; null if not, or if its column could be something else. Each step has one operand that isn't
     * constant, which is also what makes the column appear once.
     */
    private static String columnType(Expr e) {
        switch (e) {
            case DateFn:
                def f = (DateFn) e
                boolean rises = f.function in ['year', 'isoyear', 'add_days', 'add_months'] || f.function.startsWith('trunc_')
                if (rises && f.args.size() == 1) return under(f.args[0], 'int')
                return f.function.startsWith('diff_') && f.args[0] instanceof Lit ? under(f.args[1], 'int') : null
            case FloorDiv:
                return ((FloorDiv) e).by > 0 ? under(((FloorDiv) e).operand, 'long') : null
            case LongArith:
                def a = (LongArith) e
                if (a.op == '+' && a.left instanceof Lit) return under(a.right, 'long')
                if (!(a.right instanceof Lit) || ((Lit) a.right).value == null) return null
                return a.op != '*' || ((Lit) a.right).value.longValue() > 0 ? under(a.left, 'long') : null
            case Cast:
                def c = (Cast) e
                // a DATE as its 64-bit day count; a timestamp's marker; a whole number worked out of a timestamp
                return c.type == 'long' ? under(c.operand, 'int') : c.type in ['timestamp', 'instant'] ? under(c.operand, 'long') :
                        c.type == 'int' && !(c.operand instanceof Col) ? columnType(c.operand) : null
        }
        null
    }

    private static String under(Expr operand, String type) { operand instanceof Col ? type : columnType(operand) }

    /** the first value of the column at which f is v or more; null if there is none between the years above, or it may be before them */
    private static Long first(Expr f, String column, String type, long v) {
        long day = type == 'int' ? 1L : TimeFn.DAY
        long lo = LEAST * day, hi = MOST * day
        Long at = value(f, column, type, lo), end = value(f, column, type, hi)
        if (at == null || end == null || at >= v || end < v) return null
        while (hi - lo > 1) {                       // f(lo) < v <= f(hi)
            long mid = lo + ((hi - lo) >> 1)
            at = value(f, column, type, mid)
            if (at == null) return null
            if (at >= v) hi = mid else lo = mid
        }
        hi
    }

    /** f of one value of its column, as constants are worked out everywhere; null if it can't be */
    private static Long value(Expr f, String column, String type, long at) {
        try {
            def r = Simplifier.simplify(Rewrites.substitute(f, [(column): (Expr) new Lit(type == 'int' ? (Number) (int) at : (Number) at, type)]))
            r instanceof Lit && ((Lit) r).value != null && ((Lit) r).type in ['int', 'long'] ? (Long) ((Lit) r).value.longValue() : null
        } catch (ArithmeticException | java.time.DateTimeException | UnsupportedOperationException ignored) {
            null
        }
    }

    private static String flip(String op) {
        switch (op) {
            case '>': return '<'
            case '>=': return '<='
            case '<': return '>'
            case '<=': return '>='
            default: return op
        }
    }
}
