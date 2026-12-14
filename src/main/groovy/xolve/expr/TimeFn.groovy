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
import org.apache.arrow.vector.types.pojo.Field
import xolve.memory.DeviceColumn

import java.time.LocalDateTime
import java.time.ZoneOffset

/**
 * Arithmetic on TIMESTAMPs: microseconds since 1970-01-01 00:00:00, 64-bit whole numbers to the
 * kernels, with no time zone. All of it is made of a division by a constant that rounds down
 * ({@link FloorDiv}), 64-bit {@link LongArith}, and the date functions ({@link DateFn}) of the day the
 * timestamp is in. An expression whose value is a TIMESTAMP ends in a Cast to 'timestamp', which is how
 * its type is known.
 */
@CompileStatic
class TimeFn {
    static final long SECOND = 1_000_000L, MINUTE = 60 * SECOND, HOUR = 60 * MINUTE, DAY = 24 * HOUR
    static final Map<String, Long> LENGTHS = [second: SECOND, minute: MINUTE, hour: HOUR, day: DAY, week: 7 * DAY]
    /** the parts a TIMESTAMP has and a DATE hasn't: whole numbers, the second without its fraction */
    static final List<String> TIME_PARTS = ['hour', 'minute', 'second']

    static long micros(LocalDateTime t) {
        Math.addExact(Math.multiplyExact(t.toEpochSecond(ZoneOffset.UTC), SECOND), t.nano.intdiv(1000) as long)
    }

    static long micros(java.time.Instant t) {
        Math.addExact(Math.multiplyExact(t.epochSecond, SECOND), t.nano.intdiv(1000) as long)
    }

    static LocalDateTime dateTime(long micros) {
        LocalDateTime.ofEpochSecond(Math.floorDiv(micros, SECOND), (int) Math.floorMod(micros, SECOND) * 1000, ZoneOffset.UTC)
    }

    static Lit literal(LocalDateTime t) {
        if (t.nano % 1000 != 0) throw new UnsupportedOperationException("TIMESTAMP '$t': finer than a microsecond")
        new Lit(micros(t), 'long')
    }

    // ---- TIMESTAMP WITH TIME ZONE: a moment, counted from 1970-01-01 00:00:00 UTC, whose date and time depend on the zone it is shown in

    private static Expr instant(Expr micros) { new Cast(micros, 'instant') }

    static Lit literal(java.time.Instant t) {
        if (t.nano % 1000 != 0) throw new UnsupportedOperationException("TIMESTAMP '$t': finer than a microsecond")
        new Lit(micros(t), 'long')
    }

    /** a moment, so typed */
    static Expr instantOf(java.time.Instant t) { instant(literal(t)) }

    /** the date and time a zone's clock shows at a moment: a TIMESTAMP */
    static Expr local(Expr moment, String zone) { timestamp(new LongArith('+', moment, offset(moment, zone, false))) }

    /** the moment a zone's clock shows a date and time: the first, if it does twice; as much later, if it skips it */
    static Expr moment(Expr local, String zone) { instant(new LongArith('-', local, offset(local, zone, true))) }

    private static Expr offset(Expr e, String zone, boolean local) {
        def t = ZoneTable.of(zone)
        t.fixed ? (Expr) new Lit(t.offsets[0], 'long') : new ClockOffset(e, t.zone, local)
    }

    /** the same, but of two moments the one with the offset of another, worked out from it: 01:30 the second time is in the second hour that starts at 01:00 */
    private static Expr momentLike(Expr local, Expr other, String zone) {
        if (ZoneTable.of(zone).fixed) return moment(local, zone)
        def was = offset(other, zone, false)
        def same = new LongArith('-', local, was)
        def right = new Cmp('==', offset(same, zone, false), was)
        instant(new Case([(Expr) right, new Not(right)], [(Expr) same, new LongArith('-', local, offset(local, zone, true))], null))
    }

    /** as {@link #trunc}, by the zone's clock: a day starts when the clock first shows its midnight */
    static Expr truncMoment(String unit, Expr moment, String zone) {
        def start = trunc(unit, local(moment, zone))
        unit in TIME_PARTS ? momentLike(start, moment, zone) : TimeFn.moment(start, zone)
    }

    /** the same, but a day too starts at the midnight with the moment's own offset, as Spark's and java.time's do */
    static Expr truncMomentLike(String unit, Expr moment, String zone) { momentLike(trunc(unit, local(moment, zone)), moment, zone) }

    /** as {@link #add}: hours and shorter units are so much later; days and longer ones move the date, and keep the time the clock shows */
    static Expr addMoment(String unit, long n, Expr moment, String zone) {
        if (unit in TIME_PARTS) return instant(new LongArith('+', moment, new Lit(Math.multiplyExact(LENGTHS[unit], n), 'long')))
        momentLike(add(unit, n, local(moment, zone)), moment, zone)
    }

    static Expr addMicrosTo(long n, Expr moment) { instant(new LongArith('+', moment, new Lit(n, 'long'))) }

    /** as {@link #diff}: the days, months... by the zone's calendar, and hours as they pass */
    static Expr diffMoments(String unit, Expr from, Expr to, String zone) {
        if (!(unit in TIME_PARTS)) return diff(unit, local(from, zone), local(to, zone))
        new FloorDiv(new LongArith('-', truncMoment(unit, to, zone), truncMoment(unit, from, zone)), LENGTHS[unit])
    }

    /** the day a timestamp is in, as a DATE */
    static Expr date(Expr ts) { new Cast(new FloorDiv(ts, DAY), 'int') }

    /** a DATE's midnight */
    static Expr ofDate(Expr day) { timestamp(new LongArith('*', new Cast(day, 'long'), new Lit(DAY, 'long'))) }

    private static Expr timestamp(Expr micros) { new Cast(micros, 'timestamp') }

    /** a part of the date, or hour, minute or second */
    static Expr part(String part, Expr ts) {
        switch (part) {
            case 'hour': return within(ts, HOUR, DAY)
            case 'minute': return within(ts, MINUTE, HOUR)
            case 'second': return within(ts, SECOND, MINUTE)
        }
        if (!(part in DateFn.PARTS)) throw new UnsupportedOperationException("date part $part; there are ${(DateFn.PARTS + TIME_PARTS).join(', ')}")
        DateFn.part(part, date(ts))
    }

    /** how many whole units have passed since the start of the larger one */
    private static Expr within(Expr ts, long unit, long larger) {
        new Cast(new LongArith('-', new FloorDiv(ts, unit), new LongArith('*', new FloorDiv(ts, larger), new Lit(larger.intdiv(unit) as long, 'long'))), 'int')
    }

    /** the start of the timestamp's second, minute, hour, day, week (its Monday), month, quarter or year */
    static Expr trunc(String unit, Expr ts) {
        if (unit in ['second', 'minute', 'hour', 'day']) {
            long n = LENGTHS[unit]
            return timestamp(new LongArith('*', new FloorDiv(ts, n), new Lit(n, 'long')))
        }
        if (!(unit in DateFn.UNITS)) throw new UnsupportedOperationException("a TIMESTAMP truncated to $unit; there are ${(DateFn.UNITS + TIME_PARTS).join(', ')}")
        ofDate(DateFn.trunc(unit, date(ts)))
    }

    /** so many units on; months, quarters and years keep the time of day, and give a shorter month its last day */
    static Expr add(String unit, long n, Expr ts) {
        Long length = LENGTHS[unit]
        if (length != null) return addMicros(Math.multiplyExact(length, n), ts)
        if (!(unit in DateFn.UNITS)) throw new UnsupportedOperationException("a number of ${unit}s added to a TIMESTAMP; there are ${(DateFn.UNITS + TIME_PARTS).join(', ')}")
        def day = date(ts)
        timestamp(new LongArith('+', ofDate(DateFn.add(unit, Math.toIntExact(n), day)), new LongArith('-', ts, ofDate(day))))
    }

    static Expr addMicros(long n, Expr ts) { timestamp(new LongArith('+', ts, new Lit(n, 'long'))) }

    /** how many boundaries of the unit lie from the first timestamp to the second */
    static Expr diff(String unit, Expr from, Expr to) {
        if (unit in TIME_PARTS) {
            long n = LENGTHS[unit]
            return new LongArith('-', new FloorDiv(to, n), new FloorDiv(from, n))
        }
        if (!(unit in DateFn.UNITS)) throw new UnsupportedOperationException("${unit}s between TIMESTAMPs; there are ${(DateFn.UNITS + TIME_PARTS).join(', ')}")
        DateFn.diff(unit, date(from), date(to))
    }

    /** whether an expression's value is a TIMESTAMP, with a time zone or without, given its columns */
    static boolean isTimestamp(Expr e, Map<String, Field> schema) { typeOf(e, schema) != null }

    /** 'timestamp', or 'instant' for one with a time zone, or null */
    static String typeOf(Expr e, Map<String, Field> schema) {
        String type = null
        switch (e) {
            case Col: def f = schema[((Col) e).name]; return f == null ? null : DeviceColumn.isTimestamp(f.type) ? 'timestamp' : DeviceColumn.isInstant(f.type) ? 'instant' : null
            case Cast: type = ((Cast) e).type; break
            case JoinValue: type = ((JoinValue) e).table.column(((JoinValue) e).column).type; break
            case Case: def c = (Case) e; return c.values.findResult { typeOf(it, schema) } ?: c.otherwise == null ? null : typeOf(c.otherwise, schema)
        }
        type in ['timestamp', 'instant'] ? type : null
    }

    private static final Map<String, Double> MOST = [quarter: 4d, month: 12d, day: 31d, dayofyear: 366d, isodow: 7d, week: 53d, hour: 23d, minute: 59d, second: 59d]

    /** the largest a part of a date or time can be, or null if it isn't one, or has no such limit */
    static Double most(Expr e) {
        if (e instanceof DateFn) return MOST[((DateFn) e).function]
        // hour, minute and second of a timestamp, as {@link #within} makes them
        if (!(e instanceof Cast) || !(((Cast) e).operand instanceof LongArith)) return null
        def a = (LongArith) ((Cast) e).operand
        a.op == '-' && a.left instanceof FloorDiv && a.right instanceof LongArith && ((LongArith) a.right).left instanceof FloorDiv &&
                ((LongArith) a.right).right instanceof Lit && ((LongArith) a.right).op == '*' ? ((Lit) ((LongArith) a.right).right).value.doubleValue() - 1 : null
    }

    /** a whole number worked out of a timestamp (an hour, say): exact, and an INT when it leaves a kernel */
    static boolean isWhole(Expr e) { e instanceof Cast && ((Cast) e).type == 'int' && ((Cast) e).operand instanceof LongArith || e instanceof Cast && ((Cast) e).type == 'int' && ((Cast) e).operand instanceof FloorDiv }

    /**
     * The DSL doesn't know its columns' types: {@code year(at)}, {@code trunc(at, 'month')} are the DATE
     * functions until the columns are known, here. Those of a timestamp become arithmetic on it. A
     * timestamp in ordinary arithmetic, or compared with a number, is an error rather than a sum of
     * microseconds.
     */
    static Expr resolve(Expr e, Map<String, Field> schema) {
        if (e == null || !(e.columns.any { def f = schema[it]; f != null && DeviceColumn.isTime(f.type) } || unresolved(e) || Rewrites.hasJoin(e))) return e
        Rewrites.transform(e) { Expr n ->
            switch (n) {
                case DateFn:
                    def f = (DateFn) n
                    def args = f.args.collect { resolve(it, schema) }
                    boolean time = args.any { isTimestamp(it, schema) }
                    String fn = f.function
                    if (args.any { typeOf(it, schema) == 'instant' }) throw new IllegalArgumentException("$f: of a TIMESTAMP WITH TIME ZONE, whose date and time depend on the zone; Xolve SQL has the session's")
                    if (!time) {
                        if (fn == 'trunc_day') return args[0]
                        if (fn in TIME_PARTS || (fn.startsWith('trunc_') && fn.substring(6) in TIME_PARTS)) throw new IllegalArgumentException("$f: a DATE has no time of day")
                        return f.over(args)
                    }
                    if (fn.startsWith('trunc_')) return trunc(fn.substring(6), args[0])
                    if (fn == 'add_days') return add('day', f.amount, args[0])
                    if (fn == 'add_months') return add('month', f.amount, args[0])
                    if (fn.startsWith('diff_')) return diff(fn.substring(5), asTimestamp(args[0], schema), asTimestamp(args[1], schema))
                    return part(fn, args[0])
                case Cmp:
                    def c = (Cmp) n
                    def l = resolve(c.left, schema), r = resolve(c.right, schema)
                    String lt = typeOf(l, schema), rt = typeOf(r, schema)
                    if ('instant' in [lt, rt]) {
                        def nothing = { Expr x -> x instanceof Lit && ((Lit) x).value == null }
                        if (nothing(l) || nothing(r)) return new Cmp(c.op, nothing(l) ? new Lit(null, 'long') : l, nothing(r) ? new Lit(null, 'long') : r, c.totalOrder)
                        if (lt != rt) throw new IllegalArgumentException("$n: a TIMESTAMP WITH TIME ZONE is compared with another, as instant('2026-01-31T10:30:00Z')")
                        return new Cmp(c.op, l, r, c.totalOrder)
                    }
                    if (isTimestamp(l, schema) != isTimestamp(r, schema)) {
                        def other = isTimestamp(l, schema) ? r : l
                        boolean fits = other instanceof LongArith || (other instanceof Lit && (((Lit) other).value == null || ((Lit) other).type == 'long'))
                        if (!fits) throw new IllegalArgumentException("$n: a TIMESTAMP is compared with another, as timestamp('2026-01-31 10:30:00')")
                        if (other instanceof Lit && ((Lit) other).value == null) return new Cmp(c.op, isTimestamp(l, schema) ? l : new Lit(null, 'long'), isTimestamp(l, schema) ? new Lit(null, 'long') : r, c.totalOrder)
                    }
                    return new Cmp(c.op, l, r, c.totalOrder)
                case Arith:
                    [((Arith) n).left, ((Arith) n).right].each { if (isTimestamp(it, schema)) throw new IllegalArgumentException("$n: arithmetic on a TIMESTAMP") }
                    return null
                case Call:
                    ((Call) n).args.each { if (isTimestamp(it, schema)) throw new IllegalArgumentException("$n: arithmetic on a TIMESTAMP") }
                    return null
            }
            null
        }
    }

    private static Expr asTimestamp(Expr e, Map<String, Field> schema) { isTimestamp(e, schema) || (e instanceof Lit && ((Lit) e).type == 'long') ? e : ofDate(e) }

    /** whether a function only a timestamp has is still to be resolved (and will be refused, over a DATE) */
    private static boolean unresolved(Expr e) {
        boolean found = false
        Rewrites.transform(e) { Expr n ->
            if (n instanceof DateFn && (((DateFn) n).function in TIME_PARTS || ((DateFn) n).function in ['trunc_day', 'trunc_hour', 'trunc_minute', 'trunc_second'])) found = true
            null
        }
        found
    }
}
