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

    static LocalDateTime dateTime(long micros) {
        LocalDateTime.ofEpochSecond(Math.floorDiv(micros, SECOND), (int) Math.floorMod(micros, SECOND) * 1000, ZoneOffset.UTC)
    }

    static Lit literal(LocalDateTime t) {
        if (t.nano % 1000 != 0) throw new UnsupportedOperationException("TIMESTAMP '$t': finer than a microsecond")
        new Lit(micros(t), 'long')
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

    /** whether an expression's value is a TIMESTAMP, given its columns */
    static boolean isTimestamp(Expr e, Map<String, Field> schema) {
        switch (e) {
            case Col: def f = schema[((Col) e).name]; return f != null && DeviceColumn.isTimestamp(f.type)
            case Cast: return ((Cast) e).type == 'timestamp'
            case JoinValue: return ((JoinValue) e).table.column(((JoinValue) e).column).type == 'timestamp'
            case Case: def c = (Case) e; return c.values.any { isTimestamp(it, schema) } || (c.otherwise != null && isTimestamp(c.otherwise, schema))
        }
        false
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
        if (e == null || !(e.columns.any { def f = schema[it]; f != null && DeviceColumn.isTimestamp(f.type) } || unresolved(e) || Rewrites.hasJoin(e))) return e
        Rewrites.transform(e) { Expr n ->
            switch (n) {
                case DateFn:
                    def f = (DateFn) n
                    def args = f.args.collect { resolve(it, schema) }
                    boolean time = args.any { isTimestamp(it, schema) }
                    String fn = f.function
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
