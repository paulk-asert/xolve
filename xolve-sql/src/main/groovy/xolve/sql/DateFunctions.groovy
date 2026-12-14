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
import org.apache.calcite.avatica.util.TimeUnitRange
import org.apache.calcite.rex.RexCall
import org.apache.calcite.rex.RexLiteral
import org.apache.calcite.rex.RexNode
import org.apache.calcite.sql.SqlFunction
import org.apache.calcite.sql.SqlFunctionCategory
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.SqlOperatorTable
import org.apache.calcite.sql.type.OperandTypes
import org.apache.calcite.sql.type.ReturnTypes
import org.apache.calcite.sql.type.SqlTypeFamily
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.calcite.sql.util.SqlOperatorTables
import xolve.expr.DateFn
import xolve.expr.Expr
import xolve.expr.Lit
import xolve.expr.TimeFn

/**
 * Dates and times in SQL. The standard's: {@code EXTRACT(YEAR FROM d)}, {@code YEAR(d)} and the like,
 * {@code HOUR}, {@code MINUTE} and {@code SECOND} (whole, as Calcite types it) of a TIMESTAMP, {@code d +
 * INTERVAL '1' MONTH}; and {@code FLOOR(d TO MONTH)}. {@code EXTRACT(WEEK FROM d)} and {@code ISOYEAR}, which
 * aren't the standard's, are as ISO 8601 and Calcite number weeks. And three functions engines have under
 * these names but not with one meaning, defined here: {@code XOLVE_DATE_TRUNC('month', d)}, the first day of
 * the month (a week's is its Monday); {@code XOLVE_DATEDIFF('month', a, b)}, the month boundaries from a to b;
 * and {@code XOLVE_DATEADD('month', n, d)}, n a constant, a shorter month giving its last day. The units are
 * year, quarter, month, week and day, and of a TIMESTAMP hour, minute and second. {@code CURRENT_DATE} and
 * {@code CURRENT_TIMESTAMP} are constants before they get here ({@link XolveSql#withCurrentTime}). Of a
 * TIMESTAMP WITH TIME ZONE all of them go by the session's clock, whose days may have 23 hours or 25.
 */
@CompileStatic
class DateFunctions {
    static final SqlFunction TRUNC = new SqlFunction('XOLVE_DATE_TRUNC', SqlKind.OTHER_FUNCTION, ReturnTypes.ARG1, null,
            OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.DATETIME), SqlFunctionCategory.TIMEDATE)
    static final SqlFunction DIFF = new SqlFunction('XOLVE_DATEDIFF', SqlKind.OTHER_FUNCTION, ReturnTypes.INTEGER_NULLABLE, null,
            OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.DATETIME, SqlTypeFamily.DATETIME), SqlFunctionCategory.TIMEDATE)
    static final SqlFunction ADD = new SqlFunction('XOLVE_DATEADD', SqlKind.OTHER_FUNCTION, ReturnTypes.ARG2_NULLABLE, null,
            OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.INTEGER, SqlTypeFamily.DATETIME), SqlFunctionCategory.TIMEDATE)

    static final SqlOperatorTable TABLE = SqlOperatorTables.of(TRUNC, DIFF, ADD)

    private static final Map<TimeUnitRange, String> PARTS = [
            (TimeUnitRange.YEAR): 'year', (TimeUnitRange.QUARTER): 'quarter', (TimeUnitRange.MONTH): 'month', (TimeUnitRange.DAY): 'day',
            (TimeUnitRange.DOY) : 'dayofyear', (TimeUnitRange.ISODOW): 'isodow',
            (TimeUnitRange.WEEK): 'week', (TimeUnitRange.ISOYEAR): 'isoyear'] as Map<TimeUnitRange, String>
    private static final Map<TimeUnitRange, String> TIME_PARTS = [
            (TimeUnitRange.HOUR): 'hour', (TimeUnitRange.MINUTE): 'minute', (TimeUnitRange.SECOND): 'second'] as Map<TimeUnitRange, String>

    /** the call as an expression on day counts or microseconds, or null if it isn't one of dates and times */
    static Expr translate(RexCall c, RexToXolve rex) {
        java.util.function.Function<RexNode, Expr> operand = { RexNode n -> rex.translate(n).expr }
        String zone = rex.zone
        try {
            if (c.operator == TRUNC) {
                def d = c.operands[1]
                if (moment(d)) return TimeFn.truncMoment(unit(c), rex.moment(d, c), zone)
                return time(d) ? TimeFn.trunc(unit(c), operand.apply(d)) : DateFn.trunc(unit(c), operand.apply(date(c, 1)))
            }
            if (c.operator == DIFF) {
                def a = c.operands[1], b = c.operands[2]
                if (moment(a) || moment(b)) return TimeFn.diffMoments(unit(c), rex.moment(a, c), rex.moment(b, c), zone)
                if (time(a) || time(b)) {
                    return TimeFn.diff(unit(c), time(a) ? operand.apply(a) : TimeFn.ofDate(operand.apply(date(c, 1))), time(b) ? operand.apply(b) : TimeFn.ofDate(operand.apply(date(c, 2))))
                }
                return DateFn.diff(unit(c), operand.apply(date(c, 1)), operand.apply(date(c, 2)))
            }
            if (c.operator == ADD) {
                def n = operand.apply(c.operands[1])
                if (!(n instanceof Lit) || ((Lit) n).value == null) throw new RexToXolve.Refused("a number of ${unit(c)}s that isn't a constant: $c")
                int count = ((Lit) n).value.intValue()
                def d = c.operands[2]
                if (moment(d)) return TimeFn.addMoment(unit(c), count, rex.moment(d, c), zone)
                return time(d) ? TimeFn.add(unit(c), count, operand.apply(d)) : DateFn.add(unit(c), count, operand.apply(date(c, 2)))
            }
            if (c.kind == SqlKind.EXTRACT) {
                def range = ((RexLiteral) c.operands[0]).getValueAs(TimeUnitRange)
                def d = c.operands[1]
                boolean hasTime = time(d) || moment(d)
                String part = PARTS[range] ?: (hasTime ? TIME_PARTS[range] : null)
                if (part == null) throw new RexToXolve.Refused("EXTRACT($range FROM a ${d.type.sqlTypeName}); there are ${(PARTS.keySet().toList() + (hasTime ? TIME_PARTS.keySet().toList() : new ArrayList<TimeUnitRange>())).join(', ')}")
                if (moment(d)) return TimeFn.part(part, TimeFn.local(rex.moment(d, c), zone))
                return time(d) ? TimeFn.part(part, operand.apply(d)) : DateFn.part(part, operand.apply(date(c, 1)))
            }
            if (c.kind == SqlKind.FLOOR && c.operands.size() == 2) {
                def to = ((RexLiteral) c.operands[1]).getValueAs(TimeUnitRange)
                if (to == TimeUnitRange.WEEK) throw new RexToXolve.Refused("FLOOR(... TO WEEK): engines start the week on different days, Calcite on Sunday; XOLVE_DATE_TRUNC('week', d) is its Monday")
                String unit = to.name().toLowerCase(Locale.ROOT)
                def d = c.operands[0]
                if (moment(d)) return TimeFn.truncMoment(unit, rex.moment(d, c), zone)
                return time(d) ? TimeFn.trunc(unit, operand.apply(d)) : DateFn.trunc(unit, operand.apply(date(c, 0)))
            }
            if (c.kind in [SqlKind.PLUS, SqlKind.MINUS] && c.operands.size() == 2 && c.type.sqlTypeName in [SqlTypeName.DATE, SqlTypeName.TIMESTAMP] + MOMENTS) return interval(c, rex)
            if (c.kind == SqlKind.MINUS && c.type.sqlTypeName in SqlTypeName.INTERVAL_TYPES) {
                throw new RexToXolve.Refused("an INTERVAL as a value: XOLVE_DATEDIFF('day', a, b) counts the boundaries between two dates or times: $c")
            }
        } catch (UnsupportedOperationException | ArithmeticException e) {
            throw new RexToXolve.Refused("$c: ${e.message}")
        }
        null
    }

    /** a DATE or TIMESTAMP and a constant interval, added or taken away; a shorter month gives its last day */
    static Expr interval(RexCall c, RexToXolve rex, Expr from = null) {
        int at = c.operands[1].type.sqlTypeName in SqlTypeName.INTERVAL_TYPES ? 1 : 0
        def i = c.operands[at], d = c.operands[1 - at]
        if (!(i instanceof RexLiteral) || ((RexLiteral) i).null) throw new RexToXolve.Refused("an INTERVAL that isn't a constant: $c")
        if (!(d.type.sqlTypeName in [SqlTypeName.DATE, SqlTypeName.TIMESTAMP] + MOMENTS)) throw new RexToXolve.Refused("$c: of a ${d.type.sqlTypeName}")
        // months, or milliseconds
        long n = ((RexLiteral) i).getValueAs(BigDecimal).longValueExact()
        if (c.kind == SqlKind.MINUS) n = Math.negateExact(n)
        boolean months = i.type.sqlTypeName in SqlTypeName.YEAR_INTERVAL_TYPES
        if (from != null || moment(d)) {
            def m = from ?: rex.moment(d, c)
            if (months) return TimeFn.addMoment('month', n, m, rex.zone)
            // a day is the calendar's, and may have 23 hours or 25; INTERVAL '24' HOUR has 24
            long days = i.type.sqlTypeName.name().startsWith('INTERVAL_DAY') ? n.intdiv(86_400_000L) as long : 0L
            if (days != 0L) m = TimeFn.addMoment('day', days, m, rex.zone)
            long rest = n - days * 86_400_000L
            return rest == 0L ? m : TimeFn.addMicrosTo(Math.multiplyExact(rest, 1000L), m)
        }
        def x = rex.translate(d).expr
        if (time(d)) return months ? TimeFn.add('month', n, x) : TimeFn.addMicros(Math.multiplyExact(n, 1000L), x)
        if (months) return DateFn.add('month', Math.toIntExact(n), x)
        long day = 86_400_000L
        if (n % day != 0L) throw new RexToXolve.Refused("$c: a DATE and part of a day")
        DateFn.add('day', Math.toIntExact(n.intdiv(day) as long), x)
    }

    private static final List<SqlTypeName> MOMENTS = [SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, SqlTypeName.TIMESTAMP_TZ]

    private static boolean moment(RexNode n) { n.type.sqlTypeName in MOMENTS }

    private static boolean time(RexNode n) { n.type.sqlTypeName == SqlTypeName.TIMESTAMP }

    private static String unit(RexCall c) {
        def unit = AiFunctions.literal(c.operands[0])
        if (unit == null) throw new RexToXolve.Refused("${c.operator.name}'s unit must be a string literal, not ${c.operands[0]}")
        unit.toLowerCase(Locale.ROOT)
    }

    private static RexNode date(RexCall c, int i) {
        def n = c.operands[i]
        if (n.type.sqlTypeName != SqlTypeName.DATE) throw new RexToXolve.Refused("$c: of a ${n.type.sqlTypeName}, not a DATE")
        n
    }
}
