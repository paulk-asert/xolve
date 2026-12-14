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
import groovy.transform.EqualsAndHashCode
import groovy.transform.TupleConstructor

import java.time.LocalDate
import java.time.temporal.ChronoUnit
import java.time.temporal.IsoFields

/**
 * Calendar arithmetic on DATEs, which are day counts since 1970-01-01, INTs to the kernels. Every
 * result is an INT: a part of the date, a day count, or a number of boundaries. The calendar is the
 * proleptic Gregorian one, as java.time and SQL have it. The functions:
 * <ul>
 *   <li>{@code year}, {@code quarter}, {@code month}, {@code day}, {@code dayofyear}, and {@code isodow}
 *   (Monday 1 to Sunday 7): a part;</li>
 *   <li>{@code week} and {@code isoyear}: the ISO 8601 week, 1 to 53, and the year it belongs to, which
 *   are those of the week's Thursday. 2027-01-01 is in week 53 of 2026;</li>
 *   <li>{@code trunc_year}, {@code trunc_quarter}, {@code trunc_month}, {@code trunc_week} (its Monday):
 *   the first day of the one the date is in;</li>
 *   <li>{@code add_months}: the date so many months on (a constant), or the last day of a shorter month;</li>
 *   <li>{@code add_days};</li>
 *   <li>{@code diff_year}, {@code diff_quarter}, {@code diff_month}, {@code diff_week}, {@code diff_day}:
 *   how many boundaries lie from the first date to the second.</li>
 * </ul>
 */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class DateFn extends Expr {
    static final List<String> PARTS = ['year', 'quarter', 'month', 'day', 'dayofyear', 'isodow', 'week', 'isoyear']
    static final List<String> UNITS = ['year', 'quarter', 'month', 'week', 'day']

    String function
    List<Expr> args
    /** add_months and add_days: how many */
    int amount

    boolean isPredicate() { false }
    void collectColumns(Set<String> into) { args*.collectColumns(into) }
    String toString() { "$function(${args.join(', ')}${function.startsWith('add_') ? ", $amount" : ''})" }

    DateFn over(List<Expr> args) { new DateFn(function, args, amount) }

    static DateFn part(String part, Expr date) {
        if (!(part in PARTS)) throw new UnsupportedOperationException("date part $part; there are ${PARTS.join(', ')}")
        new DateFn(part, [date])
    }

    /** the start of the date's year, quarter, month or week; a day's is itself */
    static Expr trunc(String unit, Expr date) {
        if (!(unit in UNITS)) throw new UnsupportedOperationException("a DATE truncated to $unit; there are ${UNITS.join(', ')}")
        unit == 'day' ? date : new DateFn("trunc_$unit".toString(), [date])
    }

    static DateFn add(String unit, int n, Expr date) {
        switch (unit) {
            case 'day': return new DateFn('add_days', [date], n)
            case 'week': return new DateFn('add_days', [date], Math.multiplyExact(n, 7))
            case 'month': return new DateFn('add_months', [date], n)
            case 'quarter': return new DateFn('add_months', [date], Math.multiplyExact(n, 3))
            case 'year': return new DateFn('add_months', [date], Math.multiplyExact(n, 12))
        }
        throw new UnsupportedOperationException("a number of ${unit}s added to a DATE; there are ${UNITS.join(', ')}")
    }

    static DateFn diff(String unit, Expr from, Expr to) {
        if (!(unit in UNITS)) throw new UnsupportedOperationException("${unit}s between DATEs; there are ${UNITS.join(', ')}")
        new DateFn("diff_$unit".toString(), [from, to])
    }

    /** the value, by java.time: for the host, and what the kernels are checked against */
    static int eval(String function, int amount, int day, int other = 0) {
        def d = LocalDate.ofEpochDay(day)
        switch (function) {
            case 'year': return d.year
            case 'quarter': return (d.monthValue + 2).intdiv(3) as int
            case 'month': return d.monthValue
            case 'day': return d.dayOfMonth
            case 'dayofyear': return d.dayOfYear
            case 'isodow': return d.dayOfWeek.value
            case 'week': return d.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR)
            case 'isoyear': return d.get(IsoFields.WEEK_BASED_YEAR)
            case 'trunc_year': return (int) d.withDayOfYear(1).toEpochDay()
            case 'trunc_quarter': return (int) d.withDayOfMonth(1).withMonth(d.month.firstMonthOfQuarter().value).toEpochDay()
            case 'trunc_month': return (int) d.withDayOfMonth(1).toEpochDay()
            case 'trunc_week': return (int) d.minusDays(d.dayOfWeek.value - 1L).toEpochDay()
            case 'add_months': return (int) d.plusMonths(amount).toEpochDay()
            case 'add_days': return Math.addExact(day, amount)
            case 'diff_day': return Math.subtractExact(other, day)
            case 'diff_week': return Math.subtractExact(eval('trunc_week', 0, other), eval('trunc_week', 0, day)).intdiv(7) as int
            case 'diff_month': return (int) ChronoUnit.MONTHS.between(d.withDayOfMonth(1), LocalDate.ofEpochDay(other).withDayOfMonth(1))
            case 'diff_quarter': return eval('year', 0, other) * 4 + eval('quarter', 0, other) - eval('year', 0, day) * 4 - eval('quarter', 0, day)
            case 'diff_year': return eval('year', 0, other) - d.year
        }
        throw new UnsupportedOperationException("date function $function")
    }
}
