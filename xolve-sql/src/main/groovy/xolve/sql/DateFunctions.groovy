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

/**
 * Dates in SQL. The standard's: {@code EXTRACT(YEAR FROM d)}, {@code YEAR(d)} and the like, and
 * {@code FLOOR(d TO MONTH)}; and {@code EXTRACT(WEEK FROM d)} and {@code ISOYEAR}, which aren't the
 * standard's, as ISO 8601 and Calcite number weeks. And three functions engines have under these names but not with one
 * meaning, defined here: {@code XOLVE_DATE_TRUNC('month', d)}, the first day of the month (a week's is its
 * Monday); {@code XOLVE_DATEDIFF('month', a, b)}, the month boundaries from a to b; and
 * {@code XOLVE_DATEADD('month', n, d)}, n a constant, a shorter month giving its last day. The units are
 * year, quarter, month, week and day. {@code CURRENT_DATE} is a constant before it gets here
 * ({@link XolveSql#withCurrentDate}). All of them take a DATE: Xolve SQL has no TIMESTAMP yet.
 */
@CompileStatic
class DateFunctions {
    static final SqlFunction TRUNC = new SqlFunction('XOLVE_DATE_TRUNC', SqlKind.OTHER_FUNCTION, ReturnTypes.ARG1, null,
            OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.DATE), SqlFunctionCategory.TIMEDATE)
    static final SqlFunction DIFF = new SqlFunction('XOLVE_DATEDIFF', SqlKind.OTHER_FUNCTION, ReturnTypes.INTEGER_NULLABLE, null,
            OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.DATE, SqlTypeFamily.DATE), SqlFunctionCategory.TIMEDATE)
    static final SqlFunction ADD = new SqlFunction('XOLVE_DATEADD', SqlKind.OTHER_FUNCTION, ReturnTypes.ARG2_NULLABLE, null,
            OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.INTEGER, SqlTypeFamily.DATE), SqlFunctionCategory.TIMEDATE)

    static final SqlOperatorTable TABLE = SqlOperatorTables.of(TRUNC, DIFF, ADD)

    private static final Map<TimeUnitRange, String> PARTS = [
            (TimeUnitRange.YEAR): 'year', (TimeUnitRange.QUARTER): 'quarter', (TimeUnitRange.MONTH): 'month', (TimeUnitRange.DAY): 'day',
            (TimeUnitRange.DOY) : 'dayofyear', (TimeUnitRange.ISODOW): 'isodow',
            (TimeUnitRange.WEEK): 'week', (TimeUnitRange.ISOYEAR): 'isoyear'] as Map<TimeUnitRange, String>

    /** the call as an expression on day counts, or null if it isn't one of dates */
    static Expr translate(RexCall c, java.util.function.Function<RexNode, Expr> operand) {
        try {
            if (c.operator == TRUNC) return DateFn.trunc(unit(c), operand.apply(date(c, 1)))
            if (c.operator == DIFF) return DateFn.diff(unit(c), operand.apply(date(c, 1)), operand.apply(date(c, 2)))
            if (c.operator == ADD) {
                def n = operand.apply(c.operands[1])
                if (!(n instanceof Lit) || ((Lit) n).value == null) throw new RexToXolve.Refused("a number of ${unit(c)}s that isn't a constant: $c")
                return DateFn.add(unit(c), ((Lit) n).value.intValue(), operand.apply(date(c, 2)))
            }
            if (c.kind == SqlKind.EXTRACT) {
                def range = ((RexLiteral) c.operands[0]).getValueAs(TimeUnitRange)
                def part = PARTS[range]
                if (part == null) throw new RexToXolve.Refused("EXTRACT($range FROM a DATE); there are ${PARTS.keySet().join(', ')}")
                return DateFn.part(part, operand.apply(date(c, 1)))
            }
            if (c.kind == SqlKind.FLOOR && c.operands.size() == 2) {
                def to = ((RexLiteral) c.operands[1]).getValueAs(TimeUnitRange)
                if (to == TimeUnitRange.WEEK) throw new RexToXolve.Refused("FLOOR(... TO WEEK): engines start the week on different days, Calcite on Sunday; XOLVE_DATE_TRUNC('week', d) is its Monday")
                return DateFn.trunc(to.name().toLowerCase(Locale.ROOT), operand.apply(date(c, 0)))
            }
        } catch (UnsupportedOperationException | ArithmeticException e) {
            throw new RexToXolve.Refused("$c: ${e.message}")
        }
        null
    }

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
