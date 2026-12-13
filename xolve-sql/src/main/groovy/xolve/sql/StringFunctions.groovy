package xolve.sql

import groovy.transform.CompileStatic
import org.apache.calcite.rex.RexCall
import org.apache.calcite.rex.RexLiteral
import org.apache.calcite.rex.RexNode
import org.apache.calcite.sql.SqlOperatorTable
import org.apache.calcite.sql.fun.SqlLibraryOperators
import org.apache.calcite.sql.fun.SqlTrimFunction
import org.apache.calcite.sql.util.SqlOperatorTables
import xolve.ops.StringFn

/**
 * The functions of strings in Xolve SQL: LOWER, UPPER, SUBSTRING, TRIM and CHAR_LENGTH, which are the
 * standard's, and LENGTH, LTRIM, RTRIM and LEFT, which most databases have. The string is a column (or
 * another of these functions of one), and the other arguments are constants.
 */
@CompileStatic
class StringFunctions {
    /** those the standard doesn't have */
    static final SqlOperatorTable TABLE = SqlOperatorTables.of(SqlLibraryOperators.LENGTH, SqlLibraryOperators.LTRIM, SqlLibraryOperators.RTRIM, SqlLibraryOperators.LEFT)

    private static final List<String> NAMES = ['LOWER', 'UPPER', 'SUBSTRING', 'TRIM', 'LTRIM', 'RTRIM', 'LEFT', 'CHAR_LENGTH', 'CHARACTER_LENGTH', 'LENGTH']

    static boolean isOne(RexCall c) { c.operator.name in NAMES }

    /** the string it is a function of */
    static RexNode operand(RexCall c) { c.operator.name == 'TRIM' ? c.operands[2] : c.operands[0] }

    /** the function with its constant arguments; refused if they aren't */
    static StringFn function(RexCall c) {
        try {
            switch (c.operator.name) {
                case 'LOWER': return StringFn.LOWER
                case 'UPPER': return StringFn.UPPER
                case 'SUBSTRING': return StringFn.substring(whole(c, 1), c.operands.size() > 2 ? (Long) whole(c, 2) : null)
                case 'LEFT': return StringFn.substring(1L, (Long) Math.max(0L, whole(c, 1)))
                case 'LTRIM': return StringFn.trim(true, false)
                case 'RTRIM': return StringFn.trim(false, true)
                case 'TRIM':
                    def ends = c.operands[0] instanceof RexLiteral ? ((RexLiteral) c.operands[0]).getValueAs(SqlTrimFunction.Flag) : null
                    def character = c.operands[1] instanceof RexLiteral ? ((RexLiteral) c.operands[1]).getValueAs(String) : null
                    if (ends == null || character == null) throw new RexToXolve.Refused("$c: what TRIM takes off has to be a constant")
                    return StringFn.trim(ends != SqlTrimFunction.Flag.TRAILING, ends != SqlTrimFunction.Flag.LEADING, character)
                default: return StringFn.LENGTH
            }
        } catch (IllegalArgumentException e) {
            throw new RexToXolve.Refused(e.message)
        }
    }

    private static long whole(RexCall c, int i) {
        def n = c.operands[i]
        def v = n instanceof RexLiteral ? ((RexLiteral) n).getValueAs(BigDecimal) : null
        if (v == null || v.stripTrailingZeros().scale() > 0) throw new RexToXolve.Refused("$c: the positions have to be constant whole numbers")
        v.longValue()
    }
}
