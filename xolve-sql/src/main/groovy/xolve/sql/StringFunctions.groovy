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
import org.apache.calcite.rex.RexCall
import org.apache.calcite.rex.RexLiteral
import org.apache.calcite.rex.RexNode
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.SqlOperatorTable
import org.apache.calcite.sql.fun.SqlLibraryOperators
import org.apache.calcite.sql.fun.SqlTrimFunction
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.calcite.sql.util.SqlOperatorTables
import xolve.ops.NumberText
import xolve.ops.StringFn

/**
 * The functions of strings in Xolve SQL: LOWER, UPPER, SUBSTRING, TRIM, CHAR_LENGTH and ||, which are the
 * standard's, as are REPLACE and POSITION in most databases' view of it, and LENGTH, LTRIM, RTRIM, LEFT, RIGHT, SPLIT_PART,
 * STRPOS and CONCAT, which most databases have. Tests of a string too: ILIKE, REGEXP_LIKE, STARTS_WITH and ENDS_WITH (or STARTSWITH and
 * ENDSWITH). The string is a column (or another of these functions of one), and the other arguments are constants.
 */
@CompileStatic
class StringFunctions {
    /** those the standard doesn't have */
    static final SqlOperatorTable TABLE = SqlOperatorTables.of(SqlLibraryOperators.LENGTH, SqlLibraryOperators.LTRIM, SqlLibraryOperators.RTRIM, SqlLibraryOperators.LEFT,
            SqlLibraryOperators.CONCAT_FUNCTION, SqlLibraryOperators.RIGHT, SqlLibraryOperators.SPLIT_PART, SqlLibraryOperators.STRPOS, SqlLibraryOperators.ILIKE, SqlLibraryOperators.NOT_ILIKE,
            SqlLibraryOperators.REGEXP_LIKE, SqlLibraryOperators.STARTS_WITH, SqlLibraryOperators.ENDS_WITH, SqlLibraryOperators.STARTSWITH, SqlLibraryOperators.ENDSWITH)

    private static final List<String> NAMES = ['LOWER', 'UPPER', 'SUBSTRING', 'TRIM', 'LTRIM', 'RTRIM', 'LEFT', 'CHAR_LENGTH', 'CHARACTER_LENGTH', 'LENGTH',
                                              'RIGHT', 'REPLACE', 'SPLIT_PART', 'POSITION', 'STRPOS']

    static boolean isOne(RexCall c) { c.operator.name in NAMES || isConcat(c) || cuts(c) || isText(c) }

    /** a CAST of something else to a string */
    static boolean isText(RexCall c) { c.kind == SqlKind.CAST && string(c) && !string(c.operands[0]) && c.operands[0].type.sqlTypeName != SqlTypeName.NULL }

    /** how a whole number, a decimal or a DATE, translated, is written; refused if engines don't agree on it */
    static NumberText text(RexCall c, RexNode of, RexToXolve.Typed t) {
        def from = of.type
        if (c.type.sqlTypeName == SqlTypeName.CHAR) throw new RexToXolve.Refused("$c: a CHAR is padded with spaces; a VARCHAR isn't")
        if (from.sqlTypeName in [SqlTypeName.TIMESTAMP, SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, SqlTypeName.TIMESTAMP_TZ]) throw new RexToXolve.Refused("$c: engines don't agree on the zeros after the seconds; CAST it to a DATE, or EXTRACT its parts")
        int most = c.type.precision == RelDataType.PRECISION_NOT_SPECIFIED ? Integer.MAX_VALUE : c.type.precision
        if (from.sqlTypeName == SqlTypeName.DATE) return new NumberText(true, 0, 0, most)
        if (!(t.type in ['int', 'bigint', 'decimal'])) throw new RexToXolve.Refused("$c: engines write a ${from.sqlTypeName} differently; CAST it to a DECIMAL with the places it should have first")
        if (t.type != 'decimal') return new NumberText(false, 0, 0, most)
        if (of instanceof RexCall && ((RexCall) of).operator.name in ['ROUND', 'TRUNC', 'TRUNCATE']) throw new RexToXolve.Refused("$c: engines don't agree on the zeros it ends in; CAST it to a DECIMAL with the places it should have first")
        new NumberText(false, t.scale, Math.max(t.scale, from.scale), most)
    }

    /** ILIKE, whose string is folded as a step of its own */
    static boolean isILike(RexCall c) { c.kind == SqlKind.LIKE && c.operator.name.contains('ILIKE') }

    /** || and CONCAT, which is the same: NULL if any part is, as the standard has it, and MySQL, BigQuery and Spark */
    static boolean isConcat(RexCall c) { c.operator.name in ['||', 'CONCAT'] && string(c) }

    private static boolean string(RexNode n) { n.type.sqlTypeName in [SqlTypeName.CHAR, SqlTypeName.VARCHAR] }

    /** a CAST of a string to a shorter one, or to a CHAR, which is padded */
    static boolean cuts(RexCall c) {
        if (c.kind != SqlKind.CAST || !string(c) || !string(c.operands[0])) return false
        int to = c.type.precision, from = c.operands[0].type.precision
        boolean shorter = to != RelDataType.PRECISION_NOT_SPECIFIED && (from == RelDataType.PRECISION_NOT_SPECIFIED || to < from)
        shorter || (c.type.sqlTypeName == SqlTypeName.CHAR && c.operands[0].type.sqlTypeName != SqlTypeName.CHAR)
    }

    /** a constant string's value, its CHAR's spaces kept, or null if it isn't one */
    static String constant(RexNode n) {
        if (n instanceof RexLiteral) return string(n) && !((RexLiteral) n).null ? ((RexLiteral) n).getValueAs(String) : null
        if (!(n instanceof RexCall) || ((RexCall) n).kind != SqlKind.CAST || !string(n)) return null
        String v = constant(((RexCall) n).operands[0])
        v == null || !cuts((RexCall) n) ? v : n.type.sqlTypeName == SqlTypeName.CHAR ? null :
                new String(StringFn.substring(1, (Long) (long) n.type.precision).apply(v.getBytes('UTF-8')), 'UTF-8')
    }

    /** the parts of a || b || c, or CONCAT(a, b, c), however it was nested */
    static List<RexNode> parts(RexNode n) {
        n instanceof RexCall && isConcat((RexCall) n) ? ((RexCall) n).operands.collectMany { parts(it) } as List<RexNode> : [n]
    }

    /** the string it is a function of */
    static RexNode operand(RexCall c) { c.operator.name == 'TRIM' ? c.operands[2] : c.operator.name == 'POSITION' ? c.operands[1] : c.operands[0] }

    /** the function with its constant arguments; refused if they aren't */
    static StringFn function(RexCall c) {
        if (cuts(c)) {
            if (c.type.sqlTypeName == SqlTypeName.CHAR) throw new RexToXolve.Refused("$c: a CHAR is padded with spaces; a VARCHAR isn't")
            return StringFn.substring(1, (Long) (long) c.type.precision)
        }
        try {
            switch (c.operator.name) {
                case 'LOWER': return StringFn.LOWER
                case 'UPPER': return StringFn.UPPER
                case 'SUBSTRING': return StringFn.substring(whole(c, 1), c.operands.size() > 2 ? (Long) whole(c, 2) : null)
                case 'LEFT': return StringFn.substring(1L, (Long) Math.max(0L, whole(c, 1)))
                case 'RIGHT': return StringFn.right(whole(c, 1))
                case 'REPLACE': return StringFn.replace(text(c, 1), text(c, 2))
                case 'SPLIT_PART': return StringFn.part(text(c, 1), whole(c, 2))
                case 'POSITION': case 'STRPOS':
                    if (c.operands.size() > 2) throw new RexToXolve.Refused("$c: from the start of the string only")
                    return StringFn.position(text(c, c.operator.name == 'POSITION' ? 0 : 1))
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

    private static String text(RexCall c, int i) {
        def v = constant(c.operands[i])
        if (v == null) throw new RexToXolve.Refused("$c: ${c.operands[i]} has to be a constant string")
        v
    }

    private static long whole(RexCall c, int i) {
        def n = c.operands[i]
        def v = n instanceof RexLiteral ? ((RexLiteral) n).getValueAs(BigDecimal) : null
        if (v == null || v.stripTrailingZeros().scale() > 0) throw new RexToXolve.Refused("$c: the positions have to be constant whole numbers")
        v.longValue()
    }
}
