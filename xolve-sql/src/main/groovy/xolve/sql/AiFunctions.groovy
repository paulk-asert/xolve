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
import org.apache.calcite.rex.RexCall
import org.apache.calcite.rex.RexInputRef
import org.apache.calcite.rex.RexLiteral
import org.apache.calcite.rex.RexNode
import org.apache.calcite.sql.SqlFunction
import org.apache.calcite.sql.SqlFunctionCategory
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.SqlOperatorTable
import org.apache.calcite.sql.type.OperandTypes
import org.apache.calcite.sql.type.ReturnTypes
import org.apache.calcite.sql.type.SqlTypeFamily
import org.apache.calcite.sql.util.SqlOperatorTables

/**
 * A model's judgment in SQL, run as Xolve's semantic steps (the cheap filters first, batches, a
 * cache, a budget of calls):
 * <ul>
 *   <li>{@code AI_FILTER(text, question [, model])}: BOOLEAN, true if the model answers yes about
 *   the text. Only as a condition of its own, ANDed with the rest of the WHERE clause: the cheap
 *   conditions then decide what the model sees. Under OR or NOT they couldn't, so that is refused.</li>
 *   <li>{@code AI_CLASSIFY(text, ARRAY['label', ...] [, question [, model]])}: VARCHAR, the label the
 *   model puts the text in, NULL if none: in SELECT, WHERE and GROUP BY.</li>
 * </ul>
 * The text is a string column; the question, labels and model name are literals. Models are
 * registered with {@link XolveSql#model}; with no name given, the first registered is used.
 */
@CompileStatic
class AiFunctions {
    /** nondeterministic: Calcite mustn't fold one over constants (it can't run it) */
    static final SqlFunction AI_FILTER = new SqlFunction('AI_FILTER', SqlKind.OTHER_FUNCTION, ReturnTypes.BOOLEAN_NULLABLE, null,
            OperandTypes.or(OperandTypes.STRING_STRING, OperandTypes.STRING_STRING_STRING), SqlFunctionCategory.USER_DEFINED_FUNCTION) {
        @Override
        boolean isDeterministic() { false }
    }

    static final SqlFunction AI_CLASSIFY = new SqlFunction('AI_CLASSIFY', SqlKind.OTHER_FUNCTION, ReturnTypes.VARCHAR_FORCE_NULLABLE, null,
            OperandTypes.family([SqlTypeFamily.CHARACTER, SqlTypeFamily.ARRAY, SqlTypeFamily.CHARACTER, SqlTypeFamily.CHARACTER],
                    { Integer i -> i >= 2 } as java.util.function.Predicate<Integer>),
            SqlFunctionCategory.USER_DEFINED_FUNCTION) {
        @Override
        boolean isDeterministic() { false }
    }

    static final SqlOperatorTable TABLE = SqlOperatorTables.of(AI_FILTER, AI_CLASSIFY)

    static boolean isFilter(RexNode n) { n instanceof RexCall && ((RexCall) n).operator == AI_FILTER }

    static boolean isClassify(RexNode n) { n instanceof RexCall && ((RexCall) n).operator == AI_CLASSIFY }

    /** whether an AI function appears anywhere in n */
    static boolean contains(RexNode n, SqlFunction fn) {
        if (!(n instanceof RexCall)) return false
        def c = (RexCall) n
        c.operator == fn || c.operands.any { contains(it, fn) }
    }

    /** a string literal's value, a CHAR's padding dropped; null if it isn't one */
    static String literal(RexNode n) {
        if (n instanceof RexCall && ((RexCall) n).kind == SqlKind.CAST) n = ((RexCall) n).operands[0]
        if (!(n instanceof RexLiteral) || ((RexLiteral) n).null) return null
        def v = ((RexLiteral) n).getValueAs(String)
        v == null ? null : v.replaceAll(/ +$/, '')
    }

    /** the text operand's input field, or refused */
    static int textField(RexCall c) {
        def n = c.operands[0]
        if (n instanceof RexCall && ((RexCall) n).kind == SqlKind.CAST) n = ((RexCall) n).operands[0]
        if (!(n instanceof RexInputRef)) throw new RexToXolve.Refused("${c.operator.name}'s text must be a string column, not ${c.operands[0]}")
        ((RexInputRef) n).index
    }

    /** a literal operand, or refused */
    static String literalOperand(RexCall c, int i, String what) {
        String v = literal(c.operands[i])
        if (v == null) throw new RexToXolve.Refused("${c.operator.name}'s $what must be a string literal, not ${c.operands[i]}")
        v
    }

    /** AI_CLASSIFY's labels: an ARRAY of distinct string literals, two or more */
    static List<String> labels(RexCall c) {
        def a = c.operands[1]
        if (!(a instanceof RexCall) || ((RexCall) a).kind != SqlKind.ARRAY_VALUE_CONSTRUCTOR) {
            throw new RexToXolve.Refused("AI_CLASSIFY's labels must be ARRAY['label', ...], not $a")
        }
        List<String> labels = ((RexCall) a).operands.collect { RexNode n ->
            String v = literal(n)
            if (v == null || v.trim().isEmpty()) throw new RexToXolve.Refused("AI_CLASSIFY's labels must be non-blank string literals, not $n")
            v.trim()
        }
        if (labels.size() < 2 || labels.toSet().size() != labels.size()) {
            throw new RexToXolve.Refused("AI_CLASSIFY needs two or more distinct labels, not $labels")
        }
        labels
    }
}
