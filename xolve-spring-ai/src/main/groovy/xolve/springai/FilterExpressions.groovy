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
package xolve.springai

import groovy.transform.CompileStatic
import xolve.expr.Expr
import xolve.expr.Logic
import xolve.expr.Not
import xolve.expr.PredLit
import xolve.vectors.VectorTable
import org.springframework.ai.vectorstore.filter.Filter

/**
 * Spring AI's portable filter expressions as Xolve's: what a kernel then evaluates, fused with the
 * similarity score. Keys are the store's declared metadata fields; a string field compares by its
 * dictionary code (equality and IN only), a boolean as 0 or 1. Anything else is refused, with the
 * reason, rather than evaluated differently.
 */
@CompileStatic
class FilterExpressions {
    static final Map<Filter.ExpressionType, String> COMPARISONS = [(Filter.ExpressionType.EQ) : '==', (Filter.ExpressionType.NE): '!=',
                                                                  (Filter.ExpressionType.GT) : '>', (Filter.ExpressionType.GTE): '>=',
                                                                  (Filter.ExpressionType.LT) : '<', (Filter.ExpressionType.LTE): '<=']

    static Expr toXolve(Filter.Operand operand, VectorTable table) {
        switch (operand) {
            case Filter.Group: return toXolve(((Filter.Group) operand).content(), table)
            case Filter.Expression:
                def e = (Filter.Expression) operand
                switch (e.type()) {
                    case Filter.ExpressionType.AND: return new Logic('and', toXolve(e.left(), table), toXolve(e.right(), table))
                    case Filter.ExpressionType.OR: return new Logic('or', toXolve(e.left(), table), toXolve(e.right(), table))
                    case Filter.ExpressionType.NOT: return new Not(toXolve(e.left(), table))
                    case Filter.ExpressionType.ISNULL: return table.isNull(key(e.left()), false)
                    case Filter.ExpressionType.ISNOTNULL: return table.isNull(key(e.left()), true)
                    case Filter.ExpressionType.IN:
                    case Filter.ExpressionType.NIN:
                        def values = ((Filter.Value) e.right()).value()
                        if (!(values instanceof Collection)) throw new IllegalArgumentException("${e.type()} needs a list: $e")
                        boolean in = e.type() == Filter.ExpressionType.IN
                        List<Expr> parts = ((Collection) values).collect { Object v -> table.compare(in ? '==' : '!=', key(e.left()), v) }
                        if (!parts) return new PredLit(!in)
                        return parts.tail().inject(parts.head()) { Expr a, Expr b -> (Expr) new Logic(in ? 'or' : 'and', a, b) }
                    default:
                        String op = COMPARISONS[e.type()]
                        if (op == null) throw new UnsupportedOperationException("filter ${e.type()}")
                        return table.compare(op, key(e.left()), ((Filter.Value) e.right()).value())
                }
        }
        throw new IllegalArgumentException("a filter operand ${operand}")
    }

    private static String key(Filter.Operand o) {
        if (!(o instanceof Filter.Key)) throw new IllegalArgumentException("expected a metadata key, got $o")
        String k = ((Filter.Key) o).key()
        // the text parser keeps quotes around quoted keys
        k.length() > 1 && (k.startsWith("'") || k.startsWith('"')) ? k.substring(1, k.length() - 1) : k
    }
}
