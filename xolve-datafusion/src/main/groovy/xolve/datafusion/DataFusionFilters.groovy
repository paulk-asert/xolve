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
package xolve.datafusion

import datafusion_common.DatafusionCommon
import groovy.transform.CompileStatic
import groovy.transform.TupleConstructor
import org.apache.datafusion.protobuf.LogicalExprNode
import xolve.expr.*

/**
 * DataFusion's filter expressions (its protobuf LogicalExprNode, as DataFusion Java hands them to a
 * TableProvider) in Xolve's IR, so a filter can run in Xolve's fused kernels before rows cross into
 * DataFusion.
 * <p>
 * Pushed filters are declared INEXACT: DataFusion checks every row it receives again. That is only
 * safe if Xolve never drops a row DataFusion would keep, and the two order floating point values
 * differently. Arrow's comparison kernels (DataFusion's) use IEEE total order: NaN above everything
 * and equal to itself, -0.0 below 0.0. Xolve's kernels compare per IEEE 754. So a comparison involving
 * FLOAT or DOUBLE is translated as a superset: {@code (a op b) OR a is NaN OR b is NaN OR (a = 0 AND
 * b = 0)}. NOT, NOT BETWEEN and NOT IN of a superset would be a subset, so they are translated only
 * over exact predicates (INT comparisons, null checks).
 * <p>
 * Translated: columns (INT, FLOAT, DOUBLE), numeric literals, comparisons, AND, OR, NOT, IS [NOT]
 * NULL, BETWEEN, IN lists, + - * / in floating point (division by zero is IEEE, as in DataFusion),
 * negation, and numeric casts that can't fail. Not translated, so left to DataFusion: strings,
 * LIKE, functions (Rust's and Java's math libraries can differ in the last bit near a boundary),
 * CASE, integer arithmetic (DataFusion's overflow rules; Xolve computes in floating point), and
 * anything else.
 */
@CompileStatic
class DataFusionFilters {
    /** false: translate float comparisons as plain IEEE (wrong under total order; for tests to show it) */
    static volatile boolean widen = true

    static class Unsupported extends RuntimeException {
        Unsupported(String m) { super(m) }
    }

    /** an expression, its type (int, float, double, bool) and whether it is exact or a superset */
    @TupleConstructor
    static class Typed {
        Expr expr
        String type
        boolean exact = true
    }

    /** the predicate for a DataFusion filter; throws Unsupported if it can't be pushed */
    static Typed predicate(LogicalExprNode node, Map<String, String> columns) {
        def t = translate(node, columns)
        if (t.type != 'bool') throw new Unsupported("not a predicate: ${node.exprTypeCase}")
        t
    }

    static boolean pushable(LogicalExprNode node, Map<String, String> columns) {
        try { predicate(node, columns); true } catch (Unsupported ignored) { false }
    }

    static Typed translate(LogicalExprNode n, Map<String, String> columns) {
        switch (n.exprTypeCase) {
            case LogicalExprNode.ExprTypeCase.COLUMN:
                String name = n.column.name
                String type = columns[name]
                if (type == null) throw new Unsupported("column $name (${columns.containsKey(name) ? 'not numeric' : 'unknown'})")
                return new Typed(new Col(name), type)
            case LogicalExprNode.ExprTypeCase.LITERAL: return literal(n.literal)
            case LogicalExprNode.ExprTypeCase.BINARY_EXPR:
                def b = n.binaryExpr
                List<Typed> ops = b.operandsList.collect { translate(it, columns) }
                switch (b.op) {
                    case 'And':
                    case 'Or':
                        ops.each { if (it.type != 'bool') throw new Unsupported("${b.op} of ${it.type}") }
                        Typed acc = ops[0]
                        for (int i = 1; i < ops.size(); i++) {
                            acc = new Typed(new Logic(b.op == 'And' ? 'and' : 'or', acc.expr, ops[i].expr), 'bool', acc.exact && ops[i].exact)
                        }
                        return acc
                    case 'Eq': return compare('==', ops[0], ops[1])
                    case 'NotEq': return compare('!=', ops[0], ops[1])
                    case 'Lt': return compare('<', ops[0], ops[1])
                    case 'LtEq': return compare('<=', ops[0], ops[1])
                    case 'Gt': return compare('>', ops[0], ops[1])
                    case 'GtEq': return compare('>=', ops[0], ops[1])
                    case 'Plus': return arith('+', ops[0], ops[1])
                    case 'Minus': return arith('-', ops[0], ops[1])
                    case 'Multiply': return arith('*', ops[0], ops[1])
                    case 'Divide': return arith('/ieee', ops[0], ops[1])
                }
                throw new Unsupported("operator ${b.op}")
            case LogicalExprNode.ExprTypeCase.IS_NULL_EXPR: return new Typed(new IsNull(value(translate(n.isNullExpr.expr, columns)).expr, false), 'bool')
            case LogicalExprNode.ExprTypeCase.IS_NOT_NULL_EXPR: return new Typed(new IsNull(value(translate(n.isNotNullExpr.expr, columns)).expr, true), 'bool')
            case LogicalExprNode.ExprTypeCase.NOT_EXPR:
                return negate(translate(n.notExpr.expr, columns))
            case LogicalExprNode.ExprTypeCase.BETWEEN:
                def bt = n.between
                def x = translate(bt.expr, columns)
                def range = and(compare('>=', x, translate(bt.low, columns)), compare('<=', x, translate(bt.high, columns)))
                return bt.negated ? negate(range) : range
            case LogicalExprNode.ExprTypeCase.IN_LIST:
                def il = n.inList
                def x = translate(il.expr, columns)
                List<Typed> eqs = il.listList.collect { compare('==', x, translate(it, columns)) }
                if (eqs.empty) throw new Unsupported('empty IN list')
                Typed acc = eqs[0]
                for (int i = 1; i < eqs.size(); i++) acc = new Typed(new Logic('or', acc.expr, eqs[i].expr), 'bool', acc.exact && eqs[i].exact)
                return il.negated ? negate(acc) : acc
            case LogicalExprNode.ExprTypeCase.CAST: return cast(translate(n.cast.expr, columns), n.cast.arrowType)
            case LogicalExprNode.ExprTypeCase.NEGATIVE:
                def x = value(translate(n.negative.expr, columns))
                if (x.type == 'int') throw new Unsupported('integer negation')
                return new Typed(new Arith('-', new Lit(0, x.type), x.expr), x.type, false)   // 0 - x: +0 where -x is -0
        }
        throw new Unsupported("${n.exprTypeCase}")
    }

    private static Typed literal(DatafusionCommon.ScalarValue v) {
        switch (v.valueCase) {
            case DatafusionCommon.ScalarValue.ValueCase.INT32_VALUE: return new Typed(new Lit(v.int32Value, 'int'), 'int')
            case DatafusionCommon.ScalarValue.ValueCase.INT64_VALUE:
                long l = v.int64Value
                if (l < Integer.MIN_VALUE || l > Integer.MAX_VALUE) throw new Unsupported("BIGINT literal $l")
                return new Typed(new Lit((int) l, 'int'), 'int')
            case DatafusionCommon.ScalarValue.ValueCase.FLOAT32_VALUE: return new Typed(new Lit(v.float32Value, 'float'), 'float')
            case DatafusionCommon.ScalarValue.ValueCase.FLOAT64_VALUE: return new Typed(new Lit(v.float64Value, 'double'), 'double')
            case DatafusionCommon.ScalarValue.ValueCase.BOOL_VALUE: return new Typed(new PredLit(v.boolValue), 'bool')
        }
        throw new Unsupported("literal ${v.valueCase}")
    }

    private static Typed value(Typed t) {
        if (t.type == 'bool') throw new Unsupported('a predicate used as a value')
        t
    }

    private static Typed and(Typed a, Typed b) { new Typed(new Logic('and', a.expr, b.expr), 'bool', a.exact && b.exact) }

    private static Typed negate(Typed t) {
        if (t.type != 'bool') throw new Unsupported('NOT of a value')
        if (!t.exact) throw new Unsupported('NOT of a floating point comparison (its superset would become a subset)')
        new Typed(new Not(t.expr), 'bool')
    }

    private static Typed compare(String op, Typed a, Typed b) {
        value(a); value(b)
        if (a.type == 'int' && b.type == 'int') return new Typed(new Cmp(op, a.expr, b.expr), 'bool', a.exact && b.exact)
        String type = a.type == 'double' || b.type == 'double' ? 'double' : 'float'
        // IEEE comparison, widened to keep the rows total order might also select: NaNs and signed zeros
        Expr e = new Cmp(op, a.expr, b.expr)
        if (!widen) return new Typed(e, 'bool', false)
        for (Typed t : [a, b]) {
            if (mayBeNaN(t.expr)) e = new Logic('or', e, new Cmp('!=', t.expr, t.expr))   // x != x: NaN
        }
        if (mayBeZero(a.expr) && mayBeZero(b.expr)) {
            e = new Logic('or', e, new Logic('and', new Cmp('==', a.expr, new Lit(0, type)), new Cmp('==', b.expr, new Lit(0, type))))
        }
        new Typed(e, 'bool', false)
    }

    private static boolean mayBeNaN(Expr e) { !(e instanceof Lit) || Double.isNaN(((Lit) e).value?.doubleValue() ?: 0d) }

    private static boolean mayBeZero(Expr e) { !(e instanceof Lit) || ((Lit) e).value?.doubleValue() == 0d }

    private static Typed arith(String op, Typed a, Typed b) {
        value(a); value(b)
        if (a.type == 'int' && b.type == 'int') throw new Unsupported('integer arithmetic')
        String type = a.type == 'double' || b.type == 'double' ? 'double' : 'float'
        new Typed(new Arith(op, a.expr, b.expr), type, false)
    }

    private static Typed cast(Typed t, DatafusionCommon.ArrowType to) {
        value(t)
        switch (to.arrowTypeEnumCase) {
            case DatafusionCommon.ArrowType.ArrowTypeEnumCase.FLOAT64: return new Typed(new Cast(t.expr, 'double'), 'double', t.exact)
            case DatafusionCommon.ArrowType.ArrowTypeEnumCase.FLOAT32: return new Typed(new Cast(t.expr, 'float'), 'float', t.exact)
            case DatafusionCommon.ArrowType.ArrowTypeEnumCase.INT32:
            case DatafusionCommon.ArrowType.ArrowTypeEnumCase.INT64:
                if (t.type != 'int') throw new Unsupported('CAST of floating point to an integer')
                return t
        }
        throw new Unsupported("CAST to ${to.arrowTypeEnumCase}")
    }
}
