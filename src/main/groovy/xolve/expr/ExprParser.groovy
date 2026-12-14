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
import org.codehaus.groovy.ast.ASTNode
import org.codehaus.groovy.ast.builder.AstBuilder
import org.codehaus.groovy.ast.expr.*
import org.codehaus.groovy.ast.stmt.BlockStatement
import org.codehaus.groovy.ast.stmt.ExpressionStatement
import org.codehaus.groovy.control.CompilePhase

/**
 * Uses Groovy's own parser as the expression front end, so filters and projections can be
 * written naturally: {@code 'price > 10 && qty != null'},
 * {@code 'qty > 100 ? price * 0.9 : price'}, {@code 'sqrt(price * price + tax * tax)'}.
 * Identifiers are columns, {@code == null}/{@code != null} are IS [NOT] NULL, and the ternary
 * operator is CASE WHEN. Nothing is ever executed by Groovy: we only walk the syntax tree.
 * <p>
 * Strings and dates: a column compared with a string ({@code category == 'books'}, {@code <},
 * {@code !=}...), {@code category in ['books', 'toys']}, {@code category.startsWith('ga')} (also
 * {@code endsWith}, {@code contains} and {@code like('g_r%')}) are string predicates ({@link StrPred}),
 * which the host evaluates and the kernel combines. {@code date('2026-01-31')} is a DATE literal (a
 * day count, as a DATE column holds), for comparisons with DATE columns.
 */
@CompileStatic
class ExprParser {
    private static final Map<String, String> ARITH = ['+': '+', '-': '-', '*': '*', '/': '/']
    private static final Set<String> CMP = ['>', '>=', '<', '<=', '==', '!='] as Set
    private static final Map<String, String> FLIP = ['>': '<', '>=': '<=', '<': '>', '<=': '>=', '==': '==', '!=': '!=']

    /** a string constant, while parsing: it must end up compared with a column (a StrPred) */
    @groovy.transform.TupleConstructor
    private static class StrLit extends Expr {
        String value
        boolean isPredicate() { false }
        void collectColumns(Set<String> into) {}
        String toString() { "'$value'" }
    }

    static Expr parse(String text) { parse(text, [:]) }

    /**
     * As {@link #parse(String)}, with some names bound to values rather than columns: a Groovy
     * closure's captured locals ({@link ClosureSource}): numbers, null, strings (compared with a
     * string column) and {@code java.time.LocalDate}s (compared with a DATE column).
     */
    static Expr parse(String text, Map<String, ?> bound) {
        List<ASTNode> nodes = new AstBuilder().buildFromString(CompilePhase.CONVERSION, true, text)
        def block = (BlockStatement) nodes[0]
        def stmt = block.statements.last()
        if (!(stmt instanceof ExpressionStatement)) throw new IllegalArgumentException("Not an expression: $text")
        fromAst(((ExpressionStatement) stmt).expression, bound)
    }

    /**
     * An expression from Groovy syntax already parsed: the string form's tree, or a closure's body
     * as the compiler sees it (xolve-groovy checks a closure's body with this at compile time).
     */
    static Expr fromAst(Expression e, Map<String, ?> bound) {
        def x = convert(e, bound)
        Rewrites.transform(x) { Expr n ->
            if (n instanceof StrLit) throw new IllegalArgumentException("a string (${n}) can only be compared with a column")
            null
        }
        x
    }

    private static Expr convert(Expression e, Map<String, ?> bound) {
        switch (e) {
            // before BooleanExpression: a NotExpression is one, and that case would drop the negation
            case NotExpression:
                return new Not(convert(((NotExpression) e).expression, bound))
            case BooleanExpression:
                return convert(((BooleanExpression) e).expression, bound)
            case VariableExpression:
                String name = ((VariableExpression) e).name
                if (bound.containsKey(name)) {
                    def v = bound[name]
                    if (v == null || v instanceof Number) return new Lit((Number) v)
                    if (v instanceof CharSequence) return new StrLit(v.toString())
                    if (v instanceof java.time.LocalDateTime) return TimeFn.literal((java.time.LocalDateTime) v)
                    if (v instanceof java.time.LocalDate) return new Lit((int) ((java.time.LocalDate) v).toEpochDay(), 'int')
                    throw new IllegalArgumentException("$name is a ${v.getClass().simpleName}: only numbers, strings and dates can be used from a variable")
                }
                return new Col(name)
            case ConstantExpression:
                def v = ((ConstantExpression) e).value
                if (v == null || v instanceof Number) return new Lit((Number) v)
                if (v instanceof String) return new StrLit((String) v)
                throw new IllegalArgumentException("Unsupported literal: $v")
            case UnaryMinusExpression:
                return convert(((UnaryMinusExpression) e).expression, bound).negative()
            case ElvisOperatorExpression:
                throw new IllegalArgumentException('?: is not supported, use coalesce-style CASE')
            case TernaryExpression:
                def t = (TernaryExpression) e
                return new Case([convert(t.booleanExpression, bound)], [convert(t.trueExpression, bound)], convert(t.falseExpression, bound))
            case MethodCallExpression:
                def m = (MethodCallExpression) e
                if (!m.implicitThis) return stringMethod(m, bound)
                def args = ((TupleExpression) m.arguments).expressions.collect { convert(it, bound) }
                if (m.methodAsString == 'date' && args.size() == 1 && args[0] instanceof StrLit) {
                    return new Lit((int) java.time.LocalDate.parse(((StrLit) args[0]).value).toEpochDay(), 'int')
                }
                if (m.methodAsString == 'timestamp' && args.size() == 1 && args[0] instanceof StrLit) {
                    return TimeFn.literal(java.time.LocalDateTime.parse(((StrLit) args[0]).value.trim().replace(' ', 'T')))
                }
                if (m.methodAsString == 'instant' && args.size() == 1 && args[0] instanceof StrLit) {
                    return TimeFn.instantOf(java.time.OffsetDateTime.parse(((StrLit) args[0]).value.trim().replace(' ', 'T')).toInstant())
                }
                // of a DATE or a TIMESTAMP: which it is, the kernel's columns say (TimeFn.resolve)
                if (m.methodAsString in DateFn.PARTS && args.size() == 1) return DateFn.part(m.methodAsString, args[0])
                if (m.methodAsString in TimeFn.TIME_PARTS && args.size() == 1) return new DateFn(m.methodAsString, [args[0]])
                if (m.methodAsString == 'trunc' && args.size() == 2 && args[1] instanceof StrLit) {
                    String unit = ((StrLit) args[1]).value
                    return unit in TimeFn.TIME_PARTS + ['day'] ? new DateFn("trunc_$unit".toString(), [args[0]]) : DateFn.trunc(unit, args[0])
                }
                if (m.methodAsString == 'isNull' && args.size() == 1) return args[0].isNull()
                if (m.methodAsString == 'isNotNull' && args.size() == 1) return args[0].isNotNull()
                return Exprs.call(m.methodAsString, *args)
            case BinaryExpression:
                return binary((BinaryExpression) e, bound)
            default:
                throw new IllegalArgumentException("Unsupported syntax: ${e.text} (${e.getClass().simpleName})")
        }
    }

    private static Expr binary(BinaryExpression b, Map<String, ?> bound) {
        String op = b.operation.text
        if (op in CMP && isNull(b.rightExpression)) {
            if (op == '==') return convert(b.leftExpression, bound).isNull()
            if (op == '!=') return convert(b.leftExpression, bound).isNotNull()
        }
        if (op == 'in') return inList(b, bound)
        def l = convert(b.leftExpression, bound)
        def r = convert(b.rightExpression, bound)
        if (l instanceof StrLit || r instanceof StrLit) {
            if (!(op in CMP)) throw new IllegalArgumentException("a string can only be compared with a column, not used with $op: ${b.text}")
            if (l instanceof Col && r instanceof StrLit) return new StrPred(((Col) l).name, op, [((StrLit) r).value])
            if (r instanceof Col && l instanceof StrLit) return new StrPred(((Col) r).name, FLIP[op], [((StrLit) l).value])
            throw new IllegalArgumentException("a string can only be compared with a column: ${b.text}")
        }
        if (ARITH.containsKey(op)) return new Arith(op, l, r)
        if (op in CMP) return new Cmp(op, l, r)
        if (op == '&&') return new Logic('and', l, r)
        if (op == '||') return new Logic('or', l, r)
        throw new IllegalArgumentException("Unsupported operator: $op")
    }

    /** {@code column in ['a', 'b']} */
    private static Expr inList(BinaryExpression b, Map<String, ?> bound) {
        def col = convert(b.leftExpression, bound)
        if (!(col instanceof Col) || !(b.rightExpression instanceof ListExpression)) {
            throw new IllegalArgumentException("Unsupported: ${b.text} (in needs a column and a list of strings)")
        }
        def values = ((ListExpression) b.rightExpression).expressions.collect { Expression x ->
            def v = convert(x, bound)
            if (!(v instanceof StrLit)) throw new IllegalArgumentException("Unsupported: ${b.text} (in takes a list of strings)")
            ((StrLit) v).value
        }
        new StrPred(((Col) col).name, 'in', values)
    }

    /** column.startsWith('x'), endsWith, contains, like('pattern') */
    private static Expr stringMethod(MethodCallExpression m, Map<String, ?> bound) {
        def target = m.objectExpression instanceof VariableExpression ? convert(m.objectExpression, bound) : null
        def args = ((TupleExpression) m.arguments).expressions.collect { convert(it, bound) }
        if (target instanceof Col && args.size() == 1 && args[0] instanceof StrLit) {
            String v = ((StrLit) args[0]).value
            String escaped = v.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_')
            String name = ((Col) target).name
            switch (m.methodAsString) {
                case 'startsWith': return new StrPred(name, 'like', [escaped + '%'])
                case 'endsWith': return new StrPred(name, 'like', ['%' + escaped])
                case 'contains': return new StrPred(name, 'like', ['%' + escaped + '%'])
                case 'like': return new StrPred(name, 'like', [v])
            }
        }
        throw new IllegalArgumentException("Unsupported call: ${m.text}")
    }

    private static boolean isNull(Expression e) {
        e instanceof ConstantExpression && ((ConstantExpression) e).nullExpression
    }
}
