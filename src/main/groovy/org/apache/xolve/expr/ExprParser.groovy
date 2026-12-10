package org.apache.xolve.expr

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
 */
@CompileStatic
class ExprParser {
    private static final Map<String, String> ARITH = ['+': '+', '-': '-', '*': '*', '/': '/']
    private static final Set<String> CMP = ['>', '>=', '<', '<=', '==', '!='] as Set

    static Expr parse(String text) { parse(text, [:]) }

    /**
     * As {@link #parse(String)}, with some names bound to values rather than columns: a Groovy
     * closure's captured locals ({@link ClosureSource}). Only numbers (and null) can be bound.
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
    static Expr fromAst(Expression e, Map<String, ?> bound) { convert(e, bound) }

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
                    throw new IllegalArgumentException("$name is a ${v.getClass().simpleName}: only numbers can be used from a variable")
                }
                return new Col(name)
            case ConstantExpression:
                def v = ((ConstantExpression) e).value
                if (v == null || v instanceof Number) return new Lit((Number) v)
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
                if (!m.implicitThis) throw new IllegalArgumentException("Unsupported call: ${m.text}")
                def args = ((TupleExpression) m.arguments).expressions.collect { convert(it, bound) }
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
        def l = convert(b.leftExpression, bound)
        def r = convert(b.rightExpression, bound)
        if (ARITH.containsKey(op)) return new Arith(op, l, r)
        if (op in CMP) return new Cmp(op, l, r)
        if (op == '&&') return new Logic('and', l, r)
        if (op == '||') return new Logic('or', l, r)
        throw new IllegalArgumentException("Unsupported operator: $op")
    }

    private static boolean isNull(Expression e) {
        e instanceof ConstantExpression && ((ConstantExpression) e).nullExpression
    }
}
