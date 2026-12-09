package org.apache.xolve.expr

import groovy.transform.CompileStatic

/** Static factories for the expression DSL: {@code import static org.apache.xolve.expr.Exprs.*} */
@CompileStatic
class Exprs {
    static Col col(String name) { new Col(name) }

    static Lit lit(Number value) { new Lit(value) }

    static Expr call(String function, Object... args) {
        if (!Functions.has(function)) throw new UnsupportedOperationException("Unknown function '$function'")
        new Call(function, args.collect { Expr.lift(it) })
    }

    static Expr sqrt(Object e) { call('sqrt', e) }

    static Expr abs(Object e) { call('abs', e) }

    static Expr least(Object a, Object b) { call('least', a, b) }

    static Expr greatest(Object a, Object b) { call('greatest', a, b) }

    static Case when(Object cond, Object value) {
        new Case([Expr.lift(cond)], [Expr.lift(value)], null)
    }

    /** Parse Groovy-syntax expression text, e.g. {@code 'price > 10 && qty != null'} */
    static Expr expr(String text) { ExprParser.parse(text) }
}
