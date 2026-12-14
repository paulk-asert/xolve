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

/** Static factories for the expression DSL: {@code import static xolve.expr.Exprs.*} */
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

    /**
     * Marks an expression as a model's (a trained network compiled into Xolve expressions): its
     * functions may then drift on the device from java.lang.Math in their last bits by default, where
     * other expressions keep such functions off the GPU unless {@code -Dxolve.allowDrift=true}.
     * Marks in place; returns the expression.
     */
    static <T extends Expr> T model(T e) {
        switch (e) {
            case Call: def c = (Call) e; c.model = true; c.args.each { model(it) }; break
            case Cast: model(((Cast) e).operand); break
            case Arith: model(((Arith) e).left); model(((Arith) e).right); break
            case Cmp: model(((Cmp) e).left); model(((Cmp) e).right); break
            case Logic: model(((Logic) e).left); model(((Logic) e).right); break
            case Not: model(((Not) e).operand); break
            case IsNull: model(((IsNull) e).operand); break
            case Case:
                def c = (Case) e
                (c.conditions + c.values).each { model(it) }
                if (c.otherwise) model(c.otherwise)
                break
        }
        e
    }

    /** Parse Groovy-syntax expression text, e.g. {@code 'price > 10 && qty != null'} */
    static Expr expr(String text) { ExprParser.parse(text) }
}
