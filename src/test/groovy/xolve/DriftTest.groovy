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
package xolve

import xolve.ai.FraudModel
import xolve.codegen.KernelGenerator
import xolve.exec.TornadoBackend
import xolve.expr.Call
import xolve.expr.Expr
import xolve.expr.ExprParser
import xolve.expr.Exprs
import xolve.expr.Simplifier
import org.junit.jupiter.api.Test

/**
 * Which kernels may drift on the device: a call to SIN, EXP, POW... (Functions.DRIFT_SENSITIVE) in a
 * user's expression keeps the kernel on the CPU unless drift is allowed; a model's calls
 * (Exprs.model) are allowed by default.
 */
class DriftTest {
    /** what of a kernel's cost is for dates and times */
    @Test
    void dateWorkIsCountedApart() {
        def hour = xolve.expr.TimeFn.part('hour', xolve.expr.TimeFn.local(new xolve.expr.Col('ts'), 'America/New_York'))
        def sin = new xolve.expr.Call('sin', [(xolve.expr.Expr) new xolve.expr.Col('x')])
        def both = new xolve.expr.Arith('*', new xolve.expr.Cast(hour, 'float'), sin)
        int all = xolve.codegen.KernelGenerator.cost(both), times = xolve.codegen.KernelGenerator.timeCost(both)
        assert times > 20 && all - times < 25 && all - times >= 17
        assert xolve.codegen.KernelGenerator.timeCost(sin) == 0 && xolve.codegen.KernelGenerator.timeCost(null) == 0
    }

    @Test
    void aUsersTrigFunctionDrifts() {
        assert KernelGenerator.drift(ExprParser.parse('sin(price) * 2 + qty')) == 'sin'
        assert KernelGenerator.drift(ExprParser.parse('price > 2 ? exp(qty) : 0')) == 'exp'
        assert KernelGenerator.drift(ExprParser.parse('sqrt(price * price + qty * qty)')) == null   // rounded exactly, as the JVM does
    }

    @Test
    void aModelsCallsDontCount() {
        Expr score = FraudModel.load().expr()
        assert KernelGenerator.drift(score) == null
        assert calls(score).every { it.model } && calls(score)*.function.toSet().containsAll(['exp', 'tanh', 'ln'])
        // the mark survives simplification
        assert KernelGenerator.drift(Simplifier.simplify(score)) == null
        // and a user's call beside a model's still counts
        Expr mixed = ExprParser.parse('cos(price) + 1')
        assert KernelGenerator.drift(Exprs.model(ExprParser.parse('tanh(price)'))) == null
        assert KernelGenerator.drift(mixed) == 'cos'
    }

    @Test
    void driftIsOffByDefault() {
        assert !new TornadoBackend().allowDrift
    }

    private static List<Call> calls(Expr e) {
        List<Call> out = []
        def walk
        walk = { Expr x ->
            if (x instanceof Call) { out << (Call) x; ((Call) x).args.each { walk(it) } }
            else x.properties.values().each { v ->
                if (v instanceof Expr) walk(v)
                else if (v instanceof List) v.each { if (it instanceof Expr) walk(it) }
            }
        }
        walk(e)
        out
    }
}
