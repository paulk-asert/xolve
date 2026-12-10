package org.apache.xolve

import org.apache.xolve.ai.FraudModel
import org.apache.xolve.codegen.KernelGenerator
import org.apache.xolve.exec.TornadoBackend
import org.apache.xolve.expr.Call
import org.apache.xolve.expr.Expr
import org.apache.xolve.expr.ExprParser
import org.apache.xolve.expr.Exprs
import org.apache.xolve.expr.Simplifier
import org.junit.jupiter.api.Test

/**
 * Which kernels may drift on the device: a call to SIN, EXP, POW... (Functions.DRIFT_SENSITIVE) in a
 * user's expression keeps the kernel on the CPU unless drift is allowed; a model's calls
 * (Exprs.model) are allowed by default.
 */
class DriftTest {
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
