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
package xolve.flink

import groovy.transform.CompileStatic
import org.apache.arrow.vector.types.pojo.Field
import org.apache.flink.table.accelerator.*
import org.apache.flink.table.types.logical.LogicalType
import org.apache.flink.table.types.logical.LogicalTypeRoot
import org.apache.flink.table.types.logical.RowType
import xolve.expr.*
import xolve.memory.DeviceColumn

/**
 * Flink's device-neutral accelerator IR to Xolve's expression IR, typed exactly as Flink types it.
 * <p>
 * Every node carries Flink's logical type, and the translation reproduces it: FLOAT arithmetic stays
 * float, SQRT(FLOAT) is computed in double because Flink's SQRT returns DOUBLE, a FLOAT compared
 * with a DOUBLE is widened as Java would. Where Xolve would compute something differently from
 * Flink's own generated code, the subtree is refused with the reason, and Flink keeps its CPU
 * operator:
 * <ul>
 *   <li>integer arithmetic (Flink wraps on overflow; Xolve's kernels do arithmetic in float/double)</li>
 *   <li>casts to INT, integer division, MOD, REGEXP, user-defined functions</li>
 *   <li>a computed column of any type but FLOAT, DOUBLE or BOOLEAN (any type may be passed through)</li>
 *   <li>a filter using a function whose device implementation may differ from java.lang.Math: it
 *   could select different rows (see Functions.DRIFT_SENSITIVE)</li>
 * </ul>
 * Nullable columns are fine: Xolve evaluates SQL three-valued logic.
 */
@CompileStatic
class FlinkIrTranslator {
    /** thrown with a human-readable reason when a subtree can't be served faithfully */
    @CompileStatic
    static class Refused extends RuntimeException {
        Refused(String reason) { super(reason, null, false, false) }
    }

    /** the translated subtree; serializable, it travels to the TaskManagers as the plan payload */
    @CompileStatic
    static class Translation implements Serializable {
        RowType inputType
        RowType outputType
        /** input field index -> kernel type, for the fields a kernel reads */
        Map<Integer, String> deviceInputs = new TreeMap<>()
        Expr filter
        /** output name (o0, o1...) -> expression, for computed outputs */
        Map<String, Expr> computed = new LinkedHashMap<>()
        /** per output column: the input index passed through unchanged, or -1 if computed */
        List<Integer> passthrough = []

        static String col(int index) { "f$index" }

        Map<String, Field> deviceSchema() {
            deviceInputs.collectEntries { Integer i, String type ->
                [col(i), DeviceColumn.ofKernelType(col(i), type, inputType.getTypeAt(i).nullable)]
            } as Map<String, Field>
        }

        String toString() {
            "filter ${filter ?: '-'}, compute ${computed ?: '-'}, pass ${passthrough.findAll { it >= 0 }}"
        }
    }

    static boolean approximatePredicates = Boolean.getBoolean('xolve.approximatePredicates')

    static Translation translate(AccelNode node) {
        def t = new Translation(outputType: node.outputType())
        AccelNode below = node
        List<AccelExpression> projections = null
        if (node instanceof AccelProject) {
            projections = ((AccelProject) node).projections()
            below = node.inputs()[0]
        }
        AccelExpression condition = null
        if (below instanceof AccelFilter) {
            condition = ((AccelFilter) below).condition()
            below = below.inputs()[0]
        }
        if (!(below instanceof AccelInput)) throw new Refused("only Calc (project/filter over the operator input) is served, not ${below.getClass().simpleName}")
        t.inputType = below.outputType()
        def tr = new FlinkIrTranslator(t)

        if (condition != null) {
            def c = tr.expr(condition)
            if (c.type != 'bool') throw new Refused('filter is not a predicate')
            def drifting = firstDriftSensitive(c.expr)
            if (drifting && !approximatePredicates) {
                throw new Refused("the filter uses ${drifting.toUpperCase()}, whose device result may differ from java.lang.Math and so select different rows")
            }
            t.filter = c.expr
        }
        if (projections == null) {
            (0..<t.inputType.fieldCount).each { t.passthrough << it }
        } else {
            projections.eachWithIndex { AccelExpression p, int j ->
                if (p instanceof AccelInputRef) {
                    t.passthrough << ((AccelInputRef) p).index()
                    return
                }
                String want = kernelType(p.outputType())
                if (!(want in ['float', 'double', 'bool'])) throw new Refused("computed column of type ${p.outputType()}")
                t.passthrough << -1
                t.computed["o$j".toString()] = tr.fit(tr.expr(p), want).expr
            }
        }
        if (!t.computed && t.filter == null) throw new Refused('nothing to compute')
        t
    }

    // ---- expressions ----

    @CompileStatic
    private static class Typed {
        final Expr expr
        final String type   // 'int', 'float', 'double' or 'bool'
        Typed(Expr expr, String type) { this.expr = expr; this.type = type }
    }

    private final Translation t

    private FlinkIrTranslator(Translation t) { this.t = t }

    static String kernelType(LogicalType type) {
        switch (type.typeRoot) {
            case LogicalTypeRoot.FLOAT: return 'float'
            case LogicalTypeRoot.DOUBLE: return 'double'
            case LogicalTypeRoot.INTEGER: return 'int'
            case LogicalTypeRoot.BOOLEAN: return 'bool'
            default: return null
        }
    }

    /** Xolve's arithmetic type: the wider operand, int with int done in float */
    private static String wider(String a, String b) { a == 'double' || b == 'double' ? 'double' : 'float' }

    private Typed fit(Typed x, String want) {
        if (x.type == want) return x
        if (want == 'bool' || x.type == 'bool') throw new Refused("can't convert ${x.type} to $want")
        new Typed(new Cast(x.expr, want), want)
    }

    private Typed expr(AccelExpression x) {
        if (x instanceof AccelInputRef) {
            int i = ((AccelInputRef) x).index()
            String type = kernelType(t.inputType.getTypeAt(i))
            if (type == null || type == 'bool') throw new Refused("column ${t.inputType.fieldNames[i]} of type ${t.inputType.getTypeAt(i)} can't be read on the device")
            t.deviceInputs[i] = type
            return new Typed(new Col(Translation.col(i)), type)
        }
        if (x instanceof AccelLiteral) {
            def value = ((AccelLiteral) x).value()
            String type = kernelType(x.outputType())
            // an exact numeric literal such as 51.5 is DECIMAL; in floating-point arithmetic Flink's
            // generated code uses its double value, so that is what the kernel gets too
            if (x.outputType().typeRoot == LogicalTypeRoot.DECIMAL && (value == null || value instanceof Number)) {
                return new Typed(new Lit(value == null ? null : (Number) ((Number) value).doubleValue(), 'double'), 'double')
            }
            if (type == null) throw new Refused("literal of type ${x.outputType()}")
            if (type == 'bool') return new Typed(new PredLit((Boolean) value), 'bool')
            if (value != null && !(value instanceof Number)) throw new Refused("literal $value")
            return new Typed(new Lit((Number) value, type), type)
        }
        if (x instanceof AccelCall) return call((AccelCall) x)
        throw new Refused("${x.getClass().simpleName} is not supported")
    }

    private Typed call(AccelCall c) {
        List<AccelExpression> ops = c.operands()
        String out = kernelType(c.outputType())
        switch (c.function()) {
            case AccelFunction.PLUS: return arith('+', ops, out)
            case AccelFunction.MINUS: return arith('-', ops, out)
            case AccelFunction.TIMES: return arith('*', ops, out)
            // Flink divides floating point values as Java does: x / 0.0 is Infinity or NaN, not NULL
            case AccelFunction.DIVIDE: return arith('/ieee', ops, out)
            case AccelFunction.NEGATE:
                def v = numeric(ops[0])
                if (v.type == 'int') throw new Refused('integer negation')
                return fit(new Typed(new Arith('*', v.expr, new Lit(-1, v.type)), v.type), out)
            case AccelFunction.EQUALS: return cmp('==', ops)
            case AccelFunction.NOT_EQUALS: return cmp('!=', ops)
            case AccelFunction.LESS_THAN: return cmp('<', ops)
            case AccelFunction.LESS_OR_EQUAL: return cmp('<=', ops)
            case AccelFunction.GREATER_THAN: return cmp('>', ops)
            case AccelFunction.GREATER_OR_EQUAL: return cmp('>=', ops)
            case AccelFunction.AND: return logic('and', ops)
            case AccelFunction.OR: return logic('or', ops)
            case AccelFunction.NOT:
                return new Typed(new Not(predicate(ops[0])), 'bool')
            case AccelFunction.IS_NULL: return new Typed(new IsNull(expr(ops[0]).expr, false), 'bool')
            case AccelFunction.IS_NOT_NULL: return new Typed(new IsNull(expr(ops[0]).expr, true), 'bool')
            case AccelFunction.ABS: return function('abs', ops, out)
            case AccelFunction.SQRT: return function('sqrt', ops, out)
            case AccelFunction.EXP: return function('exp', ops, out)
            case AccelFunction.LN: return function('ln', ops, out)
            case AccelFunction.POWER: return function('pow', ops, out)
            case AccelFunction.SIN: return function('sin', ops, out)
            case AccelFunction.COS: return function('cos', ops, out)
            case AccelFunction.TAN: return function('tan', ops, out)
            case AccelFunction.ASIN: return function('asin', ops, out)
            case AccelFunction.ACOS: return function('acos', ops, out)
            case AccelFunction.ATAN: return function('atan', ops, out)
            case AccelFunction.TANH: return function('tanh', ops, out)
            case AccelFunction.FLOOR: return function('floor', ops, out)
            case AccelFunction.CEIL: return function('ceil', ops, out)
            case AccelFunction.SIGN: return function('sign', ops, out)
            case AccelFunction.LEAST: return nary('least', ops, out)
            case AccelFunction.GREATEST: return nary('greatest', ops, out)
            case AccelFunction.CAST:
                def v = expr(ops[0])
                if (!(out in ['float', 'double'])) throw new Refused("CAST to ${c.outputType()}")
                if (v.type == 'bool') throw new Refused('CAST from BOOLEAN')
                return fit(v, out)
            default:
                throw new Refused("${c.function()} is not supported")
        }
    }

    private Typed numeric(AccelExpression x) {
        def v = expr(x)
        if (v.type == 'bool') throw new Refused('a boolean used as a number')
        v
    }

    private Expr predicate(AccelExpression x) {
        def v = expr(x)
        if (v.type != 'bool') throw new Refused('a number used as a boolean')
        v.expr
    }

    private Typed arith(String op, List<AccelExpression> ops, String out) {
        if (out == 'int' || out == null) throw new Refused("arithmetic producing ${out ?: 'a non-numeric type'} (integer arithmetic wraps in Flink)")
        def l = numeric(ops[0]), r = numeric(ops[1])
        fit(new Typed(new Arith(op, l.expr, r.expr), wider(l.type, r.type)), out)
    }

    private Typed cmp(String op, List<AccelExpression> ops) {
        new Typed(new Cmp(op, numeric(ops[0]).expr, numeric(ops[1]).expr), 'bool')
    }

    private Typed logic(String op, List<AccelExpression> ops) {
        Expr e = predicate(ops[0])
        for (int i = 1; i < ops.size(); i++) e = new Logic(op, e, predicate(ops[i]))
        new Typed(e, 'bool')
    }

    /** computed in Flink's result type: SQRT(FLOAT) is DOUBLE in Flink, so the argument is widened first */
    private Typed function(String name, List<AccelExpression> ops, String out) {
        if (!(out in ['float', 'double'])) throw new Refused("$name returning ${out ?: 'a non-numeric type'}")
        def args = ops.collect { fit(numeric(it), out).expr }
        new Typed(new Call(name, args, out), out)
    }

    private Typed nary(String name, List<AccelExpression> ops, String out) {
        if (!(out in ['float', 'double'])) throw new Refused("${name.toUpperCase()} returning ${out ?: 'a non-numeric type'}")
        Expr e = fit(numeric(ops[0]), out).expr
        for (int i = 1; i < ops.size(); i++) e = new Call(name, [e, fit(numeric(ops[i]), out).expr], out)
        new Typed(e, out)
    }

    private static String firstDriftSensitive(Expr e) {
        switch (e) {
            case Call:
                def c = (Call) e
                if (c.function in Functions.DRIFT_SENSITIVE) return c.function
                return c.args.findResult { firstDriftSensitive(it) }
            case Arith: return firstDriftSensitive(((Arith) e).left) ?: firstDriftSensitive(((Arith) e).right)
            case Cmp: return firstDriftSensitive(((Cmp) e).left) ?: firstDriftSensitive(((Cmp) e).right)
            case Logic: return firstDriftSensitive(((Logic) e).left) ?: firstDriftSensitive(((Logic) e).right)
            case Not: return firstDriftSensitive(((Not) e).operand)
            case IsNull: return firstDriftSensitive(((IsNull) e).operand)
            case Cast: return firstDriftSensitive(((Cast) e).operand)
            case Case:
                def c = (Case) e
                return (c.conditions + c.values + (c.otherwise ? [c.otherwise] : [])).findResult { firstDriftSensitive((Expr) it) }
            default: return null
        }
    }
}
