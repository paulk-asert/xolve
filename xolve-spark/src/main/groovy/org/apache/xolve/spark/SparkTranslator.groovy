package org.apache.xolve.spark

import groovy.transform.CompileStatic
import org.apache.arrow.vector.types.pojo.Field
import org.apache.spark.sql.catalyst.expressions.*
import org.apache.spark.sql.types.*
import org.apache.xolve.expr.Arith
import org.apache.xolve.expr.Case
import org.apache.xolve.expr.Cast as XCast
import org.apache.xolve.expr.Cmp
import org.apache.xolve.expr.Col
import org.apache.xolve.expr.Expr
import org.apache.xolve.expr.Functions
import org.apache.xolve.expr.IsNull as XIsNull
import org.apache.xolve.expr.Lit
import org.apache.xolve.expr.Logic
import org.apache.xolve.expr.Not as XNot
import org.apache.xolve.expr.PredLit
import org.apache.xolve.memory.DeviceColumn
import scala.jdk.javaapi.CollectionConverters

/**
 * Catalyst expressions to Xolve's IR, typed as Spark types them, for a Project and/or Filter over a
 * columnar child. Whatever would not give Spark's answer is refused with the reason, and Spark keeps
 * its own operator:
 * <ul>
 *   <li>integer and decimal arithmetic (Spark wraps or fails on overflow; Xolve computes in float/double)</li>
 *   <li>division in ANSI mode (Spark's default since 4.0): division by zero must raise an error.
 *   Outside ANSI mode x / 0 is NULL, which is what Xolve's '/' does</li>
 *   <li>LOG with a base (LN is translated as CASE WHEN x > 0 THEN ln(x) END: NULL for x <= 0, as
 *   in Spark), LEAST/GREATEST (Spark skips NULLs), casts to integers</li>
 *   <li>a filter using a function whose device result may differ from java.lang.Math</li>
 * </ul>
 * Floating point comparisons use Spark's total order (NaN = NaN, NaN above everything).
 */
@CompileStatic
class SparkTranslator {
    @CompileStatic
    static class Refused extends RuntimeException {
        Refused(String reason) { super(reason, null, false, false) }
    }

    /** the translated Project/Filter; serializable, it travels to the executors with the plan */
    @CompileStatic
    static class Translation implements Serializable {
        /** the child's columns: Spark type and nullability, by position */
        List<DataType> inputTypes = []
        List<Boolean> inputNullable = []
        List<String> inputNames = []
        Map<Integer, String> deviceInputs = new TreeMap<>()
        Expr filter
        Map<String, Expr> computed = new LinkedHashMap<>()
        /** per output column: the input position passed through, or -1 if computed (name o<j>) */
        List<Integer> passthrough = []
        List<DataType> outputTypes = []

        static String col(int i) { "f$i" }

        Map<String, Field> deviceSchema() {
            deviceInputs.collectEntries { Integer i, String type -> [col(i), DeviceColumn.ofKernelType(col(i), type, inputNullable[i])] } as Map<String, Field>
        }

        String toString() {
            def names = { Expr e -> e.toString().replaceAll(/f(\d+)/) { List<String> m -> inputNames[m[1] as int] } }
            [filter ? "filter ${names(filter)}" : null, computed ? "compute ${computed.collect { k, v -> names(v) }}" : null].findAll().join(', ')
        }
    }

    static Translation translate(List<NamedExpression> projectList, Expression condition, List<Attribute> input, boolean ansi) {
        def t = new Translation()
        input.each { Attribute a ->
            t.inputTypes << a.dataType()
            t.inputNullable << a.nullable()
            t.inputNames << a.name()
        }
        def tr = new SparkTranslator(t, input, ansi)
        if (condition != null) {
            def c = tr.expr(condition)
            if (c.type != 'bool') throw new Refused('filter is not a predicate')
            def drifting = drift(c.expr)
            if (drifting) throw new Refused("the filter uses ${drifting.toUpperCase()}, whose device result may differ from java.lang.Math and so select different rows")
            t.filter = c.expr
        }
        projectList.eachWithIndex { NamedExpression ne, int j ->
            Expression e = ne instanceof Alias ? ((Alias) ne).child() : (Expression) ne
            t.outputTypes << e.dataType()
            if (e instanceof AttributeReference) {
                t.passthrough << tr.indexOf((AttributeReference) e)
                return
            }
            String want = kernelType(e.dataType())
            if (!(want in ['float', 'double', 'bool'])) throw new Refused("computed column of type ${e.dataType().simpleString()}")
            t.passthrough << -1
            t.computed["o$j".toString()] = tr.fit(tr.expr(e), want).expr
        }
        if (!t.computed && t.filter == null) throw new Refused('nothing to compute')
        if (t.filter != null) {
            def unsupported = t.outputTypes.find { !compactable(it) }
            if (unsupported) throw new Refused("compacting a filtered column of type ${unsupported.simpleString()}")
        }
        t
    }

    static boolean compactable(DataType t) {
        t instanceof BooleanType || t instanceof ByteType || t instanceof ShortType || t instanceof IntegerType ||
                t instanceof LongType || t instanceof FloatType || t instanceof DoubleType || t instanceof StringType ||
                t instanceof DateType || t instanceof TimestampType || t instanceof TimestampNTZType
    }

    static String kernelType(DataType t) {
        t instanceof FloatType ? 'float' : t instanceof DoubleType ? 'double' : t instanceof IntegerType ? 'int' : t instanceof BooleanType ? 'bool' : null
    }

    // ---- expressions ----

    @CompileStatic
    private static class Typed {
        final Expr expr
        final String type
        Typed(Expr expr, String type) { this.expr = expr; this.type = type }
    }

    private final Translation t
    private final List<Attribute> input
    private final boolean ansi

    private SparkTranslator(Translation t, List<Attribute> input, boolean ansi) {
        this.t = t
        this.input = input
        this.ansi = ansi
    }

    private int indexOf(AttributeReference a) {
        int i = input.findIndexOf { Attribute x -> x.exprId() == a.exprId() }
        if (i < 0) throw new Refused("unbound column ${a.name()}")
        i
    }

    private Typed fit(Typed x, String want) {
        if (x.type == want) return x
        if (want == 'bool' || x.type == 'bool') throw new Refused("can't convert ${x.type} to $want")
        new Typed(new XCast(x.expr, want), want)
    }

    private Typed numeric(Expression e) {
        def v = expr(e)
        if (v.type == 'bool') throw new Refused('a boolean used as a number')
        v
    }

    private Expr predicate(Expression e) {
        def v = expr(e)
        if (v.type != 'bool') throw new Refused('a number used as a boolean')
        v.expr
    }

    private Typed expr(Expression e) {
        String out = kernelType(e.dataType())
        switch (e) {
            case AttributeReference:
                int i = indexOf((AttributeReference) e)
                if (out == null || out == 'bool') throw new Refused("column ${((AttributeReference) e).name()} of type ${e.dataType().simpleString()} can't be read on the device")
                t.deviceInputs[i] = out
                return new Typed(new Col(Translation.col(i)), out)
            case Literal:
                def value = ((Literal) e).value()
                if (out == 'bool') return new Typed(new PredLit((Boolean) value), 'bool')
                if (out == null) throw new Refused("literal of type ${e.dataType().simpleString()}")
                return new Typed(new Lit((Number) value, out), out)
            case Add: return arith('+', (BinaryArithmetic) e, out)
            case Subtract: return arith('-', (BinaryArithmetic) e, out)
            case Multiply: return arith('*', (BinaryArithmetic) e, out)
            case Divide:
                if (ansi) throw new Refused('division in ANSI mode (division by zero must raise an error)')
                return arith('/', (BinaryArithmetic) e, out)   // Spark outside ANSI: x / 0 is NULL, as Xolve's '/'
            case UnaryMinus:
                def v = numeric(((UnaryMinus) e).child())
                if (v.type == 'int') throw new Refused('integer negation')
                return new Typed(new Arith('*', v.expr, new Lit(-1, v.type)), v.type)
            case EqualTo: return cmp('==', (BinaryComparison) e)
            case LessThan: return cmp('<', (BinaryComparison) e)
            case LessThanOrEqual: return cmp('<=', (BinaryComparison) e)
            case GreaterThan: return cmp('>', (BinaryComparison) e)
            case GreaterThanOrEqual: return cmp('>=', (BinaryComparison) e)
            case And: return new Typed(new Logic('and', predicate(((And) e).left()), predicate(((And) e).right())), 'bool')
            case Or: return new Typed(new Logic('or', predicate(((Or) e).left()), predicate(((Or) e).right())), 'bool')
            case Not: return new Typed(new XNot(predicate(((Not) e).child())), 'bool')
            case IsNull: return new Typed(new XIsNull(expr(((IsNull) e).child()).expr, false), 'bool')
            case IsNotNull: return new Typed(new XIsNull(expr(((IsNotNull) e).child()).expr, true), 'bool')
            case If:
                def i = (If) e
                return caseOf([i.predicate()], [i.trueValue()], i.falseValue(), out)
            case CaseWhen:
                def cw = (CaseWhen) e
                def branches = CollectionConverters.asJava(cw.branches())
                return caseOf(branches.collect { it._1() }, branches.collect { it._2() }, cw.elseValue().isDefined() ? cw.elseValue().get() : null, out)
            case org.apache.spark.sql.catalyst.expressions.Cast:
                def c = (org.apache.spark.sql.catalyst.expressions.Cast) e
                if (!(out in ['float', 'double'])) throw new Refused("CAST to ${e.dataType().simpleString()}")
                def from = c.child()
                if (from instanceof Literal && from.dataType() instanceof DecimalType) {
                    def d = ((Literal) from).value()
                    return new Typed(new Lit(d == null ? null : (Number) ((Decimal) d).toDouble(), out), out)
                }
                def v = expr(from)
                if (v.type == 'bool') throw new Refused('CAST from BOOLEAN')
                return fit(v, out)
            case Sqrt: return fn('sqrt', e, out)
            case Exp: return fn('exp', e, out)
            case Pow: return fn('pow', e, out)
            case Sin: return fn('sin', e, out)
            case Cos: return fn('cos', e, out)
            case Tan: return fn('tan', e, out)
            case Asin: return fn('asin', e, out)
            case Acos: return fn('acos', e, out)
            case Atan: return fn('atan', e, out)
            case Tanh: return fn('tanh', e, out)
            case Log:
                // Spark's ln is NULL for x <= 0 (java.lang.Math gives -Infinity or NaN): CASE WHEN x > 0
                // THEN ln(x) END. NaN compares above 0 in Spark's total order, so ln(NaN) is NaN in both
                if (!(out in ['float', 'double'])) throw new Refused("LN returning ${e.dataType().simpleString()}")
                def x = fit(numeric(((Log) e).child()), out).expr
                def positive = new Cmp('>', x, new Lit(0, out), true)
                return new Typed(new Case([(Expr) positive], [(Expr) new org.apache.xolve.expr.Call('ln', [x], out)], null), out)
            case Abs:
                if (!(out in ['float', 'double'])) throw new Refused('integer ABS')
                return fn('abs', e, out)
            default:
                throw new Refused("${e.prettyName().toUpperCase()} is not supported")
        }
    }

    private Typed arith(String op, BinaryArithmetic b, String out) {
        if (!(out in ['float', 'double'])) throw new Refused("${b.symbol()} producing ${b.dataType().simpleString()} (integer and decimal arithmetic must wrap or fail like Spark)")
        def l = numeric(b.left()), r = numeric(b.right())
        String type = l.type == 'double' || r.type == 'double' ? 'double' : 'float'
        fit(new Typed(new Arith(op, l.expr, r.expr), type), out)
    }

    private Typed cmp(String op, BinaryComparison c) {
        new Typed(new Cmp(op, numeric(c.left()).expr, numeric(c.right()).expr, true), 'bool')
    }

    private Typed fn(String name, Expression e, String out) {
        if (!(out in ['float', 'double'])) throw new Refused("$name returning ${e.dataType().simpleString()}")
        def args = CollectionConverters.asJava(e.children()).collect { Expression c -> fit(numeric(c), out).expr }
        new Typed(new org.apache.xolve.expr.Call(name, args, out), out)
    }

    private Typed caseOf(List<Expression> conds, List<Expression> values, Expression otherwise, String out) {
        if (!(out in ['float', 'double', 'bool'])) throw new Refused("CASE returning ${out ?: 'a non-numeric type'}")
        def cs = conds.collect { predicate(it) }
        def vs = values.collect { fit(expr(it), out).expr }
        def other = otherwise == null ? null : fit(expr(otherwise), out).expr
        new Typed(new Case(cs, vs, other), out)
    }

    private static String drift(Expr e) {
        switch (e) {
            case org.apache.xolve.expr.Call:
                def c = (org.apache.xolve.expr.Call) e
                if (c.function in Functions.DRIFT_SENSITIVE) return c.function
                return c.args.findResult { drift(it) }
            case Arith: return drift(((Arith) e).left) ?: drift(((Arith) e).right)
            case Cmp: return drift(((Cmp) e).left) ?: drift(((Cmp) e).right)
            case Logic: return drift(((Logic) e).left) ?: drift(((Logic) e).right)
            case XNot: return drift(((XNot) e).operand)
            case XIsNull: return drift(((XIsNull) e).operand)
            case XCast: return drift(((XCast) e).operand)
            case Case:
                def c = (Case) e
                return (c.conditions + c.values + (c.otherwise ? [c.otherwise] : [])).findResult { drift((Expr) it) }
            default: return null
        }
    }
}
