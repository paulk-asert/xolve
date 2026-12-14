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
package xolve.spark

import xolve.expr.Vectors
import groovy.transform.CompileStatic
import org.apache.arrow.vector.types.pojo.Field
import org.apache.spark.sql.catalyst.expressions.*
import org.apache.spark.sql.types.*
import xolve.expr.Arith
import xolve.expr.Case
import xolve.expr.Cast as XCast
import xolve.expr.Cmp
import xolve.expr.DateFn
import xolve.expr.Rewrites
import xolve.expr.TimeFn
import xolve.expr.Col
import xolve.expr.Expr
import xolve.expr.Functions
import xolve.expr.IsNull as XIsNull
import xolve.expr.Lit
import xolve.expr.Logic
import xolve.expr.LongArith
import xolve.expr.Not as XNot
import xolve.expr.PredLit
import xolve.expr.Shape
import xolve.expr.Spatial
import xolve.expr.StrPred
import xolve.expr.VectorSimilarity
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.ArrayData
import xolve.memory.DeviceColumn
import scala.jdk.javaapi.CollectionConverters

/**
 * Catalyst expressions to Xolve's IR, typed as Spark types them, for a Project and/or Filter over a
 * columnar child. Whatever would not give Spark's answer is refused with the reason, and Spark keeps
 * its own operator:
 * <ul>
 *   <li>integer arithmetic (Spark wraps or fails on overflow), and decimal arithmetic that rounds</li>
 *   <li>division in ANSI mode (Spark's default since 4.0): division by zero must raise an error.
 *   Outside ANSI mode x / 0 is NULL, which is what Xolve's '/' does</li>
 *   <li>LOG with a base (LN is translated as CASE WHEN x > 0 THEN ln(x) END: NULL for x <= 0, as
 *   in Spark), LEAST/GREATEST (Spark skips NULLs), casts to integers</li>
 *   <li>a filter using a function whose device result may differ from java.lang.Math</li>
 * </ul>
 * A DECIMAL is computed as its unscaled value, in 64-bit whole numbers: exactly, or not at all. The
 * batch's largest values say whether that is enough ({@link xolve.expr.LongBounds}); if not, Spark evaluates the
 * batch (§5zz).
 * <p>
 * Dates and times (YEAR, HOUR, DATE_TRUNC, DATE_ADD, ts + INTERVAL, CAST between them) are whole-number
 * arithmetic too, by the clock of the expression's own time zone ({@link xolve.expr.ZoneTable}). A batch with
 * one past the year 9999 is evaluated by Spark.
 * <p>
 * Floating point comparisons use Spark's total order (NaN = NaN, NaN above everything).
 * <p>
 * String columns against constants (=, <>, <, <=, >, >=, IN, InSet, LIKE, StartsWith, EndsWith,
 * Contains, IS [NOT] NULL) are string predicates: the executor tests them on the host, once per
 * distinct string where Xolve is the scan (the scan's codes), and hands the kernel an INT input of
 * 1, 0 or NULL (DESIGN.md §5zm). Spark compares strings by their UTF-8 bytes, as Xolve does.
 * <p>
 * Spark 4.3's VECTOR_COSINE_SIMILARITY, VECTOR_INNER_PRODUCT and VECTOR_L2_DISTANCE of an
 * ARRAY&lt;FLOAT&gt; column and a constant are Xolve's similarity kernels in Spark's arithmetic
 * ({@link VectorSimilarity#SPARK}); a row the kernel can't take as it is (a length other than the
 * constant's, a NULL element) is evaluated by Spark itself (§5zv).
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
        /** vector inputs (ARRAY<FLOAT> columns a similarity reads): position -> the constant's dimensions */
        Map<Integer, Integer> vectorDims = new TreeMap<>()
        /** INT inputs standing for a column of any type of which only IS [NOT] NULL is asked: just its validity is staged */
        Set<Integer> nullTests = new TreeSet<>()
        /** string predicates the executor evaluates on the host: input name (s0, s1...) -> the predicate, over f<i> */
        Map<String, StrPred> hostPredicates = new LinkedHashMap<>()

        /** the input position a host predicate reads */
        static int position(StrPred p) { p.column.substring(1) as int }
        Expr filter
        Map<String, Expr> computed = new LinkedHashMap<>()
        /** per output column: the input position passed through, or -1 if computed (name o<j>) */
        List<Integer> passthrough = []
        List<DataType> outputTypes = []
        /** 64-bit (DECIMAL) arithmetic: each batch's values must be shown to fit first, or Spark evaluates it */
        boolean exact

        static String col(int i) { "f$i" }

        /**
         * The same work over the same columns by position. Spark compares plans to compute a repeated
         * subquery once, and this is what Xolve's nodes hold. The text as well as the expressions,
         * since it tells 0.0 from -0.0.
         */
        boolean equals(Object o) {
            if (!(o instanceof Translation)) return false
            def t = (Translation) o
            inputTypes == t.inputTypes && inputNullable == t.inputNullable && inputNames == t.inputNames && deviceInputs == t.deviceInputs &&
                    vectorDims == t.vectorDims && nullTests == t.nullTests && hostPredicates == t.hostPredicates && exact == t.exact &&
                    passthrough == t.passthrough && outputTypes == t.outputTypes && filter == t.filter && computed == t.computed &&
                    String.valueOf(filter) == String.valueOf(t.filter) && computed.toString() == t.computed.toString()
        }

        int hashCode() { Objects.hash(inputNames, passthrough, String.valueOf(filter), computed.toString()) }

        Map<String, Field> deviceSchema() {
            // a vector input is always nullable: the rows Spark evaluates itself are NULL to the kernel
            deviceInputs.collectEntries { Integer i, String type ->
                [col(i), type == 'vector' ? DeviceColumn.vector(col(i), vectorDims[i]) : DeviceColumn.ofKernelType(col(i), type, inputNullable[i])]
            } as Map<String, Field>
        }

        /** the host predicates' INT inputs */
        Map<String, Field> hostSchema() {
            hostPredicates.keySet().collectEntries { String name -> [name, DeviceColumn.int32(name)] } as Map<String, Field>
        }

        String toString() {
            def names = { Expr e ->
                def s = e.toString().replaceAll(/\(s(\d+) == 1:int\)/) { List<String> m -> hostPredicates["s${m[1]}".toString()].toString() }
                s.replaceAll(/\bf(\d+)\b/) { List<String> m -> inputNames[m[1] as int] }
            }
            [filter ? "filter ${names(filter)}" : null, computed ? "compute ${computed.collect { k, v -> names(v) }}" : null].findAll().join(', ') ?: "read ${passthrough.collect { int i -> inputNames[i] }}"
        }
    }

    /** floatVectors: Spark's similarities in float (a device without fp64, drift allowed) rather than exactly */
    static Translation translate(List<NamedExpression> projectList, Expression condition, List<Attribute> input, boolean ansi,
                                 boolean floatVectors = false) {
        def t = new Translation()
        input.each { Attribute a ->
            t.inputTypes << a.dataType()
            t.inputNullable << a.nullable()
            t.inputNames << a.name()
        }
        def tr = new SparkTranslator(t, input, ansi)
        tr.vectorDialect = floatVectors ? VectorSimilarity.SPARK_FLOAT : VectorSimilarity.SPARK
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
            if (e.dataType() instanceof DecimalType || e.dataType() instanceof LongType) {
                // a DECIMAL as its unscaled value, which fits 64 bits whatever its type allows (see exact)
                def v = tr.expr(e)
                if (e.dataType() instanceof LongType && !t.exact) throw new Refused("computed column of type ${e.dataType().simpleString()}")
                t.passthrough << -1
                t.computed["o$j".toString()] = v.expr
                return
            }
            if (e.dataType() instanceof IntegerType || isTime(e.dataType())) {
                // a part of a date, a date, or a time that the kernel works out: whole numbers, written as they are
                def v = tr.expr(e)
                boolean whole = v.type == 'int' ? v.expr instanceof DateFn || TimeFn.isWhole(v.expr) : v.type == 'long' && t.exact && !(v.expr instanceof Lit)
                if (!whole) throw new Refused("computed column of type ${e.dataType().simpleString()}")
                t.passthrough << -1
                t.computed["o$j".toString()] = v.expr
                return
            }
            String want = kernelType(e.dataType())
            if (!(want in ['float', 'double', 'bool'])) throw new Refused("computed column of type ${e.dataType().simpleString()}")
            t.passthrough << -1
            t.computed["o$j".toString()] = tr.fit(tr.expr(e), want).expr
        }
        if (!t.computed && t.filter == null) throw new Refused('nothing to compute')
        def unsized = t.deviceInputs.find { Integer i, String type -> type == 'vector' && !t.vectorDims.containsKey(i) }
        if (unsized) throw new Refused("${t.inputNames[unsized.key]}: an ARRAY<FLOAT> column that no vector similarity reads")
        if (t.filter != null) {
            def unsupported = t.outputTypes.find { !compactable(it) }
            if (unsupported) throw new Refused("compacting a filtered column of type ${unsupported.simpleString()}")
        }
        t
    }

    /** columns passed through as they are, with no kernel: the input of an aggregate that needs nothing computed */
    static Translation plain(List<Attribute> columns, List<Attribute> input) {
        def t = new Translation()
        input.each { Attribute a -> t.inputTypes << a.dataType(); t.inputNullable << a.nullable(); t.inputNames << a.name() }
        columns.each { Attribute c ->
            int i = input.findIndexOf { Attribute a -> a.exprId() == c.exprId() }
            if (i < 0) return
            t.passthrough << i
            t.outputTypes << c.dataType()
        }
        t.passthrough.size() == columns.size() ? t : null
    }

    static boolean compactable(DataType t) {
        t instanceof BooleanType || t instanceof ByteType || t instanceof ShortType || t instanceof IntegerType ||
                t instanceof LongType || t instanceof FloatType || t instanceof DoubleType || t instanceof StringType ||
                t instanceof DateType || t instanceof TimestampType || t instanceof TimestampNTZType || t instanceof DecimalType
    }

    private static boolean isStamp(DataType t) { t instanceof TimestampType || t instanceof TimestampNTZType }

    private static boolean isTime(DataType t) { t instanceof DateType || isStamp(t) }

    static String kernelType(DataType t) {
        t instanceof FloatType ? 'float' : t instanceof DoubleType ? 'double' : t instanceof IntegerType || t instanceof DateType ? 'int' :
                t instanceof LongType || isStamp(t) ? 'long' : t instanceof BooleanType ? 'bool' : null
    }

    // ---- expressions ----

    @CompileStatic
    private static class Typed {
        final Expr expr
        final String type
        /** a DECIMAL (type 'long', its unscaled value): digits after the point; -1 for anything else */
        final int scale
        Typed(Expr expr, String type, int scale = -1) { this.expr = expr; this.type = type; this.scale = scale }
    }

    private final Translation t
    private final List<Attribute> input
    private final boolean ansi
    private String vectorDialect = VectorSimilarity.SPARK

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
        if (x.scale >= 0) throw new Refused("a DECIMAL converted to ${want.toUpperCase()}")
        if (x.type == want) return x
        if (want == 'bool' || x.type == 'bool') throw new Refused("can't convert ${x.type} to $want")
        new Typed(new XCast(x.expr, want), want)
    }

    private Typed numeric(Expression e) {
        def v = expr(e)
        if (v.scale >= 0) throw new Refused("a DECIMAL used with another kind of number: ${e.sql()}")
        if (v.type == 'bool') throw new Refused('a boolean used as a number')
        v
    }

    private Expr predicate(Expression e) {
        def v = expr(e)
        if (v.type != 'bool') throw new Refused('a number used as a boolean')
        v.expr
    }

    private Typed expr(Expression e) {
        if (e.dataType() instanceof DecimalType) return decimal(e)
        String out = kernelType(e.dataType())
        switch (e) {
            case UnscaledValue:
                // what Spark sums for a short DECIMAL: the unscaled value as a BIGINT
                t.exact = true
                return new Typed(decimal(((UnscaledValue) e).child()).expr, 'long')
            case AttributeReference:
                int i = indexOf((AttributeReference) e)
                if (out == null || out == 'bool') throw new Refused("column ${((AttributeReference) e).name()} of type ${e.dataType().simpleString()} can't be read on the device")
                t.deviceInputs[i] = out
                t.nullTests.remove(i)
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
                if (v.type in ['int', 'long']) throw new Refused('integer negation')
                return new Typed(new Arith('*', v.expr, new Lit(-1, v.type)), v.type)
            case EqualTo: return cmp('==', (BinaryComparison) e)
            case LessThan: return cmp('<', (BinaryComparison) e)
            case LessThanOrEqual: return cmp('<=', (BinaryComparison) e)
            case GreaterThan: return cmp('>', (BinaryComparison) e)
            case GreaterThanOrEqual: return cmp('>=', (BinaryComparison) e)
            case And: return new Typed(new Logic('and', predicate(((And) e).left()), predicate(((And) e).right())), 'bool')
            case Or: return new Typed(new Logic('or', predicate(((Or) e).left()), predicate(((Or) e).right())), 'bool')
            case Not: return new Typed(new XNot(predicate(((Not) e).child())), 'bool')
            case IsNull:
                if (nullTest(((IsNull) e).child())) return validity(((IsNull) e).child(), false)
                if (stringColumn(((IsNull) e).child()) >= 0) return host(stringColumn(((IsNull) e).child()), 'isnull', [])
                if (vectorColumn(((IsNull) e).child()) >= 0) return vectorIsNull(((IsNull) e).child(), false)
                return new Typed(new XIsNull(expr(((IsNull) e).child()).expr, false), 'bool')
            case IsNotNull:
                if (nullTest(((IsNotNull) e).child())) return validity(((IsNotNull) e).child(), true)
                if (stringColumn(((IsNotNull) e).child()) >= 0) return host(stringColumn(((IsNotNull) e).child()), 'isnotnull', [])
                if (vectorColumn(((IsNotNull) e).child()) >= 0) return vectorIsNull(((IsNotNull) e).child(), true)
                return new Typed(new XIsNull(expr(((IsNotNull) e).child()).expr, true), 'bool')
            case In:
                def in = (In) e
                int c = stringColumn(in.value())
                if (c < 0) return oneOf(in.value(), CollectionConverters.asJava(in.list()).collect { Expression x -> literalValue(x) })
                def values = CollectionConverters.asJava(in.list()).collect { Expression x -> stringLiteral(x) }
                if (values.any { it == null }) throw new Refused('IN with a value other than a string')
                return host(c, 'in', values)
            case InSet:
                def is = (InSet) e
                int c = stringColumn(is.child())
                if (c < 0) return oneOf(is.child(), CollectionConverters.asJava(is.hset()).toList())
                def values = CollectionConverters.asJava(is.hset()).collect { it?.toString() }
                if (values.any { it == null }) throw new Refused('IN with a NULL value')
                return host(c, 'in', values)
            case Like:
                def l = (Like) e
                int c = stringColumn(l.left())
                String pattern = stringLiteral(l.right())
                if (c < 0 || pattern == null) throw new Refused('LIKE other than a string column against a pattern')
                return host(c, 'like', [likePattern(pattern, (char) l.escapeChar())])
            case StartsWith: return stringFunction((StringPredicate) e, '', '%')
            case EndsWith: return stringFunction((StringPredicate) e, '%', '')
            case Contains: return stringFunction((StringPredicate) e, '%', '%')
            case If:
                def i = (If) e
                return caseOf([i.predicate()], [i.trueValue()], i.falseValue(), out)
            case CaseWhen:
                def cw = (CaseWhen) e
                def branches = CollectionConverters.asJava(cw.branches())
                return caseOf(branches.collect { it._1() }, branches.collect { it._2() }, cw.elseValue().isDefined() ? cw.elseValue().get() : null, out)
            case org.apache.spark.sql.catalyst.expressions.Cast:
                def c = (org.apache.spark.sql.catalyst.expressions.Cast) e
                def from = c.child()
                if (isTime(from.dataType()) || isTime(e.dataType())) return castTime(c)
                if (e.dataType() instanceof LongType && from.dataType() instanceof IntegerType) return fit(expr(from), 'long')
                if (!(out in ['float', 'double'])) throw new Refused("CAST to ${e.dataType().simpleString()}")
                if (from instanceof Literal && from.dataType() instanceof DecimalType) {
                    def d = ((Literal) from).value()
                    return new Typed(new Lit(d == null ? null : (Number) ((Decimal) d).toDouble(), out), out)
                }
                def v = expr(from)
                if (v.type == 'bool') throw new Refused('CAST from BOOLEAN')
                return fit(v, out)
            case Hour: return timePart('hour', e)
            case Minute: return timePart('minute', e)
            case Second: return timePart('second', e)
            case Year: return datePart('year', e)
            case YearOfWeek: return datePart('isoyear', e)
            case Quarter: return datePart('quarter', e)
            case Month: return datePart('month', e)
            case DayOfMonth: return datePart('day', e)
            case DayOfYear: return datePart('dayofyear', e)
            case WeekOfYear: return datePart('week', e)
            case WeekDay: return weekday(e, 0L)
            case DayOfWeek: return weekday(e, 2L)
            case TruncDate: return new Typed(DateFn.trunc(unit(((TruncDate) e).format(), ['year', 'quarter', 'month', 'week'], e), date(((TruncDate) e).date())), 'int')
            case TruncTimestamp:
                def tt = (TruncTimestamp) e
                String unit = unit(tt.format(), ['year', 'quarter', 'month', 'week', 'day', 'hour', 'minute', 'second'], e)
                def at = stamp(tt.timestamp())
                // where a clock shows a midnight twice: Spark takes a day back by the offset the time had, as an hour, and which
                // midnight a month starts at depends on its version
                boolean first = unit in ['year', 'quarter', 'month', 'week'] && FirstMidnight.MONTHS
                return time(first ? TimeFn.truncMoment(unit, at, zone(e, tt.timestamp())) : TimeFn.truncMomentLike(unit, at, zone(e, tt.timestamp())))
            case DateAdd: return new Typed(DateFn.add('day', count(((DateAdd) e).days(), e), date(((DateAdd) e).startDate())), 'int')
            case DateSub: return new Typed(DateFn.add('day', -count(((DateSub) e).days(), e), date(((DateSub) e).startDate())), 'int')
            case DateDiff: return new Typed(DateFn.diff('day', date(((DateDiff) e).startDate()), date(((DateDiff) e).endDate())), 'int')
            case AddMonths: return new Typed(DateFn.add('month', count(((AddMonths) e).numMonths(), e), date(((AddMonths) e).startDate())), 'int')
            case DateAddYMInterval: return new Typed(DateFn.add('month', count(((DateAddYMInterval) e).interval(), e), date(((DateAddYMInterval) e).date())), 'int')
            case LastDay: return new Typed(DateFn.add('day', -1, DateFn.add('month', 1, DateFn.trunc('month', date(((LastDay) e).startDate())))), 'int')
            case TimestampAddYMInterval:
                def ym = (TimestampAddYMInterval) e
                return time(TimeFn.addMoment('month', count(ym.interval(), e), stamp(ym.timestamp()), zone(e, ym.timestamp())))
            case TimestampAddInterval: return plusInterval((TimestampAddInterval) e)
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
                return new Typed(new Case([(Expr) positive], [(Expr) new xolve.expr.Call('ln', [x], out)], null), out)
            case Abs:
                if (!(out in ['float', 'double'])) throw new Refused('integer ABS')
                return fn('abs', e, out)
            case StaticInvoke:
                def si = (StaticInvoke) e
                if (si.staticObject().name == VECTOR_FUNCTIONS) return vectorSimilarity(si)
                throw new Refused("${si.functionName()} is not supported")
            default:
                if (e.getClass().name.startsWith(SEDONA)) return spatial(e)
                throw new Refused("${e.prettyName().toUpperCase()} is not supported")
        }
    }

    // ---- dates and times: a day count and microseconds, whole numbers in 64 bits (§5zzc) ----

    /** the zone an expression goes by: its own, the session's; a TIMESTAMP_NTZ is what it says, as at UTC */
    private static String zone(Expression e, Expression of) {
        of.dataType() instanceof TimestampNTZType ? 'UTC' : ((TimeZoneAwareExpression) e).zoneId().id
    }

    /** a time as the count Spark's own columns hold: TimeFn's types are of Xolve's columns */
    private Typed time(Expr e) { t.exact = true; new Typed(untyped(e), 'long') }

    private static Expr untyped(Expr e) {
        Rewrites.transform(e) { Expr n -> n instanceof XCast && ((XCast) n).type in ['timestamp', 'instant'] ? new XCast(untyped(((XCast) n).operand), 'long') : null }
    }

    /**
     * Whether this Spark's DATE_TRUNC to a month (or a week, quarter or year) is to the first midnight of its first day
     * where the clock shows two, as 4.2's is. 4.3's goes by the offset of the time, so it can be the second. Asked once
     * of Spark itself, in a zone and month where they differ.
     */
    @CompileStatic
    private static class FirstMidnight {
        static final boolean MONTHS = ask()

        private static boolean ask() {
            def utils = Class.forName('org.apache.spark.sql.catalyst.util.DateTimeUtils$').getField('MODULE$').get(null)
            def call = { String name, Object... args -> org.codehaus.groovy.runtime.InvokerHelper.invokeMethod(utils, name, args) }
            def noon = java.time.Instant.parse('2026-11-01T17:00:00Z')
            def level = call('parseTruncLevel', org.apache.spark.unsafe.types.UTF8String.fromString('MONTH'))
            (long) call('truncTimestamp', TimeFn.micros(noon), level, java.time.ZoneId.of('America/Havana')) == TimeFn.micros(java.time.Instant.parse('2026-11-01T04:00:00Z'))
        }
    }

    private Expr stamp(Expression e) {
        if (!isStamp(e.dataType())) throw new Refused("${e.sql()} of type ${e.dataType().simpleString()}, not a TIMESTAMP")
        expr(e).expr
    }

    private Expr date(Expression e) {
        if (!(e.dataType() instanceof DateType)) throw new Refused("${e.sql()} of type ${e.dataType().simpleString()}, not a DATE")
        t.exact = true
        expr(e).expr
    }

    private Typed timePart(String part, Expression e) {
        def child = CollectionConverters.asJava(e.children())[0]
        new Typed(time(TimeFn.part(part, TimeFn.local(stamp(child), zone(e, child)))).expr, 'int')
    }

    private Typed datePart(String part, Expression e) { new Typed(DateFn.part(part, date(CollectionConverters.asJava(e.children())[0])), 'int') }

    /** the days since the week began: on Monday, counted from 0 (WEEKDAY), or with 2, on Sunday, from 1 (DAYOFWEEK) */
    private Typed weekday(Expression e, long sunday) {
        Expr iso = new XCast(datePart('isodow', e).expr, 'long'), week = new Lit(7L, 'long')
        // Monday 1 to Sunday 7: less 1; or Sunday 7 as 1, and one more than the rest
        Expr day = sunday == 0L ? new LongArith('-', iso, new Lit(1L, 'long'))
                : new LongArith('+', new LongArith('-', iso, new LongArith('*', new xolve.expr.FloorDiv(iso, 7L), week)), new Lit(1L, 'long'))
        new Typed(new XCast(day, 'int'), 'int')
    }

    private static final Map<String, String> UNITS = [yyyy: 'year', yy: 'year', mon: 'month', mm: 'month', dd: 'day']

    private static String unit(Expression format, List<String> known, Expression where) {
        String f = stringLiteral(format)?.toLowerCase(Locale.ROOT)
        String unit = UNITS[f] ?: f
        if (!(unit in known)) throw new Refused("${where.prettyName().toUpperCase()} to ${format.sql()}")
        unit
    }

    /** a constant number of days or months */
    private static int count(Expression e, Expression where) {
        def v = e instanceof Literal ? ((Literal) e).value() : null
        if (!(v instanceof Number) || Math.abs(((Number) v).longValue()) > 1_000_000L) throw new Refused("${where.prettyName().toUpperCase()} by ${e.sql()}")
        ((Number) v).intValue()
    }

    /** months, then days, then the rest, as Spark does: each 24 hours of a day-time interval are a day, by the zone's calendar */
    private Typed plusInterval(TimestampAddInterval e) {
        def value = e.interval() instanceof Literal ? ((Literal) e.interval()).value() : null
        long months = 0L, days = 0L, micros
        if (value instanceof Long) { days = ((long) value).intdiv(TimeFn.DAY) as long; micros = (long) value - days * TimeFn.DAY }
        else if (value instanceof org.apache.spark.unsafe.types.CalendarInterval) {
            def i = (org.apache.spark.unsafe.types.CalendarInterval) value
            months = i.months; days = i.days; micros = i.microseconds
        } else throw new Refused("an INTERVAL that isn't a constant: ${e.sql()}")
        if (Math.abs(months) > 1_000_000L || Math.abs(days) > 1_000_000L) throw new Refused("so long an INTERVAL: ${e.sql()}")
        String zone = zone(e, e.start())
        Expr at = stamp(e.start())
        if (months != 0L) at = TimeFn.addMoment('month', months, at, zone)
        if (days != 0L) at = TimeFn.addMoment('day', days, at, zone)
        time(TimeFn.addMicrosTo(micros, at))
    }

    private Typed castTime(org.apache.spark.sql.catalyst.expressions.Cast c) {
        def from = c.child().dataType(), to = c.dataType()
        String zone = ((TimeZoneAwareExpression) c).timeZoneId().isDefined() ? c.zoneId().id : null
        boolean needs = from instanceof TimestampType || to instanceof TimestampType
        if (needs && zone == null) throw new Refused("${c.sql()} with no time zone")
        if (to instanceof DateType && isStamp(from)) {
            def at = stamp(c.child())
            return new Typed(time(TimeFn.date(from instanceof TimestampNTZType ? at : TimeFn.local(at, zone))).expr, 'int')
        }
        if (to instanceof TimestampType && from instanceof TimestampNTZType) return time(TimeFn.moment(stamp(c.child()), zone))
        if (to instanceof TimestampType && from instanceof DateType) return time(TimeFn.moment(TimeFn.ofDate(date(c.child())), zone))
        if (to instanceof TimestampNTZType && from instanceof TimestampType) return time(TimeFn.local(stamp(c.child()), zone))
        if (to instanceof TimestampNTZType && from instanceof DateType) return time(TimeFn.ofDate(date(c.child())))
        throw new Refused("CAST from ${from.simpleString()} to ${to.simpleString()}")
    }

    // ---- Spark 4.3's vector functions: an ARRAY<FLOAT> column against a constant (§5zv) ----
    // RuntimeReplaceable, so the physical plan holds their replacement, a StaticInvoke of
    // VectorFunctionImplUtils (by name: Spark 4.3's catalyst, and only it, has the class)

    static final String VECTOR_FUNCTIONS = 'org.apache.spark.sql.catalyst.expressions.VectorFunctionImplUtils'
    static final Map<String, String> VECTOR_METRICS = [vectorCosineSimilarity: 'cosine', vectorInnerProduct: 'dot', vectorL2Distance: 'euclidean']

    private Typed vectorSimilarity(StaticInvoke si) {
        String metric = VECTOR_METRICS[si.functionName()]
        List<Expression> args = CollectionConverters.asJava(si.arguments()).toList()
        String name = args.size() == 3 ? stringLiteral(args[2])?.toUpperCase() : si.functionName()
        if (metric == null || args.size() != 3) throw new Refused("${name}: not one of Xolve's vector similarities (vector_cosine_similarity, vector_inner_product, vector_l2_distance)")
        String problem = SparkArithmetic.PROBLEM
        if (problem) throw new Refused("$name: $problem")
        int column = vectorColumn(args[0]) >= 0 ? 0 : vectorColumn(args[1]) >= 0 ? 1 : -1
        float[] q = column < 0 ? null : constantVector(args[1 - column], name)
        if (q == null) throw new Refused("$name between an ARRAY<FLOAT> column and a constant")
        int i = vectorColumn(args[column])
        if (q.length == 0) throw new Refused("$name of an empty constant")
        Integer dims = t.vectorDims[i]
        if (dims != null && dims != q.length) throw new Refused("${t.inputNames[i]} against constants of ${dims} and ${q.length} dimensions")
        t.vectorDims[i] = q.length
        t.deviceInputs[i] = 'vector'
        new Typed(new VectorSimilarity(metric, new Col(Translation.col(i)), q, vectorDialect), 'float')
    }

    /**
     * A vector column's NULL test (Spark infers IS NOT NULL on a similarity's column): its validity.
     * A row the kernel couldn't take is NULL to it, but Spark evaluates that row's filter itself.
     */
    private Typed vectorIsNull(Expression column, boolean negated) {
        int i = vectorColumn(column)
        t.deviceInputs[i] = 'vector'
        new Typed(new XIsNull(new Col(Translation.col(i)), negated), 'bool')
    }

    /**
     * Whether this Spark's VectorFunctionImplUtils computes as Xolve's port of it does (Spark 4.3's:
     * double sums in blocks of eight): checked once, on vectors where float and double sums differ,
     * by calling Spark's own functions. Spark 4.2 summed in float, so its scores aren't reproduced.
     */
    @CompileStatic
    static class SparkArithmetic {
        static final String PROBLEM = check()

        private static String check() {
            try {
                def utils = Class.forName(VECTOR_FUNCTIONS)
                def rnd = new Random(11)
                for (int trial = 0; trial < 40; trial++) {
                    int dim = 9 + trial % 24
                    float[] a = new float[dim], b = new float[dim]
                    for (int j = 0; j < dim; j++) {
                        a[j] = (float) (rnd.nextGaussian() * (trial % 3 == 0 ? 1e3 : 1))
                        b[j] = (float) rnd.nextGaussian()
                    }
                    for (def m : VECTOR_METRICS.entrySet()) {
                        Object[] args = [array(a), array(b), org.apache.spark.unsafe.types.UTF8String.fromString('probe')] as Object[]
                        def spark = (Float) utils.getMethod(m.key, ArrayData, ArrayData, org.apache.spark.unsafe.types.UTF8String).invoke(null, args)
                        def engine = Vectors.sparkSimilarity(m.value, a, b)
                        if (spark == null ? engine != null : engine == null || Float.floatToRawIntBits(spark) != Float.floatToRawIntBits(engine))
                            return "Spark ${version()} computes ${m.key} differently from Spark 4.3, whose arithmetic Xolve reproduces (${spark} against ${engine})"
                    }
                }
                null
            } catch (Throwable e) {
                "this Spark's vector functions can't be checked: $e"
            }
        }

        private static String version() {
            def spark = Class.forName('org.apache.spark.package$').getField('MODULE$').get(null)
            spark.getClass().getMethod('SPARK_VERSION').invoke(spark)
        }

        private static ArrayData array(float[] v) {
            Object[] boxed = new Object[v.length]
            for (int j = 0; j < v.length; j++) boxed[j] = v[j]
            new org.apache.spark.sql.catalyst.util.GenericArrayData(boxed)
        }
    }

    /** a column whose values the kernel may never need: anything but a string or vector column, which have their own tests */
    private boolean nullTest(Expression e) { e instanceof AttributeReference && stringColumn(e) < 0 && vectorColumn(e) < 0 }

    /** IS [NOT] NULL of a column: its validity alone, unless something else in the node reads its values */
    private Typed validity(Expression column, boolean negated) {
        int i = indexOf((AttributeReference) column)
        if (!t.deviceInputs.containsKey(i)) { t.deviceInputs[i] = 'int'; t.nullTests << i }
        new Typed(new XIsNull(new Col(Translation.col(i)), negated), 'bool')
    }

    private static Object literalValue(Expression e) {
        if (!(e instanceof Literal)) throw new Refused("IN with a value that isn't a literal: ${e.sql()}")
        ((Literal) e).value()
    }

    /** a longer IN is left to Spark, which looks values up in a set */
    private static final int MAX_IN = 16

    /** value IN (constants), for whole numbers and dates: equal to one of them */
    private Typed oneOf(Expression value, List<?> constants) {
        boolean decimals = value.dataType() instanceof DecimalType
        String type = decimals ? 'long' : kernelType(value.dataType())
        if (!(type in ['int', 'long'])) throw new Refused("IN over ${value.dataType().simpleString()}")
        if (constants.any { it == null }) throw new Refused('IN with a NULL value')
        if (constants.empty || constants.size() > MAX_IN) throw new Refused("IN with ${constants.size()} values")
        def v = expr(value).expr
        new Typed(constants.collect { (Expr) new Cmp('==', v, new Lit(decimals ? unscaled((Decimal) it) : (Number) it, type)) }.inject { Expr a, Expr b -> (Expr) new Logic('or', a, b) }, 'bool')
    }

    /** the input position of an ARRAY<FLOAT> column, or -1 */
    private int vectorColumn(Expression e) {
        e instanceof AttributeReference && e.dataType() instanceof ArrayType && ((ArrayType) e.dataType()).elementType() instanceof FloatType ?
                indexOf((AttributeReference) e) : -1
    }

    /** a constant ARRAY<FLOAT> (a literal, or anything foldable), or null; a NULL in it is refused */
    private static float[] constantVector(Expression e, String name) {
        if (!e.foldable() || !(e.dataType() instanceof ArrayType) || !(((ArrayType) e.dataType()).elementType() instanceof FloatType)) return null
        def value = e.eval(null)
        if (value == null) throw new Refused("$name of a NULL constant")
        def a = (ArrayData) value
        for (int j = 0; j < a.numElements(); j++) if (a.isNullAt(j)) throw new Refused("$name of a constant with a NULL element")
        a.toFloatArray()
    }

    // ---- Apache Sedona's ST_ functions: a point of columns against a constant geometry (§5y) ----
    // Recognised by class name, so Xolve doesn't depend on Sedona; constant geometries arrive folded
    // into literals of Sedona's GeometryUDT, read back through Spark's UserDefinedType.

    static final String SEDONA = 'org.apache.spark.sql.sedona_sql.expressions.'

    static final Map<String, String> SPATIAL_PREDICATES = [ST_CONTAINS: 'contains', ST_WITHIN: 'within', ST_INTERSECTS: 'intersects',
                                                          ST_TOUCHES: 'touches', ST_OVERLAPS: 'overlaps', ST_CROSSES: 'crosses',
                                                          ST_EQUALS: 'equals', ST_DISJOINT: 'disjoint']

    private Typed spatial(Expression e) {
        String name = e.getClass().simpleName.toUpperCase()
        List<Expression> args = CollectionConverters.asJava(e.children()).toList()
        String op = SPATIAL_PREDICATES[name]
        if (op != null && args.size() == 2) {
            Shape sa = shapeOf(args[0]), sb = shapeOf(args[1])
            List<Expr> pa = sa == null ? pointOf(args[0]) : null, pb = sb == null ? pointOf(args[1]) : null
            if (pa != null && sb != null) return new Typed(Spatial.relate(op, pa[0], pa[1], sb), 'bool')
            if (sa != null && pb != null) return new Typed(Spatial.relate(op, sa, pb[0], pb[1], true), 'bool')
            throw new Refused("$name needs ST_Point(x, y) of columns on one side and a constant geometry on the other")
        }
        switch (name) {
            case 'ST_X':
            case 'ST_Y':
                def p = args.size() == 1 ? pointOf(args[0]) : null
                if (p == null) throw new Refused("$name of something other than ST_Point(x, y)")
                return new Typed(name == 'ST_X' ? p[0] : p[1], 'double')
            case 'ST_DISTANCE':
            case 'ST_DWITHIN':
            case 'ST_DISTANCESPHERE':
                Shape sa = shapeOf(args[0]), sb = shapeOf(args[1])
                List<Expr> p = sa == null ? pointOf(args[0]) : pointOf(args[1])
                Shape q = sa ?: sb
                if (p == null || q == null || !q.point) throw new Refused("$name between ST_Point(x, y) of columns and a constant point")
                if (name == 'ST_DISTANCE' && args.size() == 2) return new Typed(Spatial.distance(p[0], p[1], q.px, q.py), 'double')
                if (name == 'ST_DISTANCESPHERE' && args.size() <= 3) {
                    Double radius = args.size() == 3 ? constant(args[2]) : Spatial.EARTH_RADIUS
                    if (radius == null) throw new Refused('ST_DistanceSphere with a radius that is not a constant')
                    return new Typed(Spatial.distanceSphere(p[0], p[1], q.px, q.py, radius), 'double')
                }
                if (name == 'ST_DWITHIN' && args.size() == 3) {
                    Double d = constant(args[2])
                    if (d == null) throw new Refused("ST_DWithin's distance must be a constant")
                    return new Typed(Spatial.dwithin(p[0], p[1], q.px, q.py, d), 'bool')
                }
                throw new Refused("$name with ${args.size()} arguments (on a spheroid?)")
        }
        throw new Refused("${e.getClass().simpleName}: not one of Xolve's spatial functions (point against constant geometry predicates, ST_DWithin, ST_Distance, ST_DistanceSphere, ST_X, ST_Y)")
    }

    /** ST_Point(x, y) or ST_MakePoint(x, y) of columns: [x, y] as double expressions, else null */
    private List<Expr> pointOf(Expression e) {
        if (!e.getClass().name.startsWith(SEDONA) || !(e.getClass().simpleName.toUpperCase() in ['ST_POINT', 'ST_MAKEPOINT'])) return null
        List<Expression> args = CollectionConverters.asJava(e.children()).toList()
        if (args.size() != 2 || args.every { it.foldable() }) return null
        args.collect { Expression c -> fit(numeric(c), 'double').expr }
    }

    /** a geometry that is the same for every row: a folded geometry literal, or a constructor of constants */
    private static Shape shapeOf(Expression e) {
        try {
            if (e instanceof Literal && e.dataType() instanceof UserDefinedType && e.dataType().getClass().simpleName == 'GeometryUDT') {
                def value = ((Literal) e).value()
                if (value == null) return null
                Object geometry = ((UserDefinedType) e.dataType()).deserialize(value)
                return Shape.parse(org.codehaus.groovy.runtime.InvokerHelper.invokeMethod(geometry, 'toText', null).toString())
            }
            if (!e.getClass().name.startsWith(SEDONA)) return null
            List<Expression> args = CollectionConverters.asJava(e.children()).toList()
            switch (e.getClass().simpleName.toUpperCase()) {
                case 'ST_GEOMFROMWKT':
                case 'ST_GEOMFROMTEXT':
                    return args && args[0] instanceof Literal && ((Literal) args[0]).value() != null ? Shape.parse(((Literal) args[0]).value().toString()) : null
                case 'ST_POLYGONFROMENVELOPE':
                    def v = args.collect { constant(it) }
                    return v.size() == 4 && !v.contains(null) ? Shape.box(v[0], v[1], v[2], v[3]) : null
                case 'ST_POINT':
                case 'ST_MAKEPOINT':
                    def v = args.collect { constant(it) }
                    return v.size() == 2 && !v.contains(null) ? Shape.point(v[0], v[1]) : null
            }
            null
        } catch (IllegalArgumentException bad) {
            throw new Refused("geometry: ${bad.message}")
        }
    }

    /** a numeric literal (or a cast of one), else null */
    private static Double constant(Expression e) {
        if (e instanceof org.apache.spark.sql.catalyst.expressions.Cast) return constant(((org.apache.spark.sql.catalyst.expressions.Cast) e).child())
        if (!(e instanceof Literal)) return null
        def v = ((Literal) e).value()
        v instanceof Decimal ? ((Decimal) v).toDouble() : v instanceof Number ? ((Number) v).doubleValue() : null
    }

    private Typed arith(String op, BinaryArithmetic b, String out) {
        if (!(out in ['float', 'double'])) throw new Refused("${b.symbol()} producing ${b.dataType().simpleString()} (integer and decimal arithmetic must wrap or fail like Spark)")
        def l = numeric(b.left()), r = numeric(b.right())
        String type = l.type == 'double' || r.type == 'double' ? 'double' : 'float'
        fit(new Typed(new Arith(op, l.expr, r.expr), type), out)
    }

    private Typed cmp(String op, BinaryComparison c) {
        int lc = stringColumn(c.left()), rc = stringColumn(c.right())
        String lv = stringLiteral(c.left()), rv = stringLiteral(c.right())
        if (lc >= 0 && rv != null) return host(lc, op, [rv])
        if (rc >= 0 && lv != null) return host(rc, FLIP[op], [lv])
        if (c.left().dataType() instanceof DecimalType && c.right().dataType() instanceof DecimalType) {
            def l = decimal(c.left()), r = decimal(c.right())
            int scale = Math.max(l.scale, r.scale)
            return new Typed(new Cmp(op, rescale(l, scale), rescale(r, scale)), 'bool')
        }
        new Typed(new Cmp(op, numeric(c.left()).expr, numeric(c.right()).expr, true), 'bool')
    }

    // ---- DECIMAL: the unscaled value as a whole number in 64 bits, with its scale known here (§5zz) ----

    private static long unscaled(Decimal d) {
        def v = d.toJavaBigDecimal().unscaledValue()
        if (v.bitLength() > 62) throw new Refused("the constant $d, too long for 64 bits")
        v.longValue()
    }

    /** x with this many digits after the point, never fewer */
    private Expr rescale(Typed x, int scale) {
        if (scale == x.scale) return x.expr
        if (scale - x.scale > 18) throw new Refused("a DECIMAL rescaled by ${scale - x.scale} digits")
        t.exact = true
        new LongArith('*', x.expr, new Lit(BigInteger.TEN.pow(scale - x.scale).longValue(), 'long'))
    }

    /**
     * A DECIMAL expression in exact whole-number arithmetic. The scales are the ones Spark's types give,
     * and where Spark would round (a result of more than 38 digits that loses some after the point, a
     * division, a narrowing cast) it is refused.
     */
    private Typed decimal(Expression e) {
        def type = (DecimalType) e.dataType()
        int scale = type.scale()
        switch (e) {
            case AttributeReference:
                int i = indexOf((AttributeReference) e)
                if (type.precision() > Decimal.MAX_LONG_DIGITS()) throw new Refused("column ${((AttributeReference) e).name()} of type ${type.simpleString()}, of more than 18 digits")
                t.deviceInputs[i] = 'long'
                t.nullTests.remove(i)
                return new Typed(new Col(Translation.col(i)), 'long', scale)
            case Literal:
                def value = (Decimal) ((Literal) e).value()
                return new Typed(new Lit(value == null ? null : unscaled(value), 'long'), 'long', scale)
            case Add:
            case Subtract:
                def b = (BinaryArithmetic) e
                def l = decimal(b.left()), r = decimal(b.right())
                int natural = Math.max(l.scale, r.scale)
                if (natural != scale) throw new Refused("${b.symbol()} producing ${type.simpleString()}, which rounds")
                t.exact = true
                return new Typed(new LongArith(e instanceof Add ? '+' : '-', rescale(l, natural), rescale(r, natural)), 'long', scale)
            case Multiply:
                def m = (Multiply) e
                def l = decimal(m.left()), r = decimal(m.right())
                if (l.scale + r.scale != scale) throw new Refused("* producing ${type.simpleString()}, which rounds")
                t.exact = true
                return new Typed(new LongArith('*', l.expr, r.expr), 'long', scale)
            case UnaryMinus:
                t.exact = true
                return new Typed(new LongArith('-', new Lit(0L, 'long'), decimal(((UnaryMinus) e).child()).expr), 'long', scale)
            case org.apache.spark.sql.catalyst.expressions.Cast:
                def from = ((org.apache.spark.sql.catalyst.expressions.Cast) e).child()
                int digits = type.precision() - scale   // before the point
                Typed x
                if (from.dataType() instanceof DecimalType) {
                    def f = (DecimalType) from.dataType()
                    if (f.scale() > scale || f.precision() - f.scale() > digits) throw new Refused("CAST from ${f.simpleString()} to ${type.simpleString()}")
                    x = decimal(from)
                } else if (from.dataType() instanceof IntegerType && digits >= 10 || from.dataType() instanceof LongType && digits >= 19) {
                    x = new Typed(fit(expr(from), 'long').expr, 'long', 0)
                } else throw new Refused("CAST from ${from.dataType().simpleString()} to ${type.simpleString()}")
                return new Typed(rescale(x, scale), 'long', scale)
            case If:
                def i = (If) e
                return decimalCase([i.predicate()], [i.trueValue()], i.falseValue(), scale)
            case CaseWhen:
                def cw = (CaseWhen) e
                def branches = CollectionConverters.asJava(cw.branches())
                return decimalCase(branches.collect { it._1() }, branches.collect { it._2() }, cw.elseValue().isDefined() ? cw.elseValue().get() : null, scale)
            default:
                throw new Refused("${e.prettyName().toUpperCase()} producing ${type.simpleString()}")
        }
    }

    private Typed decimalCase(List<Expression> conds, List<Expression> values, Expression otherwise, int scale) {
        def cs = conds.collect { predicate(it) }
        def vs = values.collect { rescale(decimal(it), scale) }
        new Typed(new Case(cs, vs, otherwise == null ? new Lit(null, 'long') : rescale(decimal(otherwise), scale)), 'long', scale)
    }

    static final Map<String, String> FLIP = ['>': '<', '>=': '<=', '<': '>', '<=': '>=', '==': '==', '!=': '!=']

    /** the input position of a string column, or -1 */
    private int stringColumn(Expression e) {
        e instanceof AttributeReference && e.dataType() instanceof StringType ? indexOf((AttributeReference) e) : -1
    }

    /** a string literal's value, or null */
    private static String stringLiteral(Expression e) {
        e instanceof Literal && e.dataType() instanceof StringType && ((Literal) e).value() != null ? ((Literal) e).value().toString() : null
    }

    /** a host predicate over input c: an INT input of 1, 0 or NULL, which the kernel compares with 1 */
    private Typed host(int c, String op, List<String> values) {
        String name = "s${t.hostPredicates.size()}".toString()
        t.hostPredicates[name] = new StrPred(Translation.col(c), op, values)
        new Typed(new Cmp('==', new Col(name), new Lit(1, 'int')), 'bool')
    }

    /** StartsWith, EndsWith, Contains against a literal: LIKE with the literal escaped */
    private Typed stringFunction(StringPredicate p, String before, String after) {
        int c = stringColumn(p.left())
        String v = stringLiteral(p.right())
        if (c < 0 || v == null) throw new Refused("${p.prettyName().toUpperCase()} other than a string column against a string")
        host(c, 'like', [before + v.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_') + after])
    }

    /** Spark's LIKE pattern, with its escape character, as the matcher reads patterns (backslash escapes) */
    static String likePattern(String pattern, char escape) {
        if (escape == (char) '\\') return pattern
        def p = new StringBuilder()
        for (int i = 0; i < pattern.length(); i++) {
            char ch = pattern.charAt(i)
            if (ch == escape && i + 1 < pattern.length()) p.append('\\').append(pattern.charAt(++i))
            else if (ch == (char) '\\') p.append('\\\\')
            else p.append(ch)
        }
        p.toString()
    }

    private Typed fn(String name, Expression e, String out) {
        if (!(out in ['float', 'double'])) throw new Refused("$name returning ${e.dataType().simpleString()}")
        def args = CollectionConverters.asJava(e.children()).collect { Expression c -> fit(numeric(c), out).expr }
        new Typed(new xolve.expr.Call(name, args, out), out)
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
            case xolve.expr.Call:
                def c = (xolve.expr.Call) e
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
