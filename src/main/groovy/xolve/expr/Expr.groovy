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
import groovy.transform.EqualsAndHashCode
import groovy.transform.TupleConstructor

/**
 * The expression IR: the equivalent of Velox's typed expression trees.
 * <p>
 * Numeric types are {@code int}, {@code float} and {@code double}. Columns take their type from
 * the schema, literals and calls may carry one (default float), {@link Cast} converts, and
 * arithmetic is done in the wider operand type (int with int is done in float, a convenience for
 * the DSL; engine adapters cast explicitly instead). That lets an adapter reproduce its engine's
 * typing exactly: Flink's FLOAT * FLOAT is float, SQRT(FLOAT) is double. Engines (Spark Catalyst,
 * Flink, Calcite, Substrait...) translate into this; the code generator turns it into a kernel.
 * <p>
 * Values are float (numbers) or int 0/1 (booleans), with SQL null semantics carried as a
 * separate validity flag. Operator overloading gives a Groovy DSL:
 * {@code col('price') * col('qty') * (lit(1) + col('tax'))}, {@code col('qty').gt(0) & col('price').isNotNull()}.
 * For real {@code >}, {@code ==} and {@code &&}, see {@link ExprParser}.
 */
@CompileStatic
abstract class Expr implements Serializable {
    /** true if this evaluates to a boolean (int 0/1), false if to a number (float) */
    abstract boolean isPredicate()

    abstract void collectColumns(Set<String> into)

    Set<String> getColumns() {
        Set<String> cols = new LinkedHashSet<>()
        collectColumns(cols)
        cols
    }

    static Expr lift(Object o) {
        if (o instanceof Expr) return (Expr) o
        if (o == null || o instanceof Number) return new Lit((Number) o)
        throw new IllegalArgumentException("Can't use $o (${o.getClass().simpleName}) in an expression")
    }

    Expr plus(Object o) { new Arith('+', this, lift(o)) }
    Expr minus(Object o) { new Arith('-', this, lift(o)) }
    Expr multiply(Object o) { new Arith('*', this, lift(o)) }
    Expr div(Object o) { new Arith('/', this, lift(o)) }
    Expr negative() { new Arith('-', new Lit(0), this) }

    Expr gt(Object o) { new Cmp('>', this, lift(o)) }
    Expr ge(Object o) { new Cmp('>=', this, lift(o)) }
    Expr lt(Object o) { new Cmp('<', this, lift(o)) }
    Expr le(Object o) { new Cmp('<=', this, lift(o)) }
    Expr eq(Object o) { new Cmp('==', this, lift(o)) }
    Expr ne(Object o) { new Cmp('!=', this, lift(o)) }

    Expr and(Object o) { new Logic('and', this, lift(o)) }
    Expr or(Object o) { new Logic('or', this, lift(o)) }
    Expr bitwiseNegate() { new Not(this) }

    Expr isNull() { new IsNull(this, false) }
    Expr isNotNull() { new IsNull(this, true) }
}

@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class Col extends Expr {
    String name
    boolean isPredicate() { false }
    void collectColumns(Set<String> into) { into << name }
    String toString() { name }
}

@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class Lit extends Expr {
    Number value
    /** 'int', 'long' (a TIMESTAMP's microseconds, too), 'float' or 'double'; null means float */
    String type
    boolean isPredicate() { false }
    /** the value the kernels compute with (0.1 as a FLOAT isn't 0.1), in a double: what pruning must compare with */
    double inDouble() { type == null || type == 'float' ? (double) value.floatValue() : value.doubleValue() }
    void collectColumns(Set<String> into) {}
    String toString() { value == null ? 'null' : value.toString() + (type && type != 'float' ? ":$type" : '') }
}

/** CAST(operand AS type) between the numeric types; as 'timestamp', a 64-bit number that is a TIMESTAMP's microseconds */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class Cast extends Expr {
    Expr operand
    String type
    boolean isPredicate() { false }
    void collectColumns(Set<String> into) { operand.collectColumns(into) }
    String toString() { "CAST($operand AS $type)" }
}

@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class Arith extends Expr {
    /** + - * / (SQL-style: x / 0 is NULL, as in Spark and Presto) or /ieee (x / 0 is Infinity or NaN, as in Flink and Java) */
    String op
    Expr left, right
    boolean isPredicate() { false }
    void collectColumns(Set<String> into) { left.collectColumns(into); right.collectColumns(into) }
    String toString() { "($left $op $right)" }
}

@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class Cmp extends Expr {
    String op
    Expr left, right
    /**
     * Spark SQL compares floating point values in a total order: NaN = NaN, and NaN is greater
     * than every other value. false (the default) is IEEE 754, as in Java and Flink.
     */
    boolean totalOrder
    boolean isPredicate() { true }
    void collectColumns(Set<String> into) { left.collectColumns(into); right.collectColumns(into) }
    String toString() { "($left $op $right)" }
}

@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class Logic extends Expr {
    String op
    Expr left, right
    boolean isPredicate() { true }
    void collectColumns(Set<String> into) { left.collectColumns(into); right.collectColumns(into) }
    String toString() { "($left ${op.toUpperCase()} $right)" }
}

@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class Not extends Expr {
    Expr operand
    boolean isPredicate() { true }
    void collectColumns(Set<String> into) { operand.collectColumns(into) }
    String toString() { "NOT $operand" }
}

@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class IsNull extends Expr {
    Expr operand
    boolean negated
    boolean isPredicate() { true }
    void collectColumns(Set<String> into) { operand.collectColumns(into) }
    String toString() { "($operand IS ${negated ? 'NOT ' : ''}NULL)" }
}

@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class Call extends Expr {
    String function
    List<Expr> args
    /** the type it is computed in: 'float' or 'double'; null means double if any argument is, else float */
    String type
    /**
     * part of a model's expression (Exprs.model): a device result that drifts from java.lang.Math in
     * its last bits is allowed for it by default, as a model's output is a score, not an exact value
     */
    boolean model
    boolean isPredicate() { false }
    void collectColumns(Set<String> into) { args*.collectColumns(into) }
    String toString() { "$function(${args.join(', ')})" }
}

/** CASE WHEN c1 THEN v1 WHEN c2 THEN v2 ... ELSE e END; a missing ELSE is NULL */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class Case extends Expr {
    List<Expr> conditions
    List<Expr> values
    Expr otherwise
    boolean isPredicate() { values[0].predicate }
    void collectColumns(Set<String> into) {
        conditions*.collectColumns(into)
        values*.collectColumns(into)
        otherwise?.collectColumns(into)
    }

    /** builder style: when(c1, v1).when(c2, v2).otherwise(e) */
    Case when(Object cond, Object value) {
        new Case(conditions + [lift(cond)], values + [lift(value)], otherwise)
    }

    Case otherwise(Object value) { new Case(conditions, values, lift(value)) }

    String toString() {
        def ws = (0..<conditions.size()).collect { int i -> "WHEN ${conditions[i]} THEN ${values[i]}" }.join(' ')
        "CASE $ws${otherwise != null ? " ELSE $otherwise" : ''} END"
    }
}

/** TRUE, FALSE or (value null) a NULL boolean: produced by constant folding */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class PredLit extends Expr {
    Boolean value
    boolean isPredicate() { true }
    void collectColumns(Set<String> into) {}
    String toString() { value == null ? 'NULL' : value.toString().toUpperCase() }
}

/**
 * Whether a join's build side has a row for this key (a broadcast hash join's probe). A NULL key
 * matches nothing; the result is never NULL, so NOT of it is an anti join with NOT EXISTS semantics.
 */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class JoinMatch extends Expr {
    xolve.ops.JoinTable table
    Expr key
    boolean isPredicate() { true }
    void collectColumns(Set<String> into) { key.collectColumns(into) }
    String toString() { "match($table on $key)" }
}

/** A build column's value in the row matching this key; NULL when no row matches (a left join's NULLs) */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class JoinValue extends Expr {
    xolve.ops.JoinTable table
    Expr key
    String column
    boolean isPredicate() { false }
    void collectColumns(Set<String> into) { key.collectColumns(into) }
    String toString() { "${table.name}.$column[$key]" }
}

/**
 * {@code +}, {@code -} or {@code *} in 64-bit whole numbers: a DECIMAL's unscaled values, under the Spark
 * rule. The kernel doesn't check for overflow: whoever runs it must first know, from the batch's
 * largest values, that nothing can ({@link LongBounds}).
 */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class LongArith extends Expr {
    String op
    Expr left, right
    boolean isPredicate() { false }
    void collectColumns(Set<String> into) { left.collectColumns(into); right.collectColumns(into) }
    String toString() { "($left $op $right)" }
}

/** a 64-bit whole number divided by a constant and rounded down (towards minus infinity): what TIMESTAMP arithmetic is made of */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class FloorDiv extends Expr {
    Expr operand
    long by
    boolean isPredicate() { false }
    void collectColumns(Set<String> into) { operand.collectColumns(into) }
    String toString() { "($operand DIV $by)" }
}

/**
 * How far ahead of UTC a time zone's clock is, in microseconds, at a moment (or, {@code local}, at a date and
 * time the clock shows): looked up in the zone's {@link ZoneTable}.
 */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class ClockOffset extends Expr {
    Expr operand
    String zone
    boolean local
    boolean isPredicate() { false }
    void collectColumns(Set<String> into) { operand.collectColumns(into) }
    ClockOffset over(Expr x) { new ClockOffset(x, zone, local) }
    ZoneTable getTable() { ZoneTable.of(zone) }
    String toString() { "offset($operand${local ? ' in' : ', of'} $zone)" }
}

/** whether an expression's 64-bit arithmetic can overflow, given how large each column's values are */
@CompileStatic
class LongBounds {
    /** below 2^63 by more than the rounding of a few double operations */
    private static final double LIMIT = 9.2e18d

    /** the dates and times whose arithmetic is checked against java.time: to the end of the year 9999, and as far back */
    private static final double DAYS = 2_932_897d, MICROS = DAYS * 86_400_000_000d

    static boolean fits(Expr e, Map<String, Double> largest) { bound(e, largest) <= LIMIT }

    /** the largest magnitude of a whole-number expression; infinite if anything inside it may not fit */
    private static double bound(Expr e, Map<String, Double> largest) {
        switch (e) {
            case Col: return largest.getOrDefault(((Col) e).name, 0d)
            case Lit: return ((Lit) e).value == null ? 0d : Math.abs(((Lit) e).value.doubleValue())
            case LongArith:
                def a = (LongArith) e
                double l = bound(a.left, largest), r = bound(a.right, largest)
                return checked(a.op == '*' ? l * r : l + r)
            case Cast: return bound(((Cast) e).operand, largest)
            case FloorDiv: return bound(((FloorDiv) e).operand, largest) / Math.abs((double) ((FloorDiv) e).by) + 1d
            case ClockOffset: return bound(((ClockOffset) e).operand, largest) > MICROS ? Double.POSITIVE_INFINITY : 18d * 3_600_000_000d
            case DateFn:
                def f = (DateFn) e
                double days = 0d
                for (Expr x : f.args) {
                    double d = bound(x, largest)
                    if (d > DAYS) return Double.POSITIVE_INFINITY
                    days += d
                }
                // trunc_month, add_days, diff_week: a day count, or a number of days at most; the rest are parts
                if (f.function.contains('_')) return days + Math.abs((double) f.amount) * 31d + 400d
                return 10_000d
            case Case:
                def c = (Case) e
                double most = 0d
                for (Expr x : c.conditions) most = Math.max(most, inner(x, largest))
                for (Expr x : c.values) most = Math.max(most, bound(x, largest))
                return c.otherwise == null ? most : Math.max(most, bound(c.otherwise, largest))
            default: return inner(e, largest)
        }
    }

    /** a node that isn't a whole number itself: 0, unless something under it may not fit */
    private static double inner(Expr e, Map<String, Double> largest) {
        List<Expr> parts = new ArrayList<>()
        if (e instanceof Cmp) { parts.add(((Cmp) e).left); parts.add(((Cmp) e).right) }
        else if (e instanceof Logic) { parts.add(((Logic) e).left); parts.add(((Logic) e).right) }
        else if (e instanceof Arith) { parts.add(((Arith) e).left); parts.add(((Arith) e).right) }
        else if (e instanceof Not) parts.add(((Not) e).operand)
        else if (e instanceof IsNull) parts.add(((IsNull) e).operand)
        else if (e instanceof Call) parts.addAll(((Call) e).args)
        else if (e instanceof DateFn) parts.addAll(((DateFn) e).args)
        else if (e instanceof Case) parts.add(e)
        for (Expr x : parts) if (bound(x, largest) > LIMIT) return Double.POSITIVE_INFINITY
        0d
    }

    private static double checked(double v) { v <= LIMIT ? v : Double.POSITIVE_INFINITY }
}

/**
 * A string column against constant strings: {@code ==}, {@code !=}, {@code <}, {@code <=}, {@code >},
 * {@code >=} (one value; strings ordered by their UTF-8 bytes, unsigned, as Spark and Parquet's
 * statistics order them), {@code in} (the values), {@code like} (one SQL pattern: % and _),
 * {@code regex} (a pattern and its flags, {@link RegularExpression}), {@code isnull} and {@code isnotnull}. A NULL value gives NULL, except for the null tests.
 * <p>
 * Kernels don't read strings: the planner evaluates each of these on the host, once per distinct
 * string where the scan gives codes (StringPredicateOperator), into a hidden INT column of 1, 0
 * and NULL, and the kernel compares that column with 1. So a string predicate combines with the
 * rest of a filter or a CASE as any other predicate does, in the same kernel.
 */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class StrPred extends Expr {
    String column
    String op
    List<String> values
    boolean isPredicate() { true }
    void collectColumns(Set<String> into) { into << column }
    String toString() {
        def quoted = values.collect { "'" + it.replace("'", "''") + "'" }
        switch (op) {
            case 'in': return "($column IN (${quoted.join(', ')}))"
            case 'like': return "($column LIKE ${quoted[0]})"
            case 'regex': return "REGEXP_LIKE($column, ${quoted[0]}${values[1] ? ", ${quoted[1]}" : ''})"
            case 'isnull': return "($column IS NULL)"
            case 'isnotnull': return "($column IS NOT NULL)"
            default: return "($column $op ${quoted[0]})"
        }
    }
}
