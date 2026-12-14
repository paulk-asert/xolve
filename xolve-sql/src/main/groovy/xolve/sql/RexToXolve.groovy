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
package xolve.sql

import groovy.transform.CompileStatic
import groovy.transform.TupleConstructor
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rex.RexBuilder
import org.apache.calcite.rex.RexCall
import org.apache.calcite.rex.RexInputRef
import org.apache.calcite.rex.RexLiteral
import org.apache.calcite.rex.RexNode
import org.apache.calcite.rex.RexUtil
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.type.SqlTypeName
import xolve.expr.*

/**
 * Calcite's scalar expressions (RexNode) to Xolve's IR, typed as Calcite types them:
 * <ul>
 *   <li>REAL is float, DOUBLE and FLOAT are double (as in Calcite), INTEGER is int, BOOLEAN a predicate</li>
 *   <li>each call is computed in its Calcite result type: operands get explicit casts, and literals
 *   (DECIMAL ones included) become literals of that type</li>
 *   <li>whole numbers, and decimal constants with them, are computed exactly in 64 bits ({@link Decimals})</li>
 *   <li>comparisons are exact for INTEGER with INTEGER, else in the wider of float and double; a
 *   DECIMAL or DOUBLE operand makes it double, so {@code price > 20.1} compares exactly</li>
 *   <li>division of floating point values is IEEE (x / 0 is Infinity or NaN), as Calcite computes it</li>
 * </ul>
 * Strings: a string column compared with a string literal (=, <>, <, <=, >, >=, and so IN), LIKE
 * and IS [NOT] NULL are string predicates ({@link StrPred}), which the host evaluates and the
 * kernel combines; a CHAR literal's trailing spaces are dropped (SQL's PAD SPACE, and Calcite pads
 * an IN list's literals to one length). DATE is a day count, an INT to the kernels, and a DATE
 * literal is its day count.
 * <p>
 * Refused, with the reason: whole numbers that might not fit 64 bits, casts of strings to numbers, strings beyond a bare column compared
 * with constants, and operators with no kernel equivalent.
 */
@CompileStatic
class RexToXolve {
    static class Refused extends RuntimeException {
        Refused(String message) { super(message) }
    }

    /**
     * An expression and the type it computes in: int, bigint, float, double, bool, decimal, timestamp or string.
     * A decimal is a constant, or a whole number of units of 10^-scale ({@link Decimals}).
     */
    @TupleConstructor
    static class Typed {
        Expr expr
        String type
        int scale
    }

    static final Map<String, String> FUNCTIONS = [SQRT: 'sqrt', ABS: 'abs', EXP: 'exp', LN: 'ln', POWER: 'pow',
                                                 FLOOR: 'floor', CEIL: 'ceil', CEILING: 'ceil', SIN: 'sin', COS: 'cos',
                                                 TAN: 'tan', ASIN: 'asin', ACOS: 'acos', ATAN: 'atan', SIGN: 'sign',
                                                 TANH: 'tanh', GREATEST: 'greatest', LEAST: 'least',
                                                 MOD: 'mod', LOG10: 'log10', XOLVE_LOG: 'logbase', ATAN2: 'atan2']

    private final List<String> names
    private final RexBuilder rexBuilder
    /** makes EMBED('text' [, model])'s constant vector (XolveSql's registered embedders); null: refused */
    java.util.function.Function<RexCall, float[]> embedder
    /** set by XolveSql for a projection that is an approximate similarity, which it may then probe an index for */
    boolean approximateAllowed
    /** the session's time zone: whose clock says what date and time a TIMESTAMP WITH TIME ZONE is, and what moment a TIMESTAMP is */
    String zone = java.time.ZoneId.systemDefault().id
    /** when the statement began, which CURRENT_TIMESTAMP is a literal of by now */
    java.time.Instant now

    /** the columns that hold decimals as whole units, and their scales ({@link Decimals}); any other DECIMAL is in DOUBLE */
    Map<String, Integer> scales = [:]
    /** the BOOLEAN columns that are numbers, 1 or 0 */
    Set<String> flags = [] as Set
    /** the approximate search the last translation asked for, if any */
    VectorFunctions.Approximate approximate

    /** @param names the Xolve column name of each input field, by position */
    RexToXolve(List<String> names, RexBuilder rexBuilder) {
        this.names = names
        this.rexBuilder = rexBuilder
    }

    static String kernelType(RelDataType t) {
        switch (t.sqlTypeName) {
            case SqlTypeName.INTEGER:
            case SqlTypeName.SMALLINT:
            case SqlTypeName.TINYINT:
            case SqlTypeName.DATE: return 'int'      // a day count
            case SqlTypeName.TIMESTAMP: return 'timestamp'      // microseconds, in 64 bits
            case SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE: case SqlTypeName.TIMESTAMP_TZ: return 'instant'      // the same, from 1970 at UTC
            case SqlTypeName.REAL: return 'float'
            case SqlTypeName.FLOAT:
            case SqlTypeName.DOUBLE: return 'double'
            case SqlTypeName.DECIMAL: return 'decimal'
            case SqlTypeName.BIGINT: return 'bigint'
            case SqlTypeName.BOOLEAN: return 'bool'
            case SqlTypeName.CHAR:
            case SqlTypeName.VARCHAR: return 'string'
            case SqlTypeName.NULL: return 'null'
            case SqlTypeName.ARRAY: return 'vector'      // a vector column: FIXED_LEN_BYTE_ARRAY of floats
            default: return t.sqlTypeName.name().toLowerCase()
        }
    }

    Typed translate(RexNode node) {
        switch (node) {
            case RexInputRef:
                def ref = (RexInputRef) node
                String column = names[ref.index], type = kernelType(ref.type)
                if (type == 'bool' && column in flags) return new Typed(new Cmp('!=', new Col(column), new Lit(0, 'int')), type)
                if (type != 'decimal') return new Typed(new Col(column), type)
                return scales.containsKey(column) ? new Typed(new Col(column), type, scales[column]) : new Typed(new Col(column), 'double')
            case RexLiteral: return literal((RexLiteral) node)
            case RexCall: return call((RexCall) node)
        }
        throw new Refused("${node.class.simpleName} $node")
    }

    /** an expression whose value leaves Xolve SQL: a decimal is the nearest DOUBLE */
    Expr output(RexNode node) {
        def t = translate(node)
        t.type == 'decimal' ? Decimals.toDouble(t) : t.expr
    }

    /** a similarity function: a vector column against a constant vector, in either order */
    private Typed similarity(RexCall c, String metric) {
        RexNode column = c.operands[0]
        float[] q = constantVector(c.operands[1])
        if (q == null) {
            q = constantVector(c.operands[0])
            column = c.operands[1]
        }
        if (q == null) {
            throw new Refused("${c.operator.name}: a vector column against a constant vector (ARRAY[...], EMBED('text') or a parameter): $c")
        }
        def col = translate(VectorFunctions.stripCast(column))
        if (!(col.expr instanceof Col) || col.type != 'vector') throw new Refused("${c.operator.name}: ${column} is not a vector column")
        if (q.length == 0) throw new Refused("${c.operator.name}: an empty vector")
        if (VectorFunctions.isApproximate(c.operator)) {
            if (!approximateAllowed) {
                throw new Refused("${c.operator.name} only as the ORDER BY key of a LIMIT over a table with a vector index " +
                        "(VectorIndex); elsewhere write ${c.operator.name - '_APPROXIMATE'} for the exact score: $c")
            }
            Integer nprobe = null
            if (c.operands.size() > 2) {
                def n = VectorFunctions.stripCast(c.operands[2])
                if (!(n instanceof RexLiteral) || ((RexLiteral) n).null) throw new Refused("${c.operator.name}: nprobe must be a number, not ${c.operands[2]}")
                nprobe = ((RexLiteral) n).getValueAs(Integer)
                if (nprobe < 1) throw new Refused("${c.operator.name}: nprobe of at least 1, not $nprobe")
            }
            approximate = new VectorFunctions.Approximate(column: ((Col) col.expr).name, metric: metric, query: q, nprobe: nprobe)
        }
        Expr e = metric == 'cosine_distance'
                ? new Arith('-', new Lit(1f, 'float'), new VectorSimilarity('cosine', col.expr, q))
                : new VectorSimilarity(metric, col.expr, q)
        new Typed(e, 'float')
    }

    private float[] constantVector(RexNode n) {
        float[] v = VectorFunctions.arrayLiteral(n)
        if (v != null) return v
        if (!VectorFunctions.isEmbed(n)) return null
        if (embedder == null) throw new Refused("EMBED: no embedding model here")
        embedder.apply((RexCall) VectorFunctions.stripCast(n))
    }

    /** a predicate (filter, CASE condition): BOOLEAN-typed */
    Expr predicate(RexNode node) {
        def t = translate(node)
        if (t.type != 'bool') throw new Refused("$node is not a predicate")
        t.expr
    }

    private Typed literal(RexLiteral l) {
        String type = kernelType(l.type)
        if (l.null) return new Typed(type == 'bool' ? (Expr) new PredLit(null) : new Lit(null, type in ['timestamp', 'instant'] ? 'long' : numeric(type) ? type : 'float'), type)
        switch (type) {
            case 'bool': return new Typed(new PredLit(l.getValueAs(Boolean)), 'bool')
            case 'int': return new Typed(new Lit(l.getValueAs(Integer), 'int'), 'int')
            case 'timestamp': return new Typed(micros(l.getValueAs(org.apache.calcite.util.TimestampString).toString(), l), 'timestamp')
            case 'instant': return new Typed(moment(l, l), 'instant')
            case 'bigint':
                long v = l.getValueAs(Long)
                return v < Integer.MIN_VALUE || v > Integer.MAX_VALUE ? new Typed(new Lit(v, 'long'), 'bigint') : new Typed(new Lit((int) v, 'int'), 'int')
            case 'float': return new Typed(new Lit(l.getValueAs(Float), 'float'), 'float')
            case 'double': return new Typed(new Lit(l.getValueAs(Double), 'double'), 'double')
            // the exact value is kept until the context says which type it is used in
            case 'decimal': return new Typed(new Lit(l.getValueAs(BigDecimal), 'double'), 'decimal')
        }
        if (l.type.sqlTypeName in [SqlTypeName.CHAR, SqlTypeName.VARCHAR])
            throw new Refused("a string in an expression or predicate ($l): Xolve's kernels compute and compare numbers; strings pass through")
        throw new Refused("literal $l of type ${l.type}")
    }

    /**
     * A value as a moment: one already, or a date and time (or a DATE's midnight) by the session's clock. A
     * string constant may say its own offset or zone. What is so much from CURRENT_TIMESTAMP is worked out
     * from when the statement began, which its date and time alone don't say in the hour a clock shows twice.
     */
    Expr moment(RexNode n, Object where) {
        if (isNull(n)) return new Lit(null, 'long')
        switch (kernelType(n.type)) {
            case 'instant':
                // Calcite's literal of one is at UTC, whatever the session's zone
                if (n instanceof RexLiteral) return TimeFn.moment(timestamp((RexLiteral) n), 'UTC')
                return translate(n).expr
            case 'timestamp':
                if (isNow(n)) return TimeFn.instantOf(now)
                if (n instanceof RexCall && n.kind in [SqlKind.PLUS, SqlKind.MINUS] && ((RexCall) n).operands.any { isNow(it) }) {
                    return DateFunctions.interval((RexCall) n, this, TimeFn.instantOf(now))
                }
                return TimeFn.moment(translate(n).expr, zone)
            case 'int':
                if (n.type.sqlTypeName == SqlTypeName.DATE) return TimeFn.moment(TimeFn.ofDate(translate(n).expr), zone)
                break
            case 'string':
                String text = stringLiteral(n)
                if (text != null) return moment(text, zone, where)
        }
        throw new Refused("a ${n.type.sqlTypeName} as a TIMESTAMP WITH TIME ZONE: $where")
    }

    private static boolean isNull(RexNode n) { n instanceof RexLiteral && ((RexLiteral) n).null }

    private boolean isNow(RexNode n) {
        now != null && n instanceof RexLiteral && n.type.sqlTypeName == SqlTypeName.TIMESTAMP && !isNull(n) &&
                timestamp((RexLiteral) n).value.longValue() == TimeFn.micros(now) + ZoneTable.of(zone).offset(TimeFn.micros(now), false)
    }

    private static Lit timestamp(RexLiteral l) { micros(l.getValueAs(org.apache.calcite.util.TimestampString).toString(), l) }

    /** '2026-01-31 10:30:00+02:00', '... Europe/Paris', '...Z', or by the session's clock */
    static Expr moment(String text, String zone, Object where) {
        def m = text.trim() =~ /(\d{4,}-\d\d-\d\d(?:[ T][\d:.]+)?)\s*(\S.*)?/
        if (!m.matches()) throw new Refused("'$text' isn't a date and time: $where")
        String own = m.group(2)
        try {
            // an offset may be of hours alone, +02
            TimeFn.moment(micros(m.group(1), where), own == null ? zone : java.time.ZoneId.of(own).id)
        } catch (java.time.DateTimeException e) {
            throw new Refused("'$text': ${e.message}: $where")
        }
    }

    /** 'yyyy-MM-dd' and, for a TIMESTAMP, ' HH:mm[:ss[.ffffff]]', as microseconds */
    private static Lit micros(String text, Object where) {
        try {
            String t = text.trim().replace(' ', 'T')
            TimeFn.literal(t.contains('T') ? java.time.LocalDateTime.parse(t) : java.time.LocalDate.parse(t).atStartOfDay())
        } catch (java.time.format.DateTimeParseException | UnsupportedOperationException e) {
            throw new Refused("$where: ${e.message}")
        }
    }

    private Typed call(RexCall c) {
        // the AI functions XolveSql didn't take out as steps: where it can't put them
        if (c.operator == AiFunctions.AI_FILTER) {
            throw new Refused("AI_FILTER only as a condition of its own, ANDed with the rest of the WHERE clause " +
                    "(not under OR, NOT or CASE, nor in SELECT): $c")
        }
        if (c.operator == AiFunctions.AI_CLASSIFY) throw new Refused("AI_CLASSIFY here: $c")
        String metric = VectorFunctions.metric(c.operator)
        if (metric != null) return similarity(c, metric)
        if (c.operator == VectorFunctions.EMBED) throw new Refused("EMBED only as a similarity function's constant vector: $c")
        if (!(c.kind in [SqlKind.IS_NULL, SqlKind.IS_NOT_NULL]) && c.operands.any { kernelType(it.type) == 'vector' }) {
            throw new Refused("a vector is read only by a similarity function (COSINE_SIMILARITY, COSINE_DISTANCE, INNER_PRODUCT, L2_DISTANCE): $c")
        }
        def date = DateFunctions.translate(c, this)
        // hours and the like are INTEGERs here, whatever width Calcite gives them
        if (date != null) return new Typed(date, kernelType(c.type) in ['timestamp', 'instant'] ? kernelType(c.type) : 'int')
        SqlKind kind = c.kind
        String type = kernelType(c.type)
        if (type == 'decimal') {
            def d = decimal(c)
            if (d != null) return d
            type = 'double'          // one of its operands is
        }
        switch (kind) {
            case SqlKind.SEARCH: return translate(RexUtil.expandSearch(rexBuilder, null, c))
            case SqlKind.PLUS: return arith('+', c, type)
            case SqlKind.MINUS: return arith('-', c, type)
            case SqlKind.TIMES: return arith('*', c, type)
            case SqlKind.DIVIDE: return arith('/ieee', c, type)
            case SqlKind.MINUS_PREFIX:
                if (type in ['int', 'bigint']) return new Typed(new LongArith('-', WholeNumbers.whole(0), whole(translate(c.operands[0]), c)), type)
                approximate(type, c)
                return new Typed(new Arith('-', new Lit(0, type), as(translate(c.operands[0]), type, c)), type)
            case SqlKind.PLUS_PREFIX: return translate(c.operands[0])
            case SqlKind.GREATER_THAN: return cmp('>', c)
            case SqlKind.GREATER_THAN_OR_EQUAL: return cmp('>=', c)
            case SqlKind.LESS_THAN: return cmp('<', c)
            case SqlKind.LESS_THAN_OR_EQUAL: return cmp('<=', c)
            case SqlKind.EQUALS: return cmp('==', c)
            case SqlKind.NOT_EQUALS: return cmp('!=', c)
            case SqlKind.AND:
            case SqlKind.OR:
                String op = kind == SqlKind.AND ? 'and' : 'or'
                Expr e = predicate(c.operands[0])
                for (int i = 1; i < c.operands.size(); i++) e = new Logic(op, e, predicate(c.operands[i]))
                return new Typed(e, 'bool')
            case SqlKind.NOT: return new Typed(new Not(predicate(c.operands[0])), 'bool')
            case SqlKind.STARTS_WITH: case SqlKind.ENDS_WITH:
                String col = stringColumn(c.operands[0]), text = StringFunctions.constant(c.operands[1])
                if (col == null || text == null) throw new Refused("${c.operator.name} other than of a string column and a constant: $c")
                text = text.replaceAll(/[\\%_]/) { String ch -> '\\' + ch }
                return new Typed(new StrPred(col, 'like', [kind == SqlKind.STARTS_WITH ? text + '%' : '%' + text]), 'bool')
            case SqlKind.LIKE:
                return new Typed(like(c), 'bool')
            case SqlKind.IS_NULL:
            case SqlKind.IS_NOT_NULL:
                def operand = translate(c.operands[0])
                if (operand.type == 'string' && operand.expr instanceof Col) {
                    return new Typed(new StrPred(((Col) operand.expr).name, kind == SqlKind.IS_NOT_NULL ? 'isnotnull' : 'isnull', []), 'bool')
                }
                // kernels read numeric columns only (a string column's validity isn't device memory yet)
                if (operand.type == 'string') throw new Refused("IS NULL on a string column: $c")
                return new Typed(new IsNull(operand.expr, kind == SqlKind.IS_NOT_NULL), 'bool')
            // never NULL: what isn't true is false, or NULL
            case SqlKind.IS_TRUE: return new Typed(new Case([predicate(c.operands[0])], [(Expr) new PredLit(true)], new PredLit(false)), 'bool')
            case SqlKind.IS_NOT_TRUE: return new Typed(new Case([predicate(c.operands[0])], [(Expr) new PredLit(false)], new PredLit(true)), 'bool')
            case SqlKind.IS_FALSE: return new Typed(new Case([(Expr) new Not(predicate(c.operands[0]))], [(Expr) new PredLit(true)], new PredLit(false)), 'bool')
            case SqlKind.IS_NOT_FALSE: return new Typed(new Case([(Expr) new Not(predicate(c.operands[0]))], [(Expr) new PredLit(false)], new PredLit(true)), 'bool')
            case SqlKind.CAST: return cast(c, type)
            case SqlKind.CASE: return caseWhen(c, type)
        }
        if (c.operator.name.toUpperCase().startsWith('ST_')) return spatial(c)
        if (c.operator.name == 'REGEXP_LIKE') return regularExpression(c)
        // a REAL's function has no type of its own: in a kernel that is float, and after a GROUP BY, where the
        // aggregates are DOUBLE, it is computed as they are (the cents of a large total don't fit a float)
        String computed = type == 'float' ? null : type
        String name = c.operator.name.toUpperCase()
        // whole numbers are computed in 64 bits, exactly
        if (type in ['int', 'bigint']) {
            def x = c.operands ? c.operands[0] : null
            switch (name) {
                case 'FLOOR': case 'CEIL': case 'CEILING': return translate(x)
                case 'ABS': return new Typed(WholeNumbers.abs(whole(translate(x), c)), type)
                case 'SIGN': return new Typed(WholeNumbers.sign(whole(translate(x), c)), type)
                case 'MOD': return new Typed(WholeNumbers.mod(whole(translate(x), c), divisor(c)), type)
            }
        }
        switch (name) {
            case 'ROUND': return places('round', c, type, computed)
            case 'TRUNC': case 'TRUNCATE': return places('trunc', c, type, computed)
            case 'PI': return new Typed(new Lit(Math.PI, 'double'), 'double')
            // as Math.toRadians and toDegrees have them
            case 'RADIANS': return new Typed(new Arith('*', as(translate(c.operands[0]), 'double', c), new Lit(0.017453292519943295d, 'double')), 'double')
            case 'DEGREES': return new Typed(new Arith('*', as(translate(c.operands[0]), 'double', c), new Lit(57.29577951308232d, 'double')), 'double')
        }
        String function = FUNCTIONS[name]
        if (function != null) {
            approximate(type, c)
            return new Typed(new Call(function, c.operands.collect { as(translate(it), type, c) }, computed), type)
        }
        throw new Refused("${c.operator.name} ($kind) has no Xolve kernel equivalent")
    }

    /** a call of type DECIMAL, exactly; null if an operand is a DOUBLE (a quotient, or an aggregate), as the result then is */
    private Typed decimal(RexCall c) {
        if (c.kind == SqlKind.CAST) return Decimals.cast(translate(c.operands[0]), c.operands[0].type, c.type, c)
        int n = c.operands.size()
        if (c.kind == SqlKind.CASE) {
            List<Typed> values = (0..<n).findAll { int i -> i % 2 == 1 || i == n - 1 }.collect { int i -> translate(c.operands[i]) }
            if (!values.every { Decimals.exact(it) }) return null
            List<Expr> conditions = (0..<(n - 1)).findAll { int i -> i % 2 == 0 }.collect { int i -> predicate(c.operands[i]) }
            return Decimals.choose(conditions, values.take(conditions.size()), n % 2 == 1 ? values.last() : null, c)
        }
        String name = c.operator.name.toUpperCase()
        if (!(c.kind in [SqlKind.PLUS, SqlKind.MINUS, SqlKind.TIMES, SqlKind.DIVIDE, SqlKind.MINUS_PREFIX, SqlKind.PLUS_PREFIX]) &&
                !(name in ['FLOOR', 'CEIL', 'CEILING', 'ABS', 'SIGN', 'MOD', 'ROUND', 'TRUNC', 'TRUNCATE'])) return null
        def x = translate(c.operands[0]), y = n > 1 ? translate(c.operands[1]) : null
        if (!Decimals.exact(x) || (y != null && !Decimals.exact(y))) return null
        switch (c.kind) {
            case SqlKind.PLUS: return Decimals.arith('+', x, y, c)
            case SqlKind.MINUS: return Decimals.arith('-', x, y, c)
            case SqlKind.TIMES: return Decimals.arith('*', x, y, c)
            case SqlKind.DIVIDE: return Decimals.arith('/ieee', x, y, c)
            case SqlKind.MINUS_PREFIX: return Decimals.negate(x, c)
            case SqlKind.PLUS_PREFIX: return x
        }
        switch (name) {
            case 'FLOOR': return Decimals.floor(x, c)
            case 'ABS': return Decimals.abs(x, c)
            case 'SIGN': return Decimals.sign(x, c)
            case 'MOD': return Decimals.mod(x, y, c)
            case 'ROUND': return Decimals.places('round', x, placesOf(c), c)
            case 'TRUNC': case 'TRUNCATE': return Decimals.places('trunc', x, placesOf(c), c)
            default: return Decimals.ceil(x, c)
        }
    }

    /** a whole number as the 64-bit arithmetic takes it */
    static Expr whole(Typed t, Object where) {
        if (t.expr instanceof Lit && ((Lit) t.expr).value == null) return new Lit(null, 'long')
        if (!(t.type in ['int', 'bigint'])) throw new Refused("a ${t.type} in whole-number arithmetic: $where")
        t.expr instanceof Lit ? (Expr) WholeNumbers.whole(((Lit) t.expr).value.longValue()) : t.type == 'bigint' && t.expr instanceof Col ? t.expr : new Cast(t.expr, 'long')
    }

    /** what a whole number is divided by: NULL comes of a 0 among the rows, but a constant one is a mistake */
    private Expr divisor(RexCall c) {
        def by = whole(translate(c.operands[1]), c)
        if (by instanceof Lit && ((Lit) by).value != null && ((Lit) by).value.longValue() == 0L) throw new Refused("a division by 0: $c")
        by
    }

    /** ROUND and TRUNC, (x) and (x, d), d a constant; an integer with no decimals to lose is itself */
    private Typed places(String function, RexCall c, String type, String computed) {
        int places = placesOf(c)
        if (type in ['int', 'bigint']) {
            def x = translate(c.operands[0])
            return places >= 0 ? x : new Typed(new Call(function, [whole(x, c), (Expr) WholeNumbers.whole(places)], 'long'), type)
        }
        approximate(type, c)
        new Typed(new Call(function, [as(translate(c.operands[0]), type, c), new Lit(places, type)], computed), type)
    }

    private static int placesOf(RexCall c) {
        Double places = c.operands.size() > 1 ? constant(c.operands[1]) : (Double) 0d
        if (places == null || places != Math.rint(places) || Math.abs(places) > 300) throw new Refused("${c.operator.name}'s number of places has to be a constant whole number: $c")
        places.intValue()
    }

    // ---- spatial: a point of columns against a constant geometry (Calcite's ST_ functions, as Sedona names them)

    static final Map<String, String> SPATIAL_PREDICATES = [ST_CONTAINS: 'contains', ST_WITHIN: 'within', ST_INTERSECTS: 'intersects',
                                                          ST_TOUCHES: 'touches', ST_OVERLAPS: 'overlaps', ST_CROSSES: 'crosses',
                                                          ST_EQUALS: 'equals', ST_DISJOINT: 'disjoint']

    private Typed spatial(RexCall c) {
        String name = c.operator.name.toUpperCase()
        String op = SPATIAL_PREDICATES[name]
        if (op != null) {
            def a = c.operands[0], b = c.operands[1]
            Shape sa = shapeOf(a), sb = shapeOf(b)
            List<Expr> pa = sa == null ? pointOf(a) : null, pb = sb == null ? pointOf(b) : null
            if (pa != null && sb != null) return new Typed(Spatial.relate(op, pa[0], pa[1], sb), 'bool')
            if (sa != null && pb != null) return new Typed(Spatial.relate(op, sa, pb[0], pb[1], true), 'bool')
            throw new Refused("$name needs ST_Point(x, y) of columns on one side and a constant geometry on the other: $c")
        }
        switch (name) {
            case 'ST_X':
            case 'ST_Y':
                def p = pointOf(c.operands[0])
                if (p == null) throw new Refused("$name of something other than ST_Point(x, y): $c")
                return new Typed(name == 'ST_X' ? p[0] : p[1], 'double')
            case 'ST_DISTANCE':
            case 'ST_DWITHIN':
                def a = c.operands[0], b = c.operands[1]
                Shape sa = shapeOf(a), sb = shapeOf(b)
                List<Expr> p = sa == null ? pointOf(a) : pointOf(b)
                Shape q = sa ?: sb
                if (p == null || q == null || !q.point) throw new Refused("$name between ST_Point(x, y) of columns and a constant point: $c")
                if (name == 'ST_DISTANCE') return new Typed(Spatial.distance(p[0], p[1], q.px, q.py), 'double')
                Double d = constant(c.operands[2])
                if (d == null) throw new Refused("ST_DWithin's distance must be a constant: $c")
                return new Typed(Spatial.dwithin(p[0], p[1], q.px, q.py, d), 'bool')
        }
        throw new Refused("${c.operator.name}: not one of Xolve's spatial functions (point against constant geometry predicates, ST_DWithin, ST_Distance, ST_X, ST_Y)")
    }

    /** ST_Point(x, y) or ST_MakePoint(x, y) of non-constant operands: [x, y] as double expressions, else null */
    private List<Expr> pointOf(RexNode n) {
        if (!(n instanceof RexCall)) return null
        def c = (RexCall) n
        if (!(c.operator.name.toUpperCase() in ['ST_POINT', 'ST_MAKEPOINT']) || c.operands.size() != 2) return null
        c.operands.collect { RexNode o -> as(translate(o), 'double', c) }
    }

    /** a geometry Calcite can't vary per row: ST_GeomFromText('...'), ST_MakeEnvelope(...) or ST_Point of constants */
    private Shape shapeOf(RexNode n) {
        if (!(n instanceof RexCall)) return null
        def c = (RexCall) n
        String name = c.operator.name.toUpperCase()
        switch (name) {
            case 'ST_GEOMFROMTEXT':
            case 'ST_GEOMFROMWKT':
            case 'ST_POLYFROMTEXT':
            case 'ST_MPOLYFROMTEXT':
            case 'ST_POINTFROMTEXT':
                if (!(c.operands[0] instanceof RexLiteral)) return null
                try {
                    return Shape.parse(((RexLiteral) c.operands[0]).getValueAs(String))
                } catch (IllegalArgumentException e) {
                    throw new Refused("geometry ${c.operands[0]}: ${e.message}")
                }
            case 'ST_MAKEENVELOPE':
                def v = c.operands.take(4).collect { constant(it) }
                if (v.contains(null)) return null
                return Shape.box(v[0], v[1], v[2], v[3])
            case 'ST_POINT':
            case 'ST_MAKEPOINT':
                def v = c.operands.collect { constant(it) }
                if (v.size() != 2 || v.contains(null)) return null
                return Shape.point(v[0], v[1])
        }
        null
    }

    /** a numeric literal (or its negation, or a cast of it), else null */
    private static Double constant(RexNode n) {
        if (n instanceof RexLiteral) {
            def v = ((RexLiteral) n).getValueAs(BigDecimal)
            return v == null ? null : v.doubleValue()
        }
        if (n instanceof RexCall) {
            def c = (RexCall) n
            if (c.kind == SqlKind.MINUS_PREFIX) { def v = constant(c.operands[0]); return v == null ? null : -v }
            if (c.kind == SqlKind.CAST) return constant(c.operands[0])
        }
        null
    }

    private Typed arith(String op, RexCall c, String type) {
        if (type in ['int', 'bigint']) {
            def l = whole(translate(c.operands[0]), c)
            // SQL's division of integers is one too
            return new Typed(op == '/ieee' ? WholeNumbers.quotient(l, divisor(c)) : new LongArith(op, l, whole(translate(c.operands[1]), c)), type)
        }
        approximate(type, c)
        new Typed(new Arith(op, as(translate(c.operands[0]), type, c), as(translate(c.operands[1]), type, c)), type)
    }

    static final Map<String, String> FLIP = ['>': '<', '>=': '<=', '<': '>', '<=': '>=', '==': '==', '!=': '!=']

    private Typed cmp(String op, RexCall c) {
        String lc = stringColumn(c.operands[0]), rc = stringColumn(c.operands[1])
        String lv = stringLiteral(c.operands[0]), rv = stringLiteral(c.operands[1])
        // a column with itself, as Calcite writes what can't be true: so or not, but NULL where the column is
        if (lc != null && lc == rc) {
            return new Typed(new Case([(Expr) new StrPred(lc, 'isnotnull', [])], [(Expr) new PredLit(op in ['==', '<=', '>='])], new PredLit(null)), 'bool')
        }
        if (lc != null && rv != null) return new Typed(new StrPred(lc, op, [rv]), 'bool')
        if (rc != null && lv != null) return new Typed(new StrPred(rc, FLIP[op], [lv]), 'bool')
        def l = translate(c.operands[0]), r = translate(c.operands[1])
        [l, r].each { Typed t -> if (t.type == 'string') throw new Refused("string comparison $c") }
        if ('instant' in [l.type, r.type]) return new Typed(new Cmp(op, moment(c.operands[0], c), moment(c.operands[1], c)), 'bool')
        if ('timestamp' in [l.type, r.type]) {
            if (l.type != r.type) throw new Refused("a ${l.type == 'timestamp' ? r.type : l.type} compared with a TIMESTAMP: $c")
            return new Typed(new Cmp(op, l.expr, r.expr), 'bool')
        }
        // decimals, and a BIGINT with one: exactly (an INTEGER and a constant are exact in DOUBLE too)
        if (Decimals.exact(l) && Decimals.exact(r) && 'decimal' in [l.type, r.type] && ('bigint' in [l.type, r.type] || [l, r].any { it.type == 'decimal' && !(it.expr instanceof Lit) })) {
            return new Typed(Decimals.compare(op, l, r, c), 'bool')
        }
        // whole numbers as they are: a BIGINT in 64 bits
        if ('bigint' in [l.type, r.type] && l.type in ['int', 'bigint'] && r.type in ['int', 'bigint']) return new Typed(new Cmp(op, l.expr, r.expr), 'bool')
        String type = l.type == 'int' && r.type == 'int' ? 'int'
                : [l.type, r.type].any { it in ['double', 'decimal', 'bigint'] } ? 'double' : 'float'
        new Typed(new Cmp(op, as(l, type, c), as(r, type, c)), 'bool')
    }

    /** the column, if n is a string column (or a cast of one to another string type) */
    private String stringColumn(RexNode n) {
        if (n instanceof RexCall && ((RexCall) n).kind == SqlKind.CAST && kernelType(n.type) == 'string' && !StringFunctions.cuts((RexCall) n)) n = ((RexCall) n).operands[0]
        n instanceof RexInputRef && kernelType(n.type) == 'string' ? names[((RexInputRef) n).index] : null
    }

    /** the value, if n is a string literal (or a cast of one): a CHAR's padding dropped */
    private static String stringLiteral(RexNode n) {
        if (n instanceof RexCall && ((RexCall) n).kind == SqlKind.CAST && kernelType(n.type) == 'string') n = ((RexCall) n).operands[0]
        if (!(n instanceof RexLiteral) || kernelType(n.type) != 'string' || ((RexLiteral) n).null) return null
        String v = ((RexLiteral) n).getValueAs(String)
        n.type.sqlTypeName == SqlTypeName.CHAR ? v.replaceFirst(/ +$/, '') : v
    }

    /** REGEXP_LIKE(column, 'pattern' [, 'flags']), with the meaning of the standard's LIKE_REGEX */
    private Typed regularExpression(RexCall c) {
        String col = stringColumn(c.operands[0])
        List<String> given = c.operands.drop(1).collect { StringFunctions.constant(it) }
        if (col == null || given.contains(null)) throw new Refused("REGEXP_LIKE other than of a string column and a constant: $c")
        if (given.size() == 1) given << ''
        try {
            RegularExpression.compile(given[0], given[1])
        } catch (UnsupportedOperationException e) {
            throw new Refused(e.message)
        }
        new Typed(new StrPred(col, 'regex', given), 'bool')
    }

    /** column LIKE 'pattern' [ESCAPE 'c'], as the matcher reads patterns (backslash escapes) */
    private Expr like(RexCall c) {
        String col = stringColumn(c.operands[0])
        if (StringFunctions.isILike(c)) throw new Refused("ILIKE here: $c")
        // its spaces are part of it, unlike those of a string that is compared
        String pattern = c.operands.size() > 1 ? StringFunctions.constant(c.operands[1]) : null
        if (col == null || pattern == null) throw new Refused("LIKE other than a string column against a pattern: $c")
        String escape = c.operands.size() > 2 ? stringLiteral(c.operands[2]) : null
        def p = new StringBuilder()
        for (int i = 0; i < pattern.length(); i++) {
            char ch = pattern.charAt(i)
            if (escape != null && escape.length() == 1 && ch == escape.charAt(0) && i + 1 < pattern.length()) p.append('\\').append(pattern.charAt(++i))
            else if (ch == (char) '\\') p.append('\\\\')                  // a backslash is literal without ESCAPE
            else p.append(ch)
        }
        new StrPred(col, 'like', [p.toString()])
    }

    private Typed cast(RexCall c, String type) {
        def from = c.operands[0]
        // a string constant as a DATE or TIMESTAMP, written out or compared with one
        if (type == 'instant') return new Typed(moment(from, c), type)
        if (kernelType(from.type) == 'instant') {
            def shown = TimeFn.local(translate(from).expr, zone)
            if (type == 'timestamp') return new Typed(shown, type)
            if (c.type.sqlTypeName == SqlTypeName.DATE) return new Typed(TimeFn.date(shown), 'int')
            throw new Refused("CAST of a TIMESTAMP WITH TIME ZONE to ${c.type}: $c")
        }
        String text = c.type.sqlTypeName in [SqlTypeName.DATE, SqlTypeName.TIMESTAMP] ? stringLiteral(from) : null
        if (text != null) {
            def at = micros(text, c)
            if (type == 'timestamp') return new Typed(at, type)
            if (Math.floorMod(at.value.longValue(), TimeFn.DAY) != 0L) throw new Refused("$c: a time of day in a DATE")
            return new Typed(new Lit((int) Math.floorDiv(at.value.longValue(), TimeFn.DAY), 'int'), 'int')
        }
        if (type == 'timestamp' && from.type.sqlTypeName == SqlTypeName.DATE) return new Typed(TimeFn.ofDate(translate(from).expr), type)
        if (c.type.sqlTypeName == SqlTypeName.DATE && from.type.sqlTypeName == SqlTypeName.TIMESTAMP) return new Typed(TimeFn.date(translate(from).expr), 'int')
        if (type == 'timestamp' && from.type.sqlTypeName == SqlTypeName.TIMESTAMP && c.type.precision < Math.min(6, from.type.precision)) {
            throw new Refused("CAST to ${c.type}, which drops digits: XOLVE_DATE_TRUNC('second', t) says so: $c")
        }
        if (StringFunctions.cuts(c)) throw new Refused("CAST to ${c.type}, which cuts a string or pads it, here: $c")
        def operand = translate(from)
        if (c.type.sqlTypeName in SqlTypeName.INT_TYPES && from.type.sqlTypeName in SqlTypeName.NUMERIC_TYPES) {
            // an INTEGER widened to BIGINT stays an int column here (Calcite adds that to join an INT key to a BIGINT one)
            if (c.type.sqlTypeName in [SqlTypeName.INTEGER, SqlTypeName.BIGINT] && operand.type in ['int', type]) return operand
            return Decimals.whole(operand, from.type, c.type.sqlTypeName, c)
        }
        if (operand.type == type) return operand
        // an INTEGER widened to BIGINT is the same value (Calcite adds it to join an INT key to a BIGINT one);
        // it stays an int column here, and only a join key or the output reads it
        if (type == 'bigint' && operand.type == 'int') return new Typed(operand.expr, 'int')
        if (type == 'int' && operand.type != 'int') throw new Refused("CAST to an integer from ${operand.type}: $c")
        if (!(type in ['float', 'double', 'int'])) throw new Refused("CAST to ${c.type}: $c")
        new Typed(as(operand, type, c), type)
    }

    private Typed caseWhen(RexCall c, String type) {
        List<Expr> conditions = [], values = []
        int n = c.operands.size()
        // a kernel's computed INTEGERs are floats, exact to 2^24: one that can be larger is computed in 64 bits
        if (type == 'bigint' || (type == 'int' && (0..<n).any { int i -> (i % 2 == 1 || i == n - 1) && !smallInteger(c.operands[i]) })) {
            List<Expr> conds = (0..<(n - 1)).findAll { int i -> i % 2 == 0 }.collect { int i -> predicate(c.operands[i]) }
            List<Expr> vals = (0..<n).findAll { int i -> i % 2 == 1 }.collect { int i -> whole(translate(c.operands[i]), c) }
            return new Typed(new Case(conds, vals, n % 2 == 1 ? whole(translate(c.operands[n - 1]), c) : null), type)
        }
        for (int i = 0; i + 1 < n; i += 2) {
            conditions << predicate(c.operands[i])
            values << value(translate(c.operands[i + 1]), type, c)
        }
        Expr otherwise = n % 2 == 1 ? value(translate(c.operands[n - 1]), type, c) : null
        new Typed(new Case(conditions, values, otherwise), type)
    }

    private static boolean smallInteger(RexNode e) {
        e instanceof RexLiteral && (((RexLiteral) e).isNull() || Math.abs(((RexLiteral) e).getValueAs(BigDecimal).doubleValue()) <= (1 << 24))
    }

    private Expr value(Typed t, String type, RexCall c) {
        type == 'bool' ? t.expr : as(t, type, c)
    }

    private static void approximate(String type, RexCall c) {
        if (type in ['int', 'bigint']) throw new Refused("a ${c.type} function Xolve has no whole-number form of: $c")
        if (type == 'decimal') throw new Refused("a DECIMAL function Xolve has no exact form of: $c")
        if (!numeric(type)) throw new Refused("$type arithmetic: $c")
    }

    private static boolean numeric(String type) { type in ['int', 'float', 'double'] }

    /** t computed in (or converted to) type */
    private static Expr as(Typed t, String type, RexCall where) {
        if (t.type == 'string' || t.type == 'bool') throw new Refused("${t.type} operand in $where")
        if (type in ['timestamp', 'instant'] || t.type in ['timestamp', 'instant']) {
            if (t.expr instanceof Lit && ((Lit) t.expr).value == null) return new Lit(null, type in ['timestamp', 'instant'] ? 'long' : type)
            if (t.type != type) throw new Refused("a ${t.type} as a $type in $where")
            return t.expr
        }
        if (t.expr instanceof Lit) {
            def l = (Lit) t.expr
            return new Lit(l.value, type)
        }
        if (t.type == type) return t.expr
        if (t.type == 'decimal') {
            if (!(type in ['float', 'double'])) throw new Refused("a DECIMAL as a $type in $where")
            def d = Decimals.toDouble(t)
            return type == 'double' ? d : new Cast(d, type)
        }
        new Cast(t.expr, type)
    }
}
