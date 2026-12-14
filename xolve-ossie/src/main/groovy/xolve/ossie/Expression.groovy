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
package xolve.ossie

import groovy.transform.CompileStatic
import org.antlr.v4.runtime.BaseErrorListener
import org.antlr.v4.runtime.CharStreams
import org.antlr.v4.runtime.CommonTokenStream
import org.antlr.v4.runtime.ParserRuleContext
import org.antlr.v4.runtime.RecognitionException
import org.antlr.v4.runtime.Recognizer
import org.antlr.v4.runtime.misc.Interval
import org.antlr.v4.runtime.tree.ParseTree
import xolve.ossie.OssieExpressionParser.*

import java.util.function.Function

/**
 * An expression in Ossie's language (OSSIE_SQL_2026), parsed by Ossie's own grammar, and its
 * translation to Xolve SQL. Only what is known to mean the same in both is translated; the rest is
 * declined, with the reason. Names are kept normalized: a regular identifier in upper case, a quoted
 * one as written.
 */
@CompileStatic
class Expression {
    static final Set<String> AGGREGATES = ['SUM', 'COUNT', 'AVG', 'MIN', 'MAX', 'STDDEV', 'STDDEV_POP', 'STDDEV_SAMP', 'VARIANCE', 'VAR_POP',
            'VAR_SAMP', 'MEDIAN', 'PERCENTILE_CONT', 'PERCENTILE_DISC', 'APPROX_COUNT_DISTINCT', 'APPROX_PERCENTILE', 'AGG'] as Set

    final String text
    final ExprContext tree

    /** @throws IllegalArgumentException if the text isn't an expression of the language */
    Expression(String text) {
        this.text = text
        def errors = new BaseErrorListener() {
            void syntaxError(Recognizer<?, ?> r, Object symbol, int line, int at, String message, RecognitionException e) {
                throw new IllegalArgumentException("not an OSSIE_SQL_2026 expression: $text ($message)".toString())
            }
        }
        def lexer = new OssieExpressionLexer(CharStreams.fromString(text))
        lexer.removeErrorListeners()
        lexer.addErrorListener(errors)
        def parser = new OssieExpressionParser(new CommonTokenStream(lexer))
        parser.removeErrorListeners()
        parser.addErrorListener(errors)
        tree = parser.expression().expr()
    }

    /** a reference such as {@code orders."Region"}: its parts, normalized, or null if the text isn't one */
    static List<String> reference(String text) {
        try {
            def names = findAll(new Expression(text).tree, QualifiedNameContext)
            names.size() == 1 && names[0].text == text.trim() ? parts(names[0]) : null
        } catch (IllegalArgumentException ignored) {
            null
        }
    }

    static String normalize(String identifier) {
        identifier.startsWith('"') ? identifier[1..<-1].replace('""', '"') : identifier.toUpperCase(Locale.ROOT)
    }

    static List<String> parts(QualifiedNameContext name) { name.identifier().collect { normalize(it.text) } }

    static String quote(String name) { '"' + name.replace('"', '""') + '"' }

    /** the outermost nodes of a kind, in order */
    static <T extends ParseTree> List<T> findAll(ParseTree from, Class<T> kind, Function<ParseTree, Boolean> into = { true }) {
        List<T> out = []
        if (kind.isInstance(from)) {
            out << (T) from
        } else if (into.apply(from)) {
            for (int i = 0; i < from.childCount; i++) out.addAll(findAll(from.getChild(i), kind, into))
        }
        out
    }

    static String name(FunctionCallContext call) { normalize(call.name.text) }

    static boolean isWindow(ParseTree t) { t instanceof FunctionCallContext && ((FunctionCallContext) t).overClause() != null }

    static boolean isAggregate(ParseTree t) { t instanceof FunctionCallContext && !isWindow(t) && name((FunctionCallContext) t) in AGGREGATES }

    private static List<FunctionCallContext> calls(ParseTree from, Function<ParseTree, Boolean> which) {
        List<FunctionCallContext> out = []
        if (which.apply(from)) out << (FunctionCallContext) from
        for (int i = 0; i < from.childCount; i++) out.addAll(calls(from.getChild(i), which))
        out
    }

    List<FunctionCallContext> getAggregates() { calls(tree, { ParseTree t -> isAggregate(t) } as Function<ParseTree, Boolean>) }

    List<FunctionCallContext> getWindows() { calls(tree, { ParseTree t -> isWindow(t) } as Function<ParseTree, Boolean>) }

    static List<List<String>> references(ParseTree from) { names(from) { true } }

    /** the references under a node; DATEADD's and DATEDIFF's unit, written as a name, isn't one */
    private static List<List<String>> names(ParseTree from, Function<ParseTree, Boolean> into) {
        if (from instanceof QualifiedNameContext) return [parts((QualifiedNameContext) from)]
        if (!into.apply(from)) return []
        def unit = from instanceof FunctionCallContext && takesUnit((FunctionCallContext) from) ? ((FunctionCallContext) from).expr(0) : null
        List<List<String>> out = []
        for (int i = 0; i < from.childCount; i++) if (!from.getChild(i).is(unit)) out.addAll(names(from.getChild(i), into))
        out
    }

    private static boolean takesUnit(FunctionCallContext c) { name(c) in ['DATEADD', 'DATEDIFF'] }

    /** a median or another percentile: worked out from how often each value is there, not by SQL */
    static boolean isPercentile(FunctionCallContext c) { name(c) in ['MEDIAN', 'PERCENTILE_CONT', 'PERCENTILE_DISC'] }

    List<List<String>> getReferences() { references(tree) }

    /** the references outside every aggregate */
    List<List<String>> getLoose() {
        names(tree, { ParseTree t -> !isAggregate(t) } as Function<ParseTree, Boolean>)
    }

    /** whether the expression can be a condition, by its form */
    boolean canBeBoolean() { canBeBoolean(tree) }

    private static boolean canBeBoolean(ParseTree t) {
        switch (t) {
            case ValueOnlyExprContext: case PrimaryValueContext: return canBeBoolean(t.getChild(0))
            case ParenthesizedContext: return canBeBoolean(((ParenthesizedContext) t).expr())
            case UnaryValueContext: case MultiplicativeValueContext: case AdditiveValueContext: return false
            case LiteralPrimaryContext:
                def literal = ((LiteralPrimaryContext) t).literal()
                return literal instanceof BooleanLiteralContext || literal instanceof NullLiteralContext
            default: return true
        }
    }

    static String source(ParserRuleContext c) { c.start.inputStream.getText(Interval.of(c.start.startIndex, c.stop.stopIndex)) }

    /** this expression in Xolve SQL; {@code names} gives the SQL of a reference (of AGG's argument too) */
    String toSql(Function<List<String>, String> names) { toSql(tree, names, null) }

    /** a part of an expression in Xolve SQL; {@code aggregates}, if given, gives the SQL of each aggregate but AGG */
    static String toSql(ParseTree part, Function<List<String>, String> names, Function<FunctionCallContext, String> aggregates) {
        new Translator(names, aggregates).sql(part)
    }

    @CompileStatic
    private static class Translator {
        final Function<List<String>, String> names

        final Function<FunctionCallContext, String> aggregates

        Translator(Function<List<String>, String> names, Function<FunctionCallContext, String> aggregates) {
            this.names = names
            this.aggregates = aggregates
        }

        private static OssieException unknown(ParserRuleContext c) { OssieException.declined("Xolve doesn't translate ${source(c)}".toString()) }

        String sql(ParseTree t) {
            switch (t) {
                case ComparisonExprContext:
                    def c = (ComparisonExprContext) t
                    return "(${sql(c.valueExpr(0))} ${c.op.text == '!=' ? '<>' : c.op.text} ${sql(c.valueExpr(1))})"
                case BetweenExprContext:
                    def b = (BetweenExprContext) t
                    return "(${sql(b.valueExpr(0))} ${b.NOT() ? 'NOT ' : ''}BETWEEN ${sql(b.valueExpr(1))} AND ${sql(b.valueExpr(2))})"
                case InListExprContext:
                    def i = (InListExprContext) t
                    return "(${sql(i.valueExpr(0))} ${i.NOT() ? 'NOT ' : ''}IN (${i.valueExpr().drop(1).collect { sql(it) }.join(', ')}))"
                case IsNullExprContext:
                    def n = (IsNullExprContext) t
                    return "(${sql(n.valueExpr())} IS ${n.NOT() ? 'NOT ' : ''}NULL)"
                case IsDistinctFromExprContext:
                    def d = (IsDistinctFromExprContext) t
                    // spelled out, never NULL: Calcite's own rewriting uses IS NOT TRUE, which has no kernel
                    String x = sql(d.valueExpr(0)), y = sql(d.valueExpr(1))
                    return d.NOT() ? "(($x IS NULL AND $y IS NULL) OR ($x IS NOT NULL AND $y IS NOT NULL AND $x = $y))"
                            : "(($x IS NULL AND $y IS NOT NULL) OR ($x IS NOT NULL AND $y IS NULL) OR ($x IS NOT NULL AND $y IS NOT NULL AND $x <> $y))"
                case LikeExprContext:
                    def l = (LikeExprContext) t
                    return "(${sql(l.valueExpr(0))} ${l.NOT() ? 'NOT ' : ''}${l.ILIKE() ? 'ILIKE' : 'LIKE'} ${sql(l.valueExpr(1))})"
                case ValueOnlyExprContext: return sql(((ValueOnlyExprContext) t).valueExpr())
                case NotExprContext: return "(NOT ${sql(((NotExprContext) t).expr())})"
                case AndExprContext: return "(${sql(((AndExprContext) t).expr(0))} AND ${sql(((AndExprContext) t).expr(1))})"
                case OrExprContext: return "(${sql(((OrExprContext) t).expr(0))} OR ${sql(((OrExprContext) t).expr(1))})"
                case PrimaryValueContext: return sql(((PrimaryValueContext) t).primary())
                case UnaryValueContext: return "(${((UnaryValueContext) t).op.text}${sql(((UnaryValueContext) t).valueExpr())})"
                case MultiplicativeValueContext:
                    def m = (MultiplicativeValueContext) t
                    // Ossie's / keeps the fraction whatever the types; SQL's divides integers to an integer
                    if (m.op.text == '/') return "(CAST(${sql(m.valueExpr(0))} AS DOUBLE) / ${sql(m.valueExpr(1))})"
                    if (m.op.text == '%') return "MOD(${sql(m.valueExpr(0))}, ${sql(m.valueExpr(1))})"
                    return "(${sql(m.valueExpr(0))} * ${sql(m.valueExpr(1))})"
                case AdditiveValueContext:
                    def a = (AdditiveValueContext) t
                    return "(${sql(a.valueExpr(0))} ${a.op.text} ${sql(a.valueExpr(1))})"
                case ParenthesizedContext: return sql(((ParenthesizedContext) t).expr())
                case LiteralPrimaryContext:
                    def literal = ((LiteralPrimaryContext) t).literal()
                    if (literal instanceof TypedLiteralContext && !((TypedLiteralContext) literal).DATE()) {
                        if (((TypedLiteralContext) literal).TIME()) throw unknown(literal)
                        return time(text(((TypedLiteralContext) literal).STRING()), literal)
                    }
                    return source(literal)
                case ReferencePrimaryContext: return names.apply(parts(((ReferencePrimaryContext) t).qualifiedName()))
                case CurrentDatetimePrimaryContext:
                    // as in the SQL standard, which Ossie builds on: now in the session's time zone, once per statement
                    def now = ((CurrentDatetimePrimaryContext) t).currentDatetime()
                    if (now.CURRENT_TIME()) throw unknown(now)
                    return now.CURRENT_DATE() ? 'CURRENT_DATE' : 'CURRENT_TIMESTAMP'
                case CasePrimaryContext: return sqlCase(((CasePrimaryContext) t).caseExpr())
                case ExtractPrimaryContext:
                    def extract = ((ExtractPrimaryContext) t).extractExpr()
                    return datePart(extract.field.text, sql(extract.expr()), extract)
                case CastPrimaryContext:
                    def cast = ((CastPrimaryContext) t).castExpr()
                    if (cast.TRY_CAST()) throw unknown(cast)
                    String from = text(cast.expr())
                    switch (cast.dataType().text.toUpperCase(Locale.ROOT)) {
                        case 'DOUBLE': case 'FLOAT': return "CAST(${sql(cast.expr())} AS DOUBLE)"
                        case 'DATE': return from != null ? date(from, cast) : "CAST(${sql(cast.expr())} AS DATE)"
                        case 'TIMESTAMP': case 'TIMESTAMP_NTZ': return from != null ? time(from, cast) : "CAST(${sql(cast.expr())} AS TIMESTAMP)"
                    }
                    // to the nearest whole number: the standard leaves rounding or cutting to the engine
                    if (cast.dataType().text.toUpperCase(Locale.ROOT) in ['INTEGER', 'INT', 'BIGINT']) return "CAST(${sql(cast.expr())} AS ${cast.dataType().text})"
                    def string = cast.dataType().text.toUpperCase(Locale.ROOT) =~ /(?:VARCHAR|STRING)(\(\d{1,5}\))?/
                    if (string.matches()) return "CAST(${sql(cast.expr())} AS VARCHAR${string.group(1) ?: ''})"
                    def decimal = cast.dataType().text.toUpperCase(Locale.ROOT) =~ /(?:DECIMAL|NUMERIC)\((\d{1,2}),(\d{1,2})\)/
                    if (decimal.matches()) return "CAST(${sql(cast.expr())} AS DECIMAL(${decimal.group(1)}, ${decimal.group(2)}))"
                    throw unknown(cast)
                case PositionPrimaryContext:
                    def where = ((PositionPrimaryContext) t).positionExpr()
                    return position(where.expr(0), where.expr(1), where)
                case FunctionPrimaryContext: return call(((FunctionPrimaryContext) t).functionCall())
                case FunctionCallContext: return call((FunctionCallContext) t)
                default: throw unknown((ParserRuleContext) t)
            }
        }

        private String sqlCase(CaseExprContext c) {
            "CASE ${c.operand ? sql(c.operand) + ' ' : ''}${c.whenClause().collect { "WHEN ${sql(it.condition)} THEN ${sql(it.result)}" }.join(' ')}${c.elseResult ? " ELSE ${sql(c.elseResult)}" : ''} END"
        }

        // Ossie's parts of a date or time, as Xolve SQL's EXTRACT has them; its weeks start on Monday, day 1. Not WEEK, whose
        // numbering it doesn't say, nor MILLISECOND: with the second's, or within it?
        private static final Map<String, String> PARTS = [YEAR: 'YEAR', QUARTER: 'QUARTER', MONTH: 'MONTH', DAY: 'DAY', DAYOFYEAR: 'DOY', DAYOFWEEK: 'ISODOW',
                                                          HOUR: 'HOUR', MINUTE: 'MINUTE', SECOND: 'SECOND']

        private static String datePart(String part, String of, ParserRuleContext where) {
            String to = PARTS[part.toUpperCase(Locale.ROOT)]
            if (to == null) throw unknown(where)
            "EXTRACT($to FROM $of)"
        }

        /** a string literal's value, or null */
        private static String text(ParseTree e) {
            String s = e.text
            s ==~ /'([^']|'')*'/ ? s[1..<-1].replace("''", "'") : null
        }

        private static String date(String iso, ParserRuleContext where) {
            try {
                return "DATE '${java.time.LocalDate.parse(iso)}'"
            } catch (java.time.format.DateTimeParseException ignored) {
                throw unknown(where)
            }
        }

        private static final java.time.format.DateTimeFormatter STANDARD = java.time.format.DateTimeFormatter.ofPattern('uuuu-MM-dd HH:mm:ss.SSSSSSSSS')

        /**
         * A date and time from its ISO string, or midnight from a date's. TIMESTAMP is TIMESTAMP_NTZ, as in the SQL
         * standard: neither has a time zone, so a string with one is declined rather than moved or cut.
         */
        private static String time(String iso, ParserRuleContext where) {
            try {
                def t = iso ==~ /\d{4}-\d{2}-\d{2}/ ? java.time.LocalDate.parse(iso).atStartOfDay() : java.time.LocalDateTime.parse(iso.replaceFirst(' ', 'T'))
                return "TIMESTAMP '${STANDARD.format(t).replaceFirst(/\.?0*$/, '')}'"
            } catch (java.time.format.DateTimeParseException ignored) {
                throw unknown(where)
            }
        }

        /** where a constant string is in another */
        private String position(ParseTree of, ParseTree within, ParserRuleContext where) {
            if (text(of) == null) throw unknown(where)
            "POSITION(${sql(of)} IN ${sql(within)})"
        }

        private String dates(FunctionCallContext c, String fn, List<ExprContext> given) {
            // the unit is a string to DATE_TRUNC and DATE_PART, a bare word to the others
            String unit = Expression.takesUnit(c) ? given[0].text : text(given[0])
            if (unit == null || !(unit ==~ /\w+/)) throw unknown(c)
            switch (fn) {
                case 'DATE_PART': return datePart(unit, sql(given[1]), c)
                case 'DATE_TRUNC': return "XOLVE_DATE_TRUNC('$unit', ${sql(given[1])})"
                case 'DATEDIFF': return "XOLVE_DATEDIFF('$unit', ${sql(given[1])}, ${sql(given[2])})"
                default:
                    String n = given[1].text.replaceAll(/[()]/, '')
                    if (!(n ==~ /[+-]?\d{1,9}/)) throw unknown(c)
                    return "XOLVE_DATEADD('$unit', ${n - '+'}, ${sql(given[2])})"
            }
        }

        /** FILTER as the specification says it can be evaluated: the rows it leaves out are NULL to the aggregate */
        private String filtered(FunctionCallContext c, String fn, List<ExprContext> given) {
            String keep = sql(c.filterClause().expr())
            if (fn == 'COUNT' && c.STAR()) return "COUNT(CASE WHEN $keep THEN 1 END)"
            if (c.STAR() || given.size() != 1) throw unknown(c)
            String x = sql(given[0])
            switch (fn) {
                case 'COUNT': return "COUNT(CASE WHEN ($keep AND $x IS NOT NULL) THEN 1 END)"       // x can be a string
                case 'SUM': case 'MIN': case 'MAX': return "$fn(CASE WHEN $keep THEN $x END)"
                case 'AVG': case 'STDDEV': case 'STDDEV_SAMP': case 'STDDEV_POP': case 'VARIANCE': case 'VAR_SAMP': case 'VAR_POP':
                    return "$fn(CASE WHEN $keep THEN CAST($x AS DOUBLE) END)"
                default: throw unknown(c)
            }
        }

        private String call(FunctionCallContext c) {
            String fn = name(c)
            if (aggregates != null && fn != 'AGG' && isAggregate(c)) return aggregates.apply(c)
            if (c.DISTINCT() || c.withinGroup() || c.overClause()) throw unknown(c)
            List<ExprContext> given = c.expr()
            if (c.filterClause()) return filtered(c, fn, given)
            if (fn == 'COUNT' && c.STAR()) return 'COUNT(*)'
            if (c.STAR()) throw unknown(c)
            if (fn == 'AGG') return names.apply(references(given[0])[0])
            if ("$fn/${given.size()}".toString() in ['DATE_PART/2', 'DATE_TRUNC/2', 'DATEDIFF/3', 'DATEADD/3']) return dates(c, fn, given)
            if (fn == 'TO_DATE' && given.size() == 1 && text(given[0]) != null) return date(text(given[0]), c)
            if (fn == 'TO_TIMESTAMP' && given.size() == 1 && text(given[0]) != null) return time(text(given[0]), c)
            if (given.size() == 1 && PARTS.containsKey(fn) && fn != 'DAYOFWEEK') return datePart(fn, sql(given[0]), c)
            List<String> a = given.collect { sql(it) }
            switch ("$fn/${a.size()}".toString()) {
                case 'SUM/1': case 'COUNT/1': case 'MIN/1': case 'MAX/1':
                case 'STDDEV/1': case 'STDDEV_SAMP/1': case 'STDDEV_POP/1': case 'VARIANCE/1': case 'VAR_SAMP/1': case 'VAR_POP/1':
                case 'LOWER/1': case 'UPPER/1': case 'ABS/1': case 'FLOOR/1': case 'CEIL/1': case 'SQRT/1': case 'NULLIF/2':
                    return "$fn(${a.join(', ')})"
                case 'AVG/1': return "AVG(CAST(${a[0]} AS DOUBLE))"           // SQL's average of integers is an integer
                case 'LENGTH/1': return "CHAR_LENGTH(${a[0]})"
                case 'TRIM/1': return "TRIM(${a[0]})"
                case 'LTRIM/1': return "TRIM(LEADING ' ' FROM ${a[0]})"
                case 'RTRIM/1': return "TRIM(TRAILING ' ' FROM ${a[0]})"
                // from a constant position, counted from 1: before that, engines disagree on what it means
                case 'SUBSTRING/2': case 'SUBSTRING/3':
                    if (!(a[1] ==~ /[1-9]\d{0,8}/) || (a.size() == 3 && !(a[2] ==~ /\d{1,9}/))) throw unknown(c)
                    return "SUBSTRING(${a.join(', ')})"
                case 'LEFT/2': case 'RIGHT/2':
                    if (!(a[1] ==~ /\d{1,9}/)) throw unknown(c)
                    return fn == 'RIGHT' ? "RIGHT(${a[0]}, ${a[1]})" : "SUBSTRING(${a[0]}, 1, ${a[1]})"
                case 'REPLACE/3':
                    if (text(given[1]) == null || text(given[2]) == null) throw unknown(c)
                    return "REPLACE(${a.join(', ')})"
                // parts counted from 1: engines that have part 0, or count back from the end, don't all agree on them
                case 'SPLIT_PART/3':
                    if (!text(given[1]) || !(a[2] ==~ /[1-9]\d{0,8}/)) throw unknown(c)
                    return "SPLIT_PART(${a.join(', ')})"
                case 'CHARINDEX/2': return position(given[0], given[1], c)
                case 'STARTSWITH/2': case 'ENDSWITH/2':
                    if (text(given[1]) == null) throw unknown(c)
                    return "$fn(${a.join(', ')})"
                // as the SQL standard's LIKE_REGEX: XQuery's regular expressions, of any part of the string
                case 'REGEXP_LIKE/2':
                    if (text(given[1]) == null) throw unknown(c)
                    return "REGEXP_LIKE(${a.join(', ')})"
                case 'CONTAINS/2':
                    if (text(given[1]) == null) throw unknown(c)
                    return "(${a[0]} LIKE '%${text(given[1]).replaceAll(/[!%_]/) { String ch -> '!' + ch }.replace("'", "''")}%' ESCAPE '!')"
                case 'SIGN/1': case 'EXP/1': case 'LN/1': case 'LOG10/1': case 'POWER/2': case 'MOD/2':
                case 'SIN/1': case 'COS/1': case 'TAN/1': case 'ASIN/1': case 'ACOS/1': case 'ATAN/1': case 'ATAN2/2': case 'RADIANS/1': case 'DEGREES/1':
                    return "$fn(${a.join(', ')})"
                case 'PI/0': return 'PI'
                case 'LOG/2': return "XOLVE_LOG(${a.join(', ')})"
                case 'ROUND/1': case 'TRUNC/1': case 'TRUNCATE/1': return "${fn.take(5)}(${a[0]})"
                case 'ROUND/2': case 'TRUNC/2': case 'TRUNCATE/2':
                    String places = given[1].text
                    if (!(places ==~ /[+-]?\d{1,3}/)) throw unknown(c)
                    return "${fn.take(5)}(${a[0]}, ${places - '+'})"
                case 'CEILING/1': return "CEIL(${a[0]})"
                case 'IFNULL/2': case 'NVL/2': return "COALESCE(${a.join(', ')})"
                case 'IF/3': case 'IFF/3': return "CASE WHEN ${a[0]} THEN ${a[1]} ELSE ${a[2]} END"
                case 'NVL2/3': return "CASE WHEN ${a[0]} IS NOT NULL THEN ${a[1]} ELSE ${a[2]} END"
                case 'ZEROIFNULL/1': return "COALESCE(${a[0]}, 0)"
                case 'NULLIFZERO/1': return "NULLIF(${a[0]}, 0)"
                default:
                    // as ||: Ossie doesn't say what a NULL does to CONCAT, and engines differ; the standard, which has only ||, does
                    if (fn == 'CONCAT' && a) return "(${a.join(' || ')})"
                    // NULL if an argument is, as SQL:2023 has them; Ossie doesn't say, and some engines leave NULLs out
                    if (fn in ['GREATEST', 'LEAST'] && a) return a.size() == 1 ? a[0] : "$fn(${a.join(', ')})"
                    if (fn == 'COALESCE' && a) return "COALESCE(${a.join(', ')})"
                    throw unknown(c)
            }
        }
    }
}
