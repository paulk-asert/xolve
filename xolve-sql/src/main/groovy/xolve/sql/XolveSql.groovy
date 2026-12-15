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
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.util.Text
import org.apache.calcite.config.Lex
import org.apache.calcite.plan.RelOptRule
import org.apache.calcite.plan.RelOptUtil
import org.apache.calcite.plan.RelRule
import org.apache.calcite.plan.hep.HepPlanner
import org.apache.calcite.plan.hep.HepProgramBuilder
import org.apache.calcite.rel.RelFieldCollation
import org.apache.calcite.rel.RelNode
import org.apache.calcite.rel.core.Aggregate
import org.apache.calcite.rel.core.AggregateCall
import org.apache.calcite.rel.core.Filter
import org.apache.calcite.rel.core.Join
import org.apache.calcite.rel.core.JoinRelType
import org.apache.calcite.rel.core.Project
import org.apache.calcite.rel.core.Sort
import org.apache.calcite.rel.core.TableScan
import org.apache.calcite.rel.core.Values
import org.apache.calcite.rel.rules.CoreRules
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.rel.type.RelDataTypeSystemImpl
import org.apache.calcite.rex.RexCall
import org.apache.calcite.rex.RexLiteral
import org.apache.calcite.rex.RexUtil
import org.apache.calcite.schema.SchemaPlus
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.parser.SqlParser
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.calcite.sql2rel.SqlToRelConverter
import org.apache.calcite.tools.Frameworks
import org.apache.calcite.tools.RelBuilder
import org.apache.calcite.tools.RelBuilderFactory
import xolve.Query
import xolve.Result
import xolve.exec.Backend
import xolve.expr.Cast
import xolve.expr.Col
import xolve.expr.Expr
import xolve.expr.Lit
import xolve.expr.RowEvaluator
import xolve.expr.TimeFn
import xolve.memory.DeviceBatch
import xolve.ops.HashAggregate
import xolve.ops.Operator

import java.nio.file.Path
import java.util.function.Consumer
import java.util.function.UnaryOperator

/**
 * SQL for Xolve. Apache Calcite parses, validates and plans the query against Parquet tables; the
 * logical plan is then translated:
 * <ul>
 *   <li>scan, filters, projections and one GROUP BY become one Xolve {@link Query}, which fuses them
 *   into generated kernels (on the GPU or the CPU, as Xolve's planner decides)</li>
 *   <li>what follows the GROUP BY (HAVING, expressions over aggregates, ORDER BY, LIMIT) runs on the
 *   host over the few result rows, through {@link RowEvaluator}</li>
 *   <li>an equi-join on one INT key (IN and EXISTS too) becomes a {@code Query.join}: the larger side
 *   probes (the preserved side of an outer join), the other is planned as a query of its own and
 *   built into a table kernels probe; filters and column trimming are pushed into both sides first</li>
 * </ul>
 * A model's judgment comes in through {@code AI_FILTER} and {@code AI_CLASSIFY} ({@link AiFunctions}):
 * Xolve's semantic steps, after the cheap filters, with the models registered by {@link #model}.
 * Anything else (other joins, many functions of strings...) is refused
 * with the reason; there is no other engine underneath to fall back to.
 * <pre>
 *   def sql = new XolveSql().table('sales', Path.of('build/sales'))
 *   sql.execute('SELECT region, SUM(price * qty) AS revenue FROM sales WHERE price > 20 GROUP BY region')
 * </pre>
 */
@CompileStatic
class XolveSql {
    // not cached: a catalog's tables are as they are when a statement names them (CatalogSchema)
    private final SchemaPlus schema = org.apache.calcite.jdbc.CalciteSchema.createRootSchema(true, false).plus()
    final Map<String, FileTable> tables = [:]

    /** every query's memory budget (see {@code Query.memory}); null: Xolve's default */
    private Long memoryBudget

    /** the most memory each query may use: bytes, or a string such as '512m' or '2g' */
    XolveSql memory(Object budget) { memoryBudget = xolve.memory.MemoryBudget.parse(budget); this }

    /** what CURRENT_DATE and CURRENT_TIMESTAMP read: the time, and the session's time zone (the JVM's unless set) */
    private java.time.Clock clock = java.time.Clock.systemDefaultZone()
    private final ThreadLocal<java.time.Instant> statementTime = new ThreadLocal<>()

    /** the session's time zone, which says what day CURRENT_DATE is: a {@link java.time.ZoneId}, or its name */
    XolveSql timeZone(Object zone) {
        clock = clock.withZone(zone instanceof java.time.ZoneId ? (java.time.ZoneId) zone : java.time.ZoneId.of(zone.toString()))
        this
    }

    java.time.ZoneId getTimeZone() { clock.zone }

    /** the time and time zone CURRENT_DATE reads, for a test or a report as of another day */
    XolveSql clock(java.time.Clock clock) { this.clock = clock; this }

    /** CURRENT_DATE: today in the session's time zone, or the enclosing {@link #statement}'s day */
    java.time.LocalDate currentDate() { currentTimestamp().toLocalDate() }

    /** CURRENT_TIMESTAMP and LOCALTIMESTAMP: the date and time now in the session's time zone, or when the enclosing statement began */
    java.time.LocalDateTime currentTimestamp() {
        java.time.LocalDateTime.ofInstant(currentInstant(), clock.zone)
    }

    private java.time.Instant currentInstant() { statementTime.get() ?: clock.instant().truncatedTo(java.time.temporal.ChronoUnit.MICROS) }

    /** runs several queries as one statement: they all have the same CURRENT_TIMESTAMP, and the same CURRENT_DATE even past midnight */
    public <T> T statement(Closure<T> body) {
        if (statementTime.get() != null) return body()
        statementTime.set(currentInstant())
        lookedUp.set([:])
        try {
            body()
        } finally {
            statementTime.remove()
            lookedUp.remove()
        }
    }

    /**
     * CURRENT_DATE, CURRENT_TIMESTAMP and LOCALTIMESTAMP as literals. SQL evaluates them once for a whole
     * statement; as constants they can also prune row groups.
     */
    static RelNode withCurrentTime(RelNode rel, java.time.LocalDateTime now) {
        def rb = rel.cluster.rexBuilder
        def literal = rb.makeDateLiteral(new org.apache.calcite.util.DateString(now.toLocalDate().toString()))
        def time = new org.apache.calcite.util.TimestampString(now.toLocalDate().toString() + ' ' + now.toLocalTime().format(java.time.format.DateTimeFormatter.ofPattern('HH:mm:ss')))
                .withNanos(now.nano)
        def rex = new org.apache.calcite.rex.RexShuttle() {
            org.apache.calcite.rex.RexNode visitCall(RexCall c) {
                if (c.operator == org.apache.calcite.sql.fun.SqlStdOperatorTable.CURRENT_DATE) return literal
                if (c.operator in [org.apache.calcite.sql.fun.SqlStdOperatorTable.CURRENT_TIMESTAMP, org.apache.calcite.sql.fun.SqlStdOperatorTable.LOCALTIMESTAMP]) {
                    return rb.makeTimestampLiteral(time, c.type.precision)
                }
                super.visitCall(c)
            }
        }
        rel.accept(new org.apache.calcite.rel.RelHomogeneousShuttle() {
            RelNode visit(RelNode node) { super.visit(node).accept(rex) }
        })
    }

    /**
     * Every constant TIMESTAMP WITH TIME ZONE as a string at UTC, cast: which moment it is, settled before any
     * of Calcite's rules see it. Calcite folds one that names a region to a literal of its time at UTC, and
     * can put that into one range with a TIMESTAMP, which is the session's: it then doesn't say which is which.
     */
    static RelNode withMoments(RelNode rel, String zone) {
        def rb = rel.cluster.rexBuilder
        def rex = new org.apache.calcite.rex.RexShuttle() {
            private org.apache.calcite.rex.RexNode utc(RelDataType type, Expr moment, Object where) {
                def micros = xolve.expr.Simplifier.simplify(moment)
                if (!(micros instanceof Lit)) throw new RexToXolve.Refused("$where")
                def at = TimeFn.dateTime(((Lit) micros).value.longValue())
                rb.makeAbstractCast(type, rb.makeLiteral("${at.toLocalDate()} ${at.toLocalTime().format(java.time.format.DateTimeFormatter.ofPattern('HH:mm:ss.SSSSSS'))}Z".toString()), false)
            }

            org.apache.calcite.rex.RexNode visitLiteral(RexLiteral l) {
                l.null || RexToXolve.kernelType(l.type) != 'instant' || l.type.sqlTypeName == SqlTypeName.SARG ? l
                        : utc(l.type, TimeFn.literal(java.time.LocalDateTime.parse(l.getValueAs(org.apache.calcite.util.TimestampString).toString().replace(' ', 'T'))), l)
            }

            org.apache.calcite.rex.RexNode visitCall(RexCall c) {
                if (c.kind == SqlKind.CAST && RexToXolve.kernelType(c.type) == 'instant' && c.operands[0] instanceof RexLiteral && !((RexLiteral) c.operands[0]).null && RexToXolve.kernelType(c.operands[0].type) == 'string') {
                    return utc(c.type, RexToXolve.moment(((RexLiteral) c.operands[0]).getValueAs(String), zone, c), c)
                }
                super.visitCall(c)
            }
        }
        rel.accept(new org.apache.calcite.rel.RelHomogeneousShuttle() {
            RelNode visit(RelNode node) { super.visit(node).accept(rex) }
        })
    }

    XolveSql table(String name, Path path) { table(name, new ParquetTable(path)) }

    /** the models AI_FILTER, AI_CLASSIFY and EMBED may name, in the order registered: the first of the kind a function needs is its default */
    final Map<String, Object> models = new LinkedHashMap<>()
    private final Map<String, Object> aiOptions = [:]

    /**
     * A model for AI_FILTER (a {@link xolve.ai.SemanticModel}), AI_CLASSIFY (a
     * {@link xolve.ai.SemanticClassifier}), or both, as a chat model's {@code ChatJudge}
     * is; or for EMBED (a {@link xolve.ai.TextEmbedder}).
     */
    XolveSql model(String name, Object model) {
        if (!(model instanceof xolve.ai.SemanticModel || model instanceof xolve.ai.SemanticClassifier
                || model instanceof xolve.ai.TextEmbedder)) {
            throw new IllegalArgumentException("model $name: a SemanticModel, SemanticClassifier or TextEmbedder, not ${model?.getClass()?.name}")
        }
        models[name] = model
        this
    }

    static final Set<String> AI_OPTIONS = ['threshold', 'minProbability', 'batch', 'maxCalls', 'parallel'] as Set

    /**
     * Options for every AI function's step: {@code threshold} (AI_FILTER's probability of yes, default
     * 0.5), {@code minProbability} (AI_CLASSIFY's, default 0), {@code batch}, {@code maxCalls} and
     * {@code parallel}, as for {@code Query.semanticFilter}. The budget is each function's own.
     */
    XolveSql ai(Map<String, Object> options) {
        def unknown = options.keySet() - AI_OPTIONS
        if (unknown) throw new IllegalArgumentException("ai: no option ${unknown}; there are ${AI_OPTIONS}")
        aiOptions.putAll(options)
        this
    }

    /** the model a call names (its operand i, if given), else the default, as the kind it needs */
    private <T> T model(RexCall c, int i, Class<T> kind) {
        String fn = c.operator.name
        String name = c.operands.size() > i ? AiFunctions.literalOperand(c, i, 'model name') : null
        if (name == null) {
            Object first = models.values().find { kind.isInstance(it) }
            if (first == null) throw new RexToXolve.Refused("$fn: no model (a ${kind.simpleName}); register one with XolveSql.model(name, model)")
            return kind.cast(first)
        }
        Object m = models.containsKey(name) ? models[name] : models.find { k, v -> k.equalsIgnoreCase(name) }?.value
        if (m == null) throw new RexToXolve.Refused("$fn: no model '$name'; there are ${models.keySet()}")
        if (!kind.isInstance(m)) throw new RexToXolve.Refused("$fn: model '$name' is not a ${kind.simpleName}")
        kind.cast(m)
    }

    /** EMBED's texts already embedded, by model and text: a query asked again embeds nothing */
    private final Map<String, float[]> embedded = Collections.synchronizedMap(new LinkedHashMap<String, float[]>(64, 0.75f, true) {
        protected boolean removeEldestEntry(Map.Entry<String, float[]> eldest) { size() > 256 }
    })

    /** EMBED('text' [, model]): the text's vector from a registered TextEmbedder */
    private float[] embedConstant(RexCall c) {
        String text = AiFunctions.literalOperand(c, 0, 'text')
        def m = model(c, 1, xolve.ai.TextEmbedder)
        String key = m.name + '\u0000' + text
        float[] v = embedded[key]
        if (v == null) {
            v = m.embed([text])[0]
            if (v == null) throw new RexToXolve.Refused("EMBED: ${m.name} gave no vector for '$text'")
            embedded[key] = v
        }
        v
    }

    /** an expression translator over these fields, with EMBED's models */
    private RexToXolve rex(List<String> names, org.apache.calcite.rex.RexBuilder rb, Plan plan) {
        def r = new RexToXolve(names, rb)
        r.scales = plan.scales
        r.flags = plan.flags
        r.zone = plan.zone
        r.now = statementTime.get()
        r.embedder = { RexCall c -> embedConstant(c) } as java.util.function.Function<RexCall, float[]>
        r
    }

    private static String modelName(Object m) {
        m instanceof xolve.ai.SemanticModel ? ((xolve.ai.SemanticModel) m).name : ((xolve.ai.SemanticClassifier) m).name
    }

    /** an AI_FILTER conjunct as a semantic filter step */
    private void aiFilter(RexCall c, Frame frame, Plan plan) {
        String column = frame.fields[AiFunctions.textField(c)]
        String question = AiFunctions.literalOperand(c, 1, 'question')
        def m = model(c, 2, xolve.ai.SemanticModel)
        Map<String, Object> options = new LinkedHashMap<>(aiOptions)
        options.remove('minProbability')
        options.column = column
        options.model = m
        plan.query.semanticFilter(options, question)
        plan.describe << "AI_FILTER on $column by ${m.name}: '$question'".toString()
    }

    /**
     * Each distinct AI_CLASSIFY call in the nodes as a classify step, its label a new column (its
     * name appended to {@code names}); the nodes with each call replaced by a reference to it.
     */
    private List<org.apache.calcite.rex.RexNode> aiClassify(List<org.apache.calcite.rex.RexNode> nodes, List<String> names, Plan plan,
                                                             org.apache.calcite.rex.RexBuilder rb) {
        Map<String, Integer> seen = [:]
        def shuttle = new org.apache.calcite.rex.RexShuttle() {
            @Override
            org.apache.calcite.rex.RexNode visitCall(RexCall call) {
                if (!AiFunctions.isClassify(call)) return super.visitCall(call)
                String key = call.toString()
                Integer index = seen[key]
                if (index == null) {
                    String column = names[AiFunctions.textField(call)]
                    List<String> labels = AiFunctions.labels(call)
                    String question = call.operands.size() > 2 ? AiFunctions.literalOperand(call, 2, 'question')
                            : 'Which of the labels fits this text best?'
                    def m = model(call, 3, xolve.ai.SemanticClassifier)
                    String output = fresh('ai')
                    Map<String, Object> options = new LinkedHashMap<>(aiOptions)
                    options.remove('threshold')
                    options.putAll([column: column, output: output, labels: labels, model: m])
                    plan.query.semanticClassify(options, question)
                    plan.describe << "AI_CLASSIFY $column into $labels by ${m.name}: '$question' AS $output".toString()
                    names << output
                    index = names.size() - 1
                    seen[key] = index
                }
                rb.makeInputRef(call.type, index)
            }
        }
        nodes.collect { it.accept(shuttle) }
    }

    /** whether a function of strings that is worked out on the host is in it */
    private static boolean hasStringFunction(org.apache.calcite.rex.RexNode n) {
        n instanceof RexCall && (StringFunctions.isOne((RexCall) n) || StringFunctions.isILike((RexCall) n) || ((RexCall) n).operands.any { hasStringFunction(it) })
    }

    /**
     * Each distinct function of a string column in the nodes as a step that adds its column (the name
     * appended to {@code names}); the nodes with each call replaced by a reference to it.
     */
    private List<org.apache.calcite.rex.RexNode> stringFunctions(List<org.apache.calcite.rex.RexNode> nodes, List<String> names, Frame frame, Plan plan,
                                                                  org.apache.calcite.rex.RexBuilder rb) {
        boolean host = frame.host && !plan.buildSide          // over the groups, a row at a time
        Map<String, Integer> seen = [:]
        def shuttle = new org.apache.calcite.rex.RexShuttle() {
            @Override
            org.apache.calcite.rex.RexNode visitCall(RexCall call) {
                if (StringFunctions.isILike(call)) {
                    // LIKE, of the string and the pattern each with its letters in one case
                    def given = call.operands.drop(1).collect { StringFunctions.constant(it) }
                    if (given.contains(null)) throw new RexToXolve.Refused("ILIKE other than a string column against a pattern: $call")
                    if (given.size() > 1 && given[1].codePoints().anyMatch { int ch -> Character.isLetter(ch) }) throw new RexToXolve.Refused("ILIKE's escape character can't be a letter: $call")
                    def folded = step(call.operands[0], call, xolve.ops.StringFn.FOLD, call.operands[0].type)
                    return rb.makeCall(org.apache.calcite.sql.fun.SqlStdOperatorTable.LIKE, [folded] + given.withIndex().collect { String v, int i ->
                        rb.makeLiteral(i == 0 ? xolve.ops.StringFn.fold(v) : v, call.operands[i + 1].type, true) } as List<org.apache.calcite.rex.RexNode>)
                }
                if (!StringFunctions.isOne(call)) return super.visitCall(call)
                def constant = StringFunctions.constant(call)
                if (constant != null) return rb.makeLiteral(constant, call.type, true)
                if (StringFunctions.isText(call)) return text(call)
                if (!StringFunctions.isConcat(call)) return step(StringFunctions.operand(call), call, StringFunctions.function(call), call.type)
                // neighbouring constants as one; nothing but constants is a constant
                List<Object> parts = []
                StringFunctions.parts(call).each { org.apache.calcite.rex.RexNode p ->
                    String v = StringFunctions.constant(p)
                    if (v == null) parts << column(p, call)
                    else if (parts && parts.last() instanceof byte[]) parts[-1] = (new String((byte[]) parts.last(), 'UTF-8') + v).getBytes('UTF-8')
                    else parts << v.getBytes('UTF-8')
                }
                if (parts.every { it instanceof byte[] }) return rb.makeLiteral(new String((byte[]) parts[0], 'UTF-8'), call.type, true)
                added(xolve.ops.ConcatOperator.describe(parts), call.type, { String output -> plan.query.concat(output, parts) }) { Map<String, Object> row ->
                    def values = parts.collect { it instanceof byte[] ? new String((byte[]) it, 'UTF-8') : row[(String) it] }
                    values.contains(null) ? null : values.join('')
                }
            }

            /** a function of a string as a step, and the column it adds */
            private org.apache.calcite.rex.RexNode step(org.apache.calcite.rex.RexNode of, RexCall where, xolve.ops.StringFn function, RelDataType type) {
                String column = column(of, where)
                added(function.of(column), type, { String output -> plan.query.string(output, column, function) }) { Map<String, Object> row ->
                    byte[] v = row[column]?.toString()?.getBytes('UTF-8')
                    v == null ? null : function.whole ? (Object) function.whole(v) : new String(function.apply(v), 'UTF-8')
                }
            }

            /** a number or a DATE as a string: of a column, or of one made for it */
            private org.apache.calcite.rex.RexNode text(RexCall call) {
                def of = call.operands[0].accept(this)
                def t = rex(names, rb, plan).translate(of)
                // a floating-point number cast to a DECIMAL is one held in DOUBLE: its units, exactly
                if (t.type == 'double' && of instanceof RexCall && ((RexCall) of).kind == SqlKind.CAST && of.type.sqlTypeName == SqlTypeName.DECIMAL) t = Decimals.unitsOf(t, of.type, call)
                def how = StringFunctions.text(call, of, t)
                if (t.expr instanceof Lit) {
                    def v = Decimals.constant(t)
                    if (v == null) return rb.makeNullLiteral(call.type)
                    def s = how.date || t.type != 'decimal' ? how.of(v.longValueExact()) : v.setScale(how.places).toPlainString()
                    return s == null || s.length() > how.most ? rb.makeNullLiteral(call.type) : rb.makeLiteral(s, call.type, true)
                }
                Expr e = t.expr
                added("CAST($e AS ${call.type})".toString(), call.type, { String output ->
                    String column = e instanceof Col ? ((Col) e).name : fresh('n')
                    if (!(e instanceof Col)) {
                        Map<String, Object> all = [:]
                        names.each { all[it] = new Col(it) }
                        all[column] = t.type == 'decimal' ? e : RexToXolve.whole(t, call)
                        plan.query.project(all)
                    }
                    plan.query.text(output, column, how)
                }) { Map<String, Object> row ->
                    def v = RowEvaluator.eval(e, row)
                    if (v instanceof Double && Math.abs((double) v) > 9007199254740992d) throw new RexToXolve.Refused("$v as ${call.type}: past what Xolve computes exactly")
                    v == null ? null : how.of(v instanceof java.time.LocalDate ? ((java.time.LocalDate) v).toEpochDay() : ((Number) v).longValue())
                }
            }

            private org.apache.calcite.rex.RexNode added(String text, RelDataType type, Closure step, Closure<Object> ofRow) {
                Integer index = seen[text]
                if (index == null) {
                    String output = fresh('s')
                    if (host) plan.host << new AddedStep(text: "host $text".toString(), output: output, value: ofRow)
                    else step.call(output)
                    plan.describe << "${host ? 'host: ' : ''}$text AS $output".toString()
                    names << output
                    index = names.size() - 1
                    seen[text] = index
                }
                rb.makeInputRef(type, index)
            }

            /** the column a string is in, once the functions inside it are worked out */
            private String column(org.apache.calcite.rex.RexNode of, RexCall where) {
                of = of.accept(this)
                while (of instanceof RexCall && ((RexCall) of).kind == SqlKind.CAST && RexToXolve.kernelType(((RexCall) of).operands[0].type) == 'string') of = ((RexCall) of).operands[0]
                if (!(of instanceof org.apache.calcite.rex.RexInputRef) || RexToXolve.kernelType(of.type) != 'string') {
                    throw new RexToXolve.Refused("${where.operator.name} of something other than a string column: $where")
                }
                names[((org.apache.calcite.rex.RexInputRef) of).index]
            }
        }
        nodes.collect { it.accept(shuttle) }
    }

    private static void aiWhere(Frame frame, Plan plan, String fn) {
        if (frame.host) throw new RexToXolve.Refused("$fn after a GROUP BY: the model would judge the groups' rows")
        if (plan.buildSide) throw new RexToXolve.Refused("$fn on a join's build side")
    }

    /** a table someone else plans (a table format: Iceberg's snapshots, partitions and statistics) */
    /** files of any format as a table: a ParquetTable, xolve-orc's OrcTable... */
    XolveSql table(String name, FileTable t) {
        schema.add(name, t)
        tables[name] = t
        this
    }

    /** what the statement a thread is running has found in the catalogs: a table named twice is the same one, at the same snapshot */
    private final ThreadLocal<Map<List<String>, Optional<Object>>> lookedUp = new ThreadLocal<>()
    final Map<String, TableCatalog> catalogs = [:]
    /** where a name is looked for first: a catalog, and perhaps a namespace of it */
    private List<String> path = []

    /**
     * Every table of a catalog, by its full name: {@code lake.sales.orders} is {@code orders} in the namespace {@code sales}
     * of the catalog registered as {@code lake}. Each query has the tables as the catalog has them then. See {@link #use}.
     */
    XolveSql catalog(String name, TableCatalog catalog) {
        schema.add(name, new CatalogSchema(catalog, [], lookedUp))
        catalogs[name] = catalog
        this
    }

    /**
     * Where names are looked for first: after {@code use('lake')} a query can say {@code sales.orders}, and after
     * {@code use('lake', 'sales')}, {@code orders}. Full names and registered tables are still found; {@code use()} goes back to only those.
     */
    XolveSql use(String... path) {
        if (path && !catalogs.containsKey(path[0])) throw new IllegalArgumentException("no catalog ${path[0]}; there are ${catalogs.keySet()}")
        this.path = path.toList()
        this
    }

    private SchemaPlus startingSchema() {
        SchemaPlus from = schema
        path.each { String name ->
            from = from.getSubSchema(name)
            if (from == null) throw new RexToXolve.Refused("no namespace $name in ${path.join('.')}")
        }
        from
    }

    // ---- planning

    /** a query planned for Xolve: the device part as a Query, then host steps, then the output */
    static class Plan {
        String sql
        String calcitePlan
        Query query
        /** what the query's batches hold: the Xolve column name of each field, in order */
        List<String> fields
        /** the fields of the rows the host steps finish with, in output order */
        List<String> outputFields
        /** host steps over result rows (Maps by field name): each takes and returns the rows */
        final List<HostStep> host = []
        /** the table scanned (the probe side's, when there are joins) */
        FileTable table
        /** the build side of a join: everything, after a GROUP BY too, goes into the query (its result is a table) */
        boolean buildSide
        /** true if the plan has a GROUP BY (or a global aggregate): its floating point results are double */
        boolean aggregated
        /** the fields that hold decimals as whole units, and their scales ({@link Decimals}) */
        final Map<String, Integer> scales = [:]
        /** the fields that hold a condition as 1 or 0: those that have come through a join */
        final Set<String> flags = new HashSet<>()
        /** approximate similarities by the field that holds them: the ORDER BY's top-k probes the index */
        final Map<String, VectorFunctions.Approximate> approximate = [:]
        /** the session's time zone */
        String zone = java.time.ZoneId.systemDefault().id
        /** output column names and SQL types, in order */
        List<String> columns
        List<SqlTypeName> types
        List<String> describe = []
        /** the query's GROUP BY and what is under it, where another engine takes them; {@link #query} does if that fails */
        AggregateEngine.Work taken
        /** for an EXPLAIN: the plan its rows are the text of */
        Plan explained

        String explain() {
            (["SQL: $sql".toString(), 'Calcite plan:', calcitePlan.readLines().collect { '  ' + it }.join('\n'),
              'Xolve:'] + describe.collect { '  ' + it }).join('\n')
        }

        /** the plan, and where each operator of it runs on a backend, and why; nothing is run (it is to be explained once) */
        String explain(Backend backend) {
            if (explained != null) return explained.explain(backend)
            def host = this.host ? "\n  then, over the result's rows, on the JVM: ${this.host.collect { it.text.replaceFirst('^host ', '') }.join('; ')}" : ''
            String runs
            if (taken != null) return "${explain()}\nRuns: ${taken.describe()}$host"
            try {
                runs = "Runs ${checked { query.explain(backend) }}$host"
            } catch (RexToXolve.Refused e) {
                runs = "Doesn't run: ${e.message}"
            }
            "${explain()}\n$runs"
        }

        /** what goes wrong as operators are built, as a query's refusals are reported */
        static <T> T checked(Closure<T> build) {
            try {
                build()
            } catch (xolve.expr.WholeNumbers.TooLarge e) {
                throw new RexToXolve.Refused("whole-number arithmetic that might not fit: ${e.message}")
            }
        }
    }

    static abstract class HostStep {
        String text
        abstract List<Map<String, Object>> apply(List<Map<String, Object>> rows)
        String toString() { text }
    }

    private static final List<SqlTypeName> TIMES = [SqlTypeName.TIMESTAMP, SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, SqlTypeName.TIMESTAMP_TZ]

    /** a SUM of integers is a BIGINT, as in most engines: Calcite's default is the column's own type, which a total soon outgrows */
    static final RelDataTypeSystemImpl TYPES = new RelDataTypeSystemImpl() {
        @Override
        RelDataType deriveSumType(RelDataTypeFactory types, RelDataType argument) {
            argument.sqlTypeName in SqlTypeName.INT_TYPES ?
                    types.createTypeWithNullability(types.createSqlType(SqlTypeName.BIGINT), argument.nullable) : super.deriveSumType(types, argument)
        }

        // a TIMESTAMP has microseconds (Calcite's own runtime stops at milliseconds); a DECIMAL is wide enough that none
        // loses its places, though what is computed has to fit 64 bits besides
        @Override
        int getMaxPrecision(SqlTypeName type) { type in TIMES ? 6 : type == SqlTypeName.DECIMAL ? 38 : super.getMaxPrecision(type) }

        @Override
        int getMaxScale(SqlTypeName type) { type == SqlTypeName.DECIMAL ? 38 : super.getMaxScale(type) }

        @Override
        int getDefaultPrecision(SqlTypeName type) { type in TIMES ? 6 : super.getDefaultPrecision(type) }

        // a CAST to fewer places rounds, as in most engines, and as Xolve's does
        @Override
        java.math.RoundingMode roundingMode() { java.math.RoundingMode.HALF_UP }
    }

    /**
     * The statement as Xolve reads it: CURRENT_TIMESTAMP and LOCALTIMESTAMP to the microsecond, as the
     * standard has them without a precision (Calcite's are to the second); and an interval finer than
     * Calcite's milliseconds, or a TIMESTAMP finer than a microsecond, refused, since it would be cut
     * short without a word.
     */
    static org.apache.calcite.sql.SqlNode times(org.apache.calcite.sql.SqlNode parsed) {
        parsed.accept(new org.apache.calcite.sql.util.SqlShuttle() {
            /** TIMESTAMP '2026-01-31 10:30:00+02:00' is one WITH TIME ZONE, by the standard; Calcite takes a CAST for it */
            private org.apache.calcite.sql.SqlNode zoned(org.apache.calcite.sql.SqlLiteral l, String text) {
                def type = new org.apache.calcite.sql.SqlDataTypeSpec(new org.apache.calcite.sql.SqlBasicTypeNameSpec(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 6, l.parserPosition), l.parserPosition)
                org.apache.calcite.sql.fun.SqlStdOperatorTable.CAST.createCall(l.parserPosition, org.apache.calcite.sql.SqlLiteral.createCharString(text, l.parserPosition), type)
            }

            org.apache.calcite.sql.SqlNode visit(org.apache.calcite.sql.SqlIdentifier id) {
                def now = !id.isSimple() || id.isComponentQuoted(0) ? null : [CURRENT_TIMESTAMP: org.apache.calcite.sql.fun.SqlStdOperatorTable.CURRENT_TIMESTAMP,
                        LOCALTIMESTAMP: org.apache.calcite.sql.fun.SqlStdOperatorTable.LOCALTIMESTAMP][id.getSimple().toUpperCase(Locale.ROOT)]
                now == null ? id : now.createCall(id.parserPosition, org.apache.calcite.sql.SqlLiteral.createExactNumeric('6', id.parserPosition))
            }

            org.apache.calcite.sql.SqlNode visit(org.apache.calcite.sql.SqlLiteral l) {
                def written = l.toString() =~ /(?is)TIMESTAMP\S*(?: WITH (?:LOCAL )?TIME ZONE)? '([^']*)'/
                if (written.matches() && !(l instanceof org.apache.calcite.sql.SqlIntervalLiteral)) {
                    if (l.toString() =~ /(?i)^TIMESTAMP\S* WITH |^TIMESTAMP_/ || written.group(1) =~ /\d\s*([+-]\d\d(:?\d\d)?|Z|[A-Za-z]+\/\S+|UTC|GMT)$/ && written.group(1) =~ /:/) return zoned(l, written.group(1))
                }
                if (l instanceof org.apache.calcite.sql.SqlIntervalLiteral && l.value.toString() =~ /\.\d{3}\d*[1-9]/) {
                    throw new RexToXolve.Refused("INTERVAL '${l.value}': finer than a millisecond")
                }
                if ((l instanceof org.apache.calcite.sql.SqlUnknownLiteral || l instanceof org.apache.calcite.sql.SqlTimestampLiteral) && l.toString() =~ /\.\d{6}\d*[1-9]/) {
                    throw new RexToXolve.Refused("$l: finer than a microsecond")
                }
                l
            }
        })
    }

    /** Calcite's logical plan for a query, after the rules that line it up for fusion */
    RelNode rel(String sql) { (RelNode) statement { optimized(sql) } }

    private RelNode optimized(String sql) {
        // (the words without which no condition has to be kept: most queries are translated once)
        if (sql =~ /(?i)\b(CASE|COALESCE|NULLIF|TRUE|FALSE)\b/) {
            def written = translated(sql, false)
            if (conditionsToKeep(written)) return arranged(written, false)
        }
        arranged(translated(sql, true), true)
    }

    /** the query in Calcite's algebra; {@code simplify}: with what it can work out, worked out */
    private RelNode translated(String sql, boolean simplify) {
        def config = Frameworks.newConfigBuilder()
                .defaultSchema(startingSchema())
                .typeSystem(TYPES)
                // identifiers as written, matched case-insensitively; double quotes for quoting
                .parserConfig(SqlParser.config().withLex(Lex.JAVA).withQuoting(org.apache.calcite.avatica.util.Quoting.DOUBLE_QUOTE)
                        .withCaseSensitive(false))
                // the standard functions, and those Xolve SQL adds or has its own version of
                .operatorTable(org.apache.calcite.sql.util.SqlOperatorTables.chain(
                        MathFunctions.STANDARD, SpreadFunctions.TABLE, MathFunctions.TABLE,
                        StringFunctions.TABLE,
                        // the ST_ functions (OGC names, as Sedona's): Xolve runs a point against a constant geometry
                        org.apache.calcite.sql.util.SqlOperatorTables.spatialInstance(),
                        // AI_FILTER and AI_CLASSIFY: a model's judgment, as Xolve's semantic steps
                        AiFunctions.TABLE,
                        // COSINE_SIMILARITY and the like, and EMBED: vector search in Xolve's kernels
                        VectorFunctions.TABLE,
                        // dates truncated, added to and counted between, with one meaning each
                        DateFunctions.TABLE))
                .sqlToRelConverterConfig(SqlToRelConverter.CONFIG.withRelBuilderConfigTransform({ RelBuilder.Config c -> c.withSimplify(simplify) } as UnaryOperator<RelBuilder.Config>))
                .build()
        def planner = new Utf8Planner(config)
        try {
            withMoments(planner.rel(planner.validate(times(planner.parse(sql)))).project(), clock.zone.id)
        } finally {
            planner.close()
        }
    }

    /** the plan after the rules that line it up for fusion; {@code simplify}: its conditions too */
    private RelNode arranged(RelNode rel, boolean simplify) {
        // IN and EXISTS over a subquery become joins: against the subquery's distinct keys, or (correlated,
        // once decorrelated) a semi or anti join
        def subqueries = new HepPlanner(new HepProgramBuilder()
                .addRuleInstance(CoreRules.FILTER_SUB_QUERY_TO_CORRELATE)
                .addRuleInstance(CoreRules.PROJECT_SUB_QUERY_TO_CORRELATE)
                .build())
        subqueries.root = rel
        rel = org.apache.calcite.sql2rel.RelDecorrelator.decorrelateQuery(subqueries.findBestExp(),
                (simplify ? org.apache.calcite.rel.core.RelFactories.LOGICAL_BUILDER : AS_WRITTEN).create(rel.cluster, null))
        rel = withCurrentTime(rel, currentTimestamp())
        List<RelOptRule> rules = [
                CoreRules.FILTER_PROJECT_TRANSPOSE,   // filters first: they fuse with what follows
                // a join's conditions on one side run in that side's query (a dimension's filter is
                // applied once, while the table is built), and each side reads only what is used
                CoreRules.FILTER_INTO_JOIN,
                CoreRules.JOIN_CONDITION_PUSH,
                CoreRules.PROJECT_JOIN_TRANSPOSE,
                CoreRules.FILTER_MERGE,
                // filter conditions simplified: x IS NOT DISTINCT FROM 'a' (Groovy's null-safe ==, as GINQ's
                // SQL provider writes it) expands to x = 'a' OR (x IS NULL AND 'a' IS NULL), and the second
                // half, never true, goes. Filters only: projections, whose values must match, aren't folded
                CoreRules.FILTER_REDUCE_EXPRESSIONS,
                // merge projections however large the merged expressions get: Calcite's default (bloat
                // 100) keeps a model's projection apart from the features it uses many times, but Xolve's
                // kernel generator computes common subexpressions once, so merging only enables fusion
                org.apache.calcite.rel.rules.ProjectMergeRule.Config.DEFAULT.withBloat(1_000_000).toRule(),
                CoreRules.PROJECT_REMOVE] as List<RelOptRule>
        if (!simplify) {
            rules = rules.findAll { !it.is(CoreRules.FILTER_REDUCE_EXPRESSIONS) }.collect { ((RelRule) it).config.withRelBuilderFactory(AS_WRITTEN).toRule() } as List<RelOptRule>
        }
        def program = new HepProgramBuilder()
        rules.each { program.addRuleInstance(it) }
        def hep = new HepPlanner(program.build())
        hep.root = rel
        hep.findBestExp()
    }

    /** a builder, for rules, that leaves conditions as they are */
    private static final RelBuilderFactory AS_WRITTEN = RelBuilder.proto(org.apache.calcite.plan.Contexts.of(RelBuilder.Config.DEFAULT.withSimplify(false)))

    /**
     * Whether a plan has conditions that Calcite mustn't simplify. Its simplifier treats NULL as false where a filter would, and can do so inside
     * an IS NOT FALSE or an IS NOT TRUE, where it isn't: {@code (NOT (k IS NULL OR k < 5)) IS NOT FALSE} becomes {@code (k >= 5) IS NOT FALSE},
     * which a NULL k passes (Calcite 1.41 and 1.42). It writes those itself for a CASE in a condition. Of ANDs, ORs and NOTs alone it
     * makes no such mistake, nor of an IS TRUE of one comparison, as IS NOT DISTINCT FROM has.
     */
    static boolean conditionsToKeep(RelNode rel) {
        boolean found = false
        int inside = 0                                     // conditions we are in
        def look = new org.apache.calcite.rex.RexShuttle() {
            org.apache.calcite.rex.RexNode visitCall(RexCall c) {
                boolean condition = c.type.sqlTypeName == SqlTypeName.BOOLEAN
                if (c.kind in [SqlKind.IS_TRUE, SqlKind.IS_NOT_TRUE, SqlKind.IS_FALSE, SqlKind.IS_NOT_FALSE] && !(c.operands[0].kind in SqlKind.COMPARISON)) found = true
                if (c.kind == SqlKind.CASE && (condition || inside > 0)) found = true
                if (condition) inside++
                super.visitCall(c)
                if (condition) inside--
                c
            }
        }
        new org.apache.calcite.rel.RelVisitor() {
            void visit(RelNode node, int ordinal, RelNode parent) {
                node.accept(look)
                super.visit(node, ordinal, parent)
            }
        }.go(rel)
        found
    }

    /**
     * The types of a statement's parameters ({@code ?}), in order, as Calcite's validator infers them
     * from where each is used: what a JDBC client needs to bind a prepared statement's values.
     */
    List<SqlTypeName> parameterTypes(String sql) {
        Map<Integer, SqlTypeName> types = new TreeMap<>()
        def collect = new org.apache.calcite.rex.RexShuttle() {
            org.apache.calcite.rex.RexNode visitDynamicParam(org.apache.calcite.rex.RexDynamicParam p) {
                types[p.index] = p.type.sqlTypeName
                p
            }
        }
        new org.apache.calcite.rel.RelVisitor() {
            void visit(RelNode node, int ordinal, RelNode parent) {
                node.accept(collect)
                super.visit(node, ordinal, parent)
            }
        }.go(rel(explainedBy(sql)))
        types.values().toList()
    }

    /**
     * The statement with its parameters replaced by literals: numbers as written, strings quoted (a
     * quote doubled), booleans and NULL by name. A {@code ?} inside a string, a quoted identifier or a
     * comment isn't a parameter. Other types are refused, with the reason.
     */
    static String bind(String sql, List<Object> values) {
        def out = new StringBuilder()
        int next = 0
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i)
            if (c == (char) '\'' || c == (char) '"') {                 // a string or a quoted identifier, as written
                int end = i + 1
                while (end < sql.length() && (sql.charAt(end) != c || (end + 1 < sql.length() && sql.charAt(end + 1) == c && ++end))) end++
                out.append(sql, i, Math.min(end + 1, sql.length()))
                i = end
            } else if (c == (char) '-' && i + 1 < sql.length() && sql.charAt(i + 1) == (char) '-') {
                int end = sql.indexOf('\n', i)
                if (end < 0) end = sql.length()
                out.append(sql, i, end)
                i = end - 1
            } else if (c == (char) '?') {
                if (next >= values.size()) throw new RexToXolve.Refused("parameter ${next + 1} has no value")
                out.append(literal(values[next++]))
            } else {
                out.append(c)
            }
        }
        if (next < values.size()) throw new RexToXolve.Refused("${values.size()} values for $next parameter(s)")
        out.toString()
    }

    private static String literal(Object v) {
        switch (v) {
            case null: return 'NULL'
            case Boolean: return v ? 'TRUE' : 'FALSE'
            case Integer: case Long: case Short: case Byte: case BigInteger: return v.toString()
            case Float: case Double:
                double d = ((Number) v).doubleValue()
                if (Double.isNaN(d) || Double.isInfinite(d)) throw new RexToXolve.Refused("a parameter of $v")
                return new BigDecimal(v.toString()).toPlainString()
            case BigDecimal: return ((BigDecimal) v).toPlainString()
            case java.time.LocalDate: return "DATE '$v'"
            case java.time.LocalDateTime: return "TIMESTAMP '${((java.time.LocalDateTime) v).format(java.time.format.DateTimeFormatter.ofPattern('yyyy-MM-dd HH:mm:ss.SSSSSS'))}'"
            case CharSequence: return "'" + v.toString().replace("'", "''") + "'"
            // a query vector, for the similarity functions
            case float[]: return 'ARRAY[' + ((float[]) v).collect { float f -> literal(f) }.join(', ') + ']'
            case java.time.Instant: return literal(((java.time.Instant) v).atOffset(java.time.ZoneOffset.UTC))
            case java.time.ZonedDateTime: return literal(((java.time.ZonedDateTime) v).toOffsetDateTime())
            case java.time.OffsetDateTime:
                def at = ((java.time.OffsetDateTime) v).withOffsetSameInstant(java.time.ZoneOffset.UTC)
                return "CAST('${at.toLocalDate()} ${at.toLocalTime().format(java.time.format.DateTimeFormatter.ofPattern('HH:mm:ss.SSSSSSSSS')).replaceFirst(/\.?0+$/, '')}Z' AS TIMESTAMP WITH LOCAL TIME ZONE)".toString()
            case double[]: return 'ARRAY[' + ((double[]) v).collect { double d -> literal(d) }.join(', ') + ']'
            case List:
                if (((List) v).every { it instanceof Number }) return 'ARRAY[' + ((List) v).collect { literal(it) }.join(', ') + ']'
                throw new RexToXolve.Refused("a parameter list of other than numbers")
            default: throw new RexToXolve.Refused("a parameter of type ${v.getClass().simpleName}")
        }
    }

    private static final java.util.regex.Pattern EXPLAIN = ~/(?is)\s*EXPLAIN\s+(?:PLAN\s+FOR\s+)?(.+)/

    /** the statement an EXPLAIN is of, or the statement itself */
    private static String explainedBy(String sql) {
        def m = EXPLAIN.matcher(sql)
        m.matches() ? m.group(1) : sql
    }

    /** the statement as Xolve runs it, its time taken once */
    Plan plan(String sql) { (Plan) statement { planned(sql) } }

    private Plan planned(String sql) {
        String of = explainedBy(sql)
        if (!of.is(sql)) return new Plan(sql: sql, explained: planned(of), columns: ['PLAN'], types: [SqlTypeName.VARCHAR])
        RelNode rel = rel(sql)
        def plan = new Plan(sql: sql, calcitePlan: Utf8Planner.describe(rel), zone: clock.zone.id)
        def before = names.get()
        names.set(new Names(rel))
        Frame frame
        try {
            frame = doubles(translate(rel, plan), rel.rowType, plan)
        } finally {
            names.set(before)
        }
        if (memoryBudget != null) plan.query.memory(memoryBudget)   // a join's build side inherits it
        if (plan.fields == null) plan.fields = frame.fields
        plan.outputFields = frame.fields
        plan.columns = rel.rowType.fieldNames
        plan.types = rel.rowType.fieldList.collect { it.type.sqlTypeName }
        if (!frame.host) plan.describe << "rows out: ${frame.fields}".toString()
        def unused = plan.approximate.values().find { !it.used }
        if (unused != null) {
            throw new RexToXolve.Refused("an approximate similarity of ${unused.column} only as the ORDER BY key of a LIMIT (best first) " +
                    "over a table with a vector index (VectorIndex), with no OFFSET")
        }
        plan
    }

    /** where a plan is: the Xolve column of each field, and whether we are past the device part */
    private static class Frame {
        List<String> fields
        boolean host
    }

    /**
     * Names for what a query computes: a0, e1... They are in its kernels' source, so they start again with each
     * query. Numbered on from one query to the next, a query run again had new kernels to compile every time.
     */
    private static class Names {
        private int next
        /** the columns of the tables it reads, which can have names like these */
        private final Set<String> taken = new HashSet<>()

        Names(RelNode rel) {
            if (rel instanceof org.apache.calcite.rel.core.TableScan) taken.addAll(rel.table.rowType.fieldNames)
            rel.inputs.each { taken.addAll(new Names(it).taken) }
        }

        String fresh(String prefix) {
            String name = "${prefix}${next++}"
            while (name in taken) name = "${prefix}${next++}"
            name
        }
    }

    /** the names of the query this thread is planning */
    private final ThreadLocal<Names> names = new ThreadLocal<>()

    private String fresh(String prefix) { names.get().fresh(prefix) }

    /** a filter's conditions without AI functions: in the query (pruning files first, straight over a table), or on the host after a GROUP BY */
    private void cheapFilter(Filter f, org.apache.calcite.rex.RexNode cond, Frame frame, Plan plan) {
        def rex = rex(frame.fields, f.cluster.rexBuilder, plan)
        Expr condition = rex.predicate(cond)
        if (f.input instanceof TableScan && plan.table != null) {
            // straight over the table: let it prune files (partitions, column statistics)
            def files = plan.table.filesFor(condition)
            // nothing can match: one file still gives the scan its schema, and the filter rejects its rows
            if (files.isEmpty()) files = plan.table.files.take(1)
            plan.query = Query.files(plan.table.format, files as Object[]).sourceColumns(f.input.rowType.fieldNames).decimals(FileTable.scales(f.input.rowType))
            plan.describe[plan.describe.size() - 1] = "scan ${plan.table.path} (${plan.table.describePruning(condition)})".toString()
        }
        filter(condition, frame, plan)
    }

    private static void filter(Expr condition, Frame frame, Plan plan) {
        if (!frame.host || plan.buildSide) {
            plan.query.filter(condition)
            plan.describe << "filter $condition".toString()
        } else {
            plan.host << ([text: "host filter $condition".toString(), condition: condition] as FilterStep)
            plan.describe << "host: filter $condition".toString()
        }
    }

    private Frame translate(RelNode rel, Plan plan) {
        switch (rel) {
            case TableScan:
                def table = ((TableScan) rel).table.unwrap(FileTable)
                if (table == null) throw new RexToXolve.Refused("table ${((TableScan) rel).table.qualifiedName.join('.')}")
                def scales = FileTable.scales(rel.rowType)
                plan.query = Query.files(table.format, table.files as Object[]).sourceColumns(rel.rowType.fieldNames).decimals(scales)
                plan.scales.putAll(scales)
                plan.table = table
                plan.describe << "scan ${table.path} (${table.files.size()} file(s))".toString()
                return new Frame(fields: rel.rowType.fieldNames, host: false)
            case Filter:
                def f = (Filter) rel
                def frame = translate(f.input, plan)
                def rb = rel.cluster.rexBuilder
                // the cheap conditions first, then AI_FILTER's, then those reading an AI_CLASSIFY label
                def conjuncts = RelOptUtil.conjunctions(f.condition)
                def aiFilters = conjuncts.findAll { AiFunctions.isFilter(it) }
                def classifying = conjuncts.findAll { !AiFunctions.isFilter(it) && AiFunctions.contains(it, AiFunctions.AI_CLASSIFY) }
                if (aiFilters) aiWhere(frame, plan, 'AI_FILTER')
                if (classifying) aiWhere(frame, plan, 'AI_CLASSIFY')
                def ofStrings = conjuncts.findAll { !(it in aiFilters) && !(it in classifying) && hasStringFunction(it) }
                def cheap = conjuncts.findAll { !(it in aiFilters) && !(it in classifying) && !(it in ofStrings) }
                if (cheap) cheapFilter(f, RexUtil.composeConjunction(rb, cheap), frame, plan)
                if (ofStrings) {
                    List<String> names = new ArrayList<>(frame.fields)
                    def rewritten = stringFunctions(ofStrings, names, frame, plan, rb)
                    Expr condition = rex(names, rb, plan).predicate(RexUtil.composeConjunction(rb, rewritten))
                    filter(condition, frame, plan)
                }
                aiFilters.each { aiFilter((RexCall) it, frame, plan) }
                if (classifying) {
                    List<String> names = new ArrayList<>(frame.fields)
                    def rewritten = aiClassify(classifying, names, plan, rb)
                    Expr labelled = rex(names, rb, plan).predicate(RexUtil.composeConjunction(rb, rewritten))
                    plan.query.filter(labelled)
                    plan.describe << "filter $labelled".toString()
                }
                return frame
            case Project:
                def p = (Project) rel
                def frame = translate(p.input, plan)
                List<String> names = frame.fields
                List<org.apache.calcite.rex.RexNode> projects = p.projects
                if (projects.any { AiFunctions.contains(it, AiFunctions.AI_CLASSIFY) }) {
                    aiWhere(frame, plan, 'AI_CLASSIFY')
                    names = new ArrayList<>(frame.fields)
                    projects = aiClassify(projects, names, plan, rel.cluster.rexBuilder)
                }
                if (projects.any { hasStringFunction(it) }) {
                    names = new ArrayList<>(names)
                    projects = stringFunctions(projects, names, frame, plan, rel.cluster.rexBuilder)
                }
                def rex = rex(names, rel.cluster.rexBuilder, plan)
                List<String> fields = []
                LinkedHashMap<String, Expr> outputs = [:]
                projects.each { node ->
                    // an approximate similarity as a projection of its own: the ORDER BY over it may probe an index
                    rex.approximateAllowed = !frame.host && !plan.buildSide && node instanceof RexCall && VectorFunctions.isApproximate(((RexCall) node).operator)
                    rex.approximate = null
                    def t = rex.translate(node)
                    def approximate = rex.approximate
                    // cents * 0.01 is the column cents, but at another scale: it needs a name of its own
                    if (t.expr instanceof Col && (t.type != 'decimal' || plan.scales[((Col) t.expr).name] == t.scale)) {
                        // a column passes through under its own name (strings can only pass through)
                        String c = ((Col) t.expr).name
                        outputs[c] = t.expr
                        fields << c
                    } else {
                        if (t.type == 'string') throw new RexToXolve.Refused("string expression $node")
                        String name = fresh('e')
                        // a CASE of TIMESTAMPs, say, is one
                        outputs[name] = t.type in ['timestamp', 'instant'] && !(t.expr instanceof Cast) ? new Cast(t.expr, t.type) : t.expr
                        fields << name
                        if (t.type == 'decimal' && !(t.expr instanceof Lit)) plan.scales[name] = t.scale
                        if (approximate != null) plan.approximate[name] = approximate
                    }
                }
                project(outputs, frame.host, plan)
                return new Frame(fields: fields, host: frame.host)
            case Aggregate:
                def a = (Aggregate) rel
                def frame = translate(a.input, plan)
                if (frame.host) throw new RexToXolve.Refused('an aggregate over an aggregate')
                if (plan.buildSide && plan.aggregated) throw new RexToXolve.Refused('an aggregate over an aggregate')
                if (a.groupSets.size() != 1) throw new RexToXolve.Refused('GROUPING SETS')
                List<String> keys = a.groupSet.asList().collect { int i -> frame.fields[i] }
                List<HashAggregate.Agg> aggs = []
                List<String> fields = new ArrayList<>(keys)
                a.aggCallList.each { AggregateCall call -> aggs << aggregate(call, frame.fields, fields) }
                plan.query.aggregate(keys, aggs as HashAggregate.Agg[])
                plan.describe << "group by ${keys}: ${aggs.collect { "${it.fn}(${it.column ?: '*'}) AS ${it.alias}" }.join(', ')}".toString()
                plan.fields = fields       // the device part ends here
                plan.aggregated = true
                if (engine != null && !plan.buildSide) offer(a, keys, aggs, frame.fields, plan)
                return totals(a, frame.fields, new Frame(fields: fields, host: true), plan)
            case Join:
                return join((Join) rel, plan)
            case Values:
                return values((Values) rel, plan)
            case Sort:
                def s = (Sort) rel
                def frame = translate(s.input, plan)
                if (!frame.host && !plan.buildSide) topK(s, frame, plan)
                if (!frame.host) plan.fields = frame.fields
                plan.host << sortStep(s, frame.fields)
                plan.describe << "host: ${plan.host.last().text}".toString()
                return new Frame(fields: frame.fields, host: true)
        }
        throw new RexToXolve.Refused("${rel.relTypeName}: not supported by Xolve's SQL front end yet")
    }

    private static void project(LinkedHashMap<String, Expr> outputs, boolean host, Plan plan) {
        if (!host || plan.buildSide) {
            plan.query.project(outputs as Map<String, Object>)
            plan.describe << "project ${outputs.collect { k, v -> v instanceof Col && ((Col) v).name == k ? k : "$k = $v" }.join(', ')}".toString()
        } else {
            plan.host << ([text: "host project".toString(), outputs: outputs] as ProjectStep)
            plan.describe << "host: project ${outputs.collect { k, v -> "$k = $v" }.join(', ')}".toString()
        }
    }

    /** the fields, those that are decimals in whole units (by the type they should have) as the nearest DOUBLE */
    private Frame doubles(Frame frame, RelDataType type, Plan plan) {
        convert(frame, plan) { int i ->
            def scale = type.fieldList[i].type.sqlTypeName == SqlTypeName.DECIMAL ? plan.scales[frame.fields[i]] : null
            scale == null ? null : Decimals.over(new Col(frame.fields[i]), scale)
        }
    }

    private AggregateEngine engine

    /** another engine to offer each query's GROUP BY to, with what is under it; null: none */
    XolveSql aggregates(AggregateEngine engine) { this.engine = engine; this }

    private void offer(Aggregate a, List<String> keys, List<HashAggregate.Agg> aggs, List<String> input, Plan plan) {
        def at = a.groupSet.asList() + a.aggCallList.collect { it.argList ? it.argList[0] : null }
        List<Integer> scales = at.collect { Integer i ->
            i != null && a.input.rowType.fieldList[i].type.sqlTypeName == SqlTypeName.DECIMAL ? plan.scales[input[i]] : null
        }
        try {
            plan.taken = engine.take(new AggregateEngine.Request(aggregate: a, tables: tables, keys: keys, aggs: aggs, scales: scales))
            plan.describe << "${engine.name}: ${plan.taken.describe()}".toString()
        } catch (Exception e) {                        // refused, or gone wrong: either way Xolve has a query of its own
            plan.describe << "not ${engine.name}: ${e instanceof RexToXolve.Refused ? e.message : e}".toString()
        }
    }

    /** a decimal's aggregates are of its units: they were added exactly, and become the DOUBLE they stand for here */
    private Frame totals(Aggregate a, List<String> input, Frame frame, Plan plan) {
        int keys = a.groupSet.cardinality()
        convert(frame, plan) { int i ->
            if (i < keys) return null
            def call = a.aggCallList[i - keys]
            if (call.argList.isEmpty() || call.aggregation.kind == SqlKind.COUNT || a.input.rowType.fieldList[call.argList[0]].type.sqlTypeName != SqlTypeName.DECIMAL) return null
            def scale = plan.scales[input[call.argList[0]]]
            scale == null ? null : Decimals.over(new Col(frame.fields[i]), call.aggregation.kind in [SqlKind.VAR_SAMP, SqlKind.VAR_POP] ? 2 * scale : scale)
        }
    }

    /** a join's side: conditions (Calcite works one side's out below the join) as the numbers that columns hold */
    private Frame flagged(Frame frame, RelDataType type, Plan plan) {
        if (frame.host) return frame
        def to = convert(frame, plan) { int i ->
            if (type.fieldList[i].type.sqlTypeName != SqlTypeName.BOOLEAN || frame.fields[i] in plan.flags) return null
            def condition = new Col(frame.fields[i])
            new xolve.expr.Case([condition, new xolve.expr.Not(condition)] as List<Expr>, [new Lit(1, 'int'), new Lit(0, 'int')] as List<Expr>, null)
        }
        to.fields.eachWithIndex { String f, int i -> if (type.fieldList[i].type.sqlTypeName == SqlTypeName.BOOLEAN) plan.flags << f }
        to
    }

    private Frame convert(Frame frame, Plan plan, Closure<Expr> value) {
        List<Expr> to = (0..<frame.fields.size()).collect { int i -> value.call(i) }
        if (to.every { it == null }) return frame
        LinkedHashMap<String, Expr> outputs = [:]
        List<String> fields = []
        to.eachWithIndex { Expr e, int i ->
            String name = e == null ? frame.fields[i] : fresh('d')
            outputs[name] = e ?: (Expr) new Col(name)
            fields << name
        }
        project(outputs, frame.host, plan)
        new Frame(fields: fields, host: frame.host)
    }

    /**
     * Constant rows, as in {@code SELECT 1}, the health check JDBC pools, BI tools and gateways such as
     * Kyuubi send: INTEGER, DATE, TIMESTAMP, floating-point and DECIMAL (as DOUBLE) and character literals.
     */
    private Frame values(Values v, Plan plan) {
        List<org.apache.arrow.vector.types.pojo.Field> fields = v.rowType.fieldList.collect { org.apache.calcite.rel.type.RelDataTypeField f ->
            org.apache.arrow.vector.types.pojo.ArrowType t
            switch (f.type.sqlTypeName) {
                case SqlTypeName.INTEGER: case SqlTypeName.SMALLINT: case SqlTypeName.TINYINT: case SqlTypeName.DATE:     // a DATE's day count
                    t = new org.apache.arrow.vector.types.pojo.ArrowType.Int(32, true); break
                case SqlTypeName.DOUBLE: case SqlTypeName.FLOAT: case SqlTypeName.REAL: case SqlTypeName.DECIMAL:
                    t = new org.apache.arrow.vector.types.pojo.ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE); break
                case SqlTypeName.TIMESTAMP: t = xolve.memory.DeviceColumn.timestamp('t').type; break
                case SqlTypeName.CHAR: case SqlTypeName.VARCHAR:
                    t = org.apache.arrow.vector.types.pojo.ArrowType.Utf8.INSTANCE; break
                default:
                    // no rows (what WHERE FALSE leaves): any type will do, as there is nothing of it
                    if (v.tuples.isEmpty() && f.type.sqlTypeName == SqlTypeName.BIGINT) {            // (but a join's key is a whole number)
                        t = new org.apache.arrow.vector.types.pojo.ArrowType.Int(32, true); break
                    }
                    if (v.tuples.isEmpty() && f.type.sqlTypeName == SqlTypeName.BOOLEAN) {
                        t = new org.apache.arrow.vector.types.pojo.ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE); break
                    }
                    throw new RexToXolve.Refused("a constant of type ${f.type.sqlTypeName}")
            }
            new org.apache.arrow.vector.types.pojo.Field(f.name, new org.apache.arrow.vector.types.pojo.FieldType(true, t, null), null)
        }
        List<Map<String, Object>> rows = v.tuples.collect { List<RexLiteral> tuple ->
            Map<String, Object> row = new LinkedHashMap<String, Object>()
            tuple.eachWithIndex { RexLiteral lit, int i ->
                def type = fields[i].type
                row[fields[i].name] = lit.isNull() ? null
                        : type instanceof org.apache.arrow.vector.types.pojo.ArrowType.Utf8 ? lit.getValueAs(String)
                        : type instanceof org.apache.arrow.vector.types.pojo.ArrowType.Timestamp ? (Object) new RexToXolve([], v.cluster.rexBuilder).translate(lit).expr.with { ((Lit) it).value }
                        : type instanceof org.apache.arrow.vector.types.pojo.ArrowType.Int ? lit.getValueAs(Integer)
                        : lit.getValueAs(Double)
            }
            (Map<String, Object>) row
        } as List<Map<String, Object>>
        plan.query = Query.from(new ConstantRows(fields, rows))
        plan.describe << "values: ${rows.size()} row(s)".toString()
        new Frame(fields: v.rowType.fieldNames, host: false)
    }

    /** constant rows as a source, with an allocator of its own, closed with it */
    @CompileStatic
    static class ConstantRows extends xolve.ops.ValuesScan {
        private final BufferAllocator own

        ConstantRows(List<org.apache.arrow.vector.types.pojo.Field> fields, List<Map<String, Object>> rows) {
            this(fields, rows, new RootAllocator())
        }

        private ConstantRows(List<org.apache.arrow.vector.types.pojo.Field> fields, List<Map<String, Object>> rows, BufferAllocator a) {
            super(fields, rows.iterator(), a, Math.max(8, (rows.size() + 7) & ~7))
            own = a
        }

        void close() {
            super.close()
            own.close()
        }
    }

    /**
     * An equi-join on one INT key as a broadcast hash join: the probe side continues this plan's
     * query, the build side is planned as a query of its own. The joined row's fields are the
     * probe's and the build's (renamed where a name is taken), in Calcite's order.
     */
    private Frame join(Join j, Plan plan) {
        def type = j.joinType
        if (!(type in [JoinRelType.INNER, JoinRelType.LEFT, JoinRelType.RIGHT, JoinRelType.SEMI, JoinRelType.ANTI])) {
            throw new RexToXolve.Refused("a $type join")
        }
        def info = j.analyzeCondition()
        if (!info.leftKeys) {
            // most often a comparison with a scalar subquery (price > (SELECT AVG(price) ...)), which Calcite makes a join
            // with the subquery's one row: say so, and what to do instead, which matters to an agent writing the SQL
            def mq = j.cluster.metadataQuery
            def oneRow = { org.apache.calcite.rel.RelNode r -> Double max = mq.getMaxRowCount(r); max != null && max <= 1d }
            if (oneRow(j.right) || oneRow(j.left)) {
                throw new RexToXolve.Refused("a comparison with a subquery's value (a join without an equality condition, ${j.condition}): " +
                        'run the subquery on its own, and put its value in the query instead')
            }
            throw new RexToXolve.Refused("a join without an equality condition (${j.condition})")
        }
        def remaining = info.getRemaining(j.cluster.rexBuilder)
        boolean extra = !remaining.isAlwaysTrue()
        if (extra && type != JoinRelType.INNER) throw new RexToXolve.Refused("a $type join with a condition besides the key: $remaining")
        List<Integer> lks = info.leftKeys.toList(), rks = info.rightKeys.toList()
        def keyTypes = [SqlTypeName.INTEGER, SqlTypeName.BIGINT, SqlTypeName.SMALLINT, SqlTypeName.TINYINT, SqlTypeName.VARCHAR]
        (0..<lks.size()).each { int k ->
            def l = j.left.rowType.fieldList[lks[k]], r = j.right.rowType.fieldList[rks[k]]
            [l, r].each {
                if (!(it.type.sqlTypeName in keyTypes)) throw new RexToXolve.Refused("a join on ${it.name} (${it.type.sqlTypeName}): Xolve joins on integer and string keys")
            }
            if ((l.type.sqlTypeName == SqlTypeName.VARCHAR) != (r.type.sqlTypeName == SqlTypeName.VARCHAR)) {
                throw new RexToXolve.Refused("a join of ${l.name} (${l.type.sqlTypeName}) with ${r.name} (${r.type.sqlTypeName})")
            }
        }
        // the probe side: the preserved one, or for an inner join the larger
        boolean probeLeft
        if (type == JoinRelType.RIGHT) probeLeft = false
        else if (type == JoinRelType.INNER) {
            Double l = rowEstimate(j.left), r = rowEstimate(j.right)
            probeLeft = l == null || r == null || l >= r
        } else probeLeft = true
        RelNode probeRel = probeLeft ? j.left : j.right, buildRel = probeLeft ? j.right : j.left
        List<Integer> pks = probeLeft ? lks : rks, bks = probeLeft ? rks : lks

        def probe = translate(probeRel, plan)
        if (probe.host) throw new RexToXolve.Refused('a join after a GROUP BY, ORDER BY or LIMIT')
        probe = flagged(probe, probeRel.rowType, plan)
        def sub = new Plan(sql: plan.sql, buildSide: true, zone: plan.zone)
        def build = flagged(translate(buildRel, sub), buildRel.rowType, sub)
        if (sub.host) throw new RexToXolve.Refused('ORDER BY or LIMIT on the side of a join that is built into a table')
        List<String> probeKeys = pks.collect { int i -> probe.fields[i] }, buildKeys = bks.collect { int i -> build.fields[i] }

        String xtype = type == JoinRelType.RIGHT ? 'left' : type.name().toLowerCase()
        boolean adds = type != JoinRelType.SEMI && type != JoinRelType.ANTI
        Map<String, String> columns = [:]
        List<String> buildFields = []
        if (adds) {
            Set<String> taken = new HashSet<>(probe.fields)
            build.fields.eachWithIndex { String c, int i ->
                int k = bks.indexOf(i)
                if (k >= 0 && xtype == 'inner') { buildFields << probeKeys[k]; return }   // equal to the probe's key
                String out = taken.contains(c) ? fresh('j') : c
                taken << out
                columns[out] = c
                // a decimal is joined as the units it is in, unless a GROUP BY has made a DOUBLE of it
                def scale = buildRel.rowType.fieldList[i].type.sqlTypeName == SqlTypeName.DECIMAL ? sub.scales[c] : null
                if (scale == null) plan.scales.remove(out) else plan.scales[out] = scale
                if (c in sub.flags) plan.flags << out
                buildFields << out
            }
        }
        def on = (0..<probeKeys.size()).collect { int k -> [(probeKeys[k]): buildKeys[k]] }
        plan.query.join(sub.query, on: on, type: xtype, columns: columns)
        String name = sub.table?.path?.fileName?.toString() ?: 'build'
        String keyText = (0..<probeKeys.size()).collect { int k -> "${probeKeys[k]} = ${buildKeys[k]}" }.join(' AND ')
        plan.describe << "${xtype} join ${name} on $keyText${columns ? ", adding ${columns.collect { k, v -> k == v ? k : "$k = $v" }.join(', ')}" : ''}".toString()
        sub.describe.each { plan.describe << ('    ' + it).toString() }
        List<String> fields = !adds ? probe.fields : probeLeft ? probe.fields + buildFields : buildFields + probe.fields
        if (extra) {
            Expr condition = rex(fields, j.cluster.rexBuilder, plan).predicate(remaining)
            plan.query.filter(condition)
            plan.describe << "filter $condition".toString()
        }
        new Frame(fields: fields, host: false)
    }

    /**
     * About how many rows a plan gives: Calcite's estimate, but for joins. Calcite takes an inner join to keep 15% of
     * all the pairs, so two joined tables look larger than any third one, however large, which was then built into the
     * table. On an equality one side is nearly always the other's key, and then there is a row for each of the larger side's.
     */
    static Double rowEstimate(RelNode rel) {
        def mq = rel.cluster.metadataQuery
        if (rel instanceof org.apache.calcite.rel.core.Project) return rowEstimate(((org.apache.calcite.rel.core.Project) rel).input)
        if (rel instanceof org.apache.calcite.rel.core.Filter) {
            def f = (org.apache.calcite.rel.core.Filter) rel
            Double in = rowEstimate(f.input), part = mq.getSelectivity(f.input, f.condition)
            return in == null || part == null ? mq.getRowCount(rel) : (Double) (in * part)
        }
        if (rel instanceof Join) {
            def j = (Join) rel
            Double l = rowEstimate(j.left), r = rowEstimate(j.right)
            if (l == null || r == null || j.analyzeCondition().leftKeys.isEmpty()) return mq.getRowCount(rel)
            switch (j.joinType) {
                case JoinRelType.SEMI: case JoinRelType.ANTI: return l
                default: return (Double) Math.max(l, r)
            }
        }
        mq.getRowCount(rel)
    }

    private HashAggregate.Agg aggregate(AggregateCall call, List<String> input, List<String> fields) {
        if (call.distinct) throw new RexToXolve.Refused("DISTINCT in $call")
        if (call.filterArg >= 0) throw new RexToXolve.Refused("FILTER in $call")
        String alias = fresh('a')
        fields << alias
        String column = call.argList ? input[call.argList[0]] : null
        switch (call.aggregation.kind) {
            case SqlKind.SUM:
            case SqlKind.SUM0: return HashAggregate.sum(column, alias)
            case SqlKind.AVG: return HashAggregate.avg(column, alias)
            case SqlKind.MIN: return HashAggregate.min(column, alias)
            case SqlKind.MAX: return HashAggregate.max(column, alias)
            case SqlKind.COUNT: return HashAggregate.count(column, alias)
            case SqlKind.STDDEV_SAMP: return HashAggregate.stddev(column, alias)
            case SqlKind.STDDEV_POP: return HashAggregate.stddevPop(column, alias)
            case SqlKind.VAR_SAMP: return HashAggregate.variance(column, alias)
            case SqlKind.VAR_POP: return HashAggregate.variancePop(column, alias)
        }
        throw new RexToXolve.Refused("aggregate ${call.aggregation.name}")
    }

    /**
     * ORDER BY one numeric column LIMIT k, over the device part: Xolve's top-k keeps the k best rows
     * as they come (vector search's ORDER BY score DESC LIMIT k), and the host sort then orders just
     * those, NULLs first or last as SQL puts them. Not with an OFFSET.
     */
    private static void topK(Sort s, Frame frame, Plan plan) {
        if (s.fetch == null || s.offset != null || s.collation.fieldCollations.size() != 1) return
        if (!(s.fetch instanceof RexLiteral)) return
        int k = ((RexLiteral) s.fetch).getValueAs(Integer)
        if (k < 1) return
        def fc = s.collation.fieldCollations[0]
        def type = s.input.rowType.fieldList[fc.fieldIndex].type
        // a decimal's units are in the order of the decimals
        if (!(type.sqlTypeName in [SqlTypeName.REAL, SqlTypeName.FLOAT, SqlTypeName.DOUBLE, SqlTypeName.INTEGER, SqlTypeName.SMALLINT, SqlTypeName.TINYINT,
                                     SqlTypeName.DATE, SqlTypeName.DECIMAL] + TIMES)) return
        boolean descending = fc.direction.isDescending()
        def nulls = fc.nullDirection == RelFieldCollation.NullDirection.UNSPECIFIED ? fc.direction.defaultNullDirection() : fc.nullDirection
        String where = nulls == RelFieldCollation.NullDirection.FIRST ? 'first' : 'last'
        String column = frame.fields[fc.fieldIndex]
        def approximate = plan.approximate[column]
        if (approximate != null) probeIndex(approximate, descending, k, plan)
        plan.query.topK(k, column, descending, where)
        plan.describe << "top $k by $column ${descending ? 'DESC' : 'ASC'} NULLS ${where.toUpperCase()}".toString()
    }

    /**
     * An approximate top-k over an indexed table: the query reads only the files of the lists the
     * index probes for the query vector (those its filter would read too). Refused, with the reason,
     * where the index can't serve it.
     */
    private static void probeIndex(VectorFunctions.Approximate a, boolean descending, int k, Plan plan) {
        boolean bestFirst = a.metric in ['cosine', 'dot'] ? descending : !descending
        if (!bestFirst) throw new RexToXolve.Refused("an approximate similarity orders best first (${a.metric in ['cosine', 'dot'] ? 'DESC' : 'ASC'})")
        if (plan.table == null || plan.query.files.isEmpty()) throw new RexToXolve.Refused('an approximate similarity over a table scan only')
        if (!xolve.vectors.VectorIndex.exists(plan.table.path)) {
            throw new RexToXolve.Refused("an approximate similarity: ${plan.table.path} has no vector index (build one with VectorIndex.build)")
        }
        def index = xolve.vectors.VectorIndex.open(plan.table.path)
        if (index.column != a.column) throw new RexToXolve.Refused("the vector index of ${plan.table.path} is on ${index.column}, not ${a.column}")
        String family = a.metric == 'euclidean' ? 'euclidean' : 'angular'
        String built = index.metric == 'euclidean' ? 'euclidean' : 'angular'
        if (family != built) throw new RexToXolve.Refused("the vector index of ${plan.table.path} was built for ${index.metric}, not ${a.metric}")
        int nprobe = a.nprobe ?: (int) Math.max(1L, Math.round(Math.sqrt((double) index.lists)))
        Set<String> probed = index.probe(a.query, nprobe).collect { it.toAbsolutePath().normalize().toString() } as Set
        List<Path> files = plan.query.files.findAll { probed.contains(it.toAbsolutePath().normalize().toString()) }
        if (files.isEmpty()) files = plan.query.files.take(1)          // the filter's files and the probe's don't meet: any file, its rows filtered
        long rows = index.rowsProbed(a.query, nprobe)
        plan.query = plan.query.over(files)
        a.used = true
        plan.describe << "vector index: probing ${Math.min(nprobe, index.lists)} of ${index.lists} lists (${rows} of ${index.totalRows} rows), top $k".toString()
    }

    private static SortStep sortStep(Sort s, List<String> fields) {
        List<RelFieldCollation> keys = s.collation.fieldCollations
        int offset = s.offset == null ? 0 : ((RexLiteral) s.offset).getValueAs(Integer)
        int fetch = s.fetch == null ? -1 : ((RexLiteral) s.fetch).getValueAs(Integer)
        String text = [keys ? "order by ${keys.collect { "${fields[it.fieldIndex]} ${it.direction.shortString}" }.join(', ')}" : null,
                       offset ? "offset $offset" : null, fetch >= 0 ? "limit $fetch" : null].findAll().join(' ')
        new SortStep(text: text, keys: keys.collect { fields[it.fieldIndex] }, descending: keys.collect { it.direction.descending } as boolean[],
                // Calcite's default: NULLs last ascending, first descending, unless the query says otherwise
                nullsFirst: keys.collect { it.nullDirection == RelFieldCollation.NullDirection.FIRST } as boolean[], offset: offset, fetch: fetch)
    }

    /** ORDER BY, OFFSET and LIMIT: any of them */
    static class SortStep extends HostStep {
        List<String> keys
        boolean[] descending, nullsFirst
        int offset
        /** the LIMIT, or -1 */
        int fetch

        /** how many rows in order the step needs: its OFFSET's too */
        long getNeeded() { fetch < 0 ? Long.MAX_VALUE : (long) offset + fetch }

        List<Map<String, Object>> apply(List<Map<String, Object>> rows) {
            List<Map<String, Object>> out = rows
            if (keys) {
                out = rows.toSorted { Map<String, Object> x, Map<String, Object> y ->
                    for (int k = 0; k < keys.size(); k++) {
                        int c = compare(x[keys[k]], y[keys[k]], k)
                        if (c != 0) return c
                    }
                    0
                }
            }
            offset >= out.size() ? [] : out.subList(offset, (int) Math.min((long) out.size(), needed))
        }

        /** how two values of key {@code k} are ordered */
        int compare(Object a, Object b, int k) {
            if (a == null || b == null) return a == b ? 0 : (a == null) == nullsFirst[k] ? -1 : 1
            int c
            if (a instanceof Long && b instanceof Long) c = Long.compare((Long) a, (Long) b)
            else if (a instanceof Number && b instanceof Number) c = Double.compare(((Number) a).doubleValue(), ((Number) b).doubleValue())
            else if (a instanceof Comparable) c = ((Comparable) a).compareTo(b)         // (a cast that has had its instanceof is no dynamic call)
            else throw new RexToXolve.Refused("ORDER BY ${keys[k]}: a ${a.class.simpleName} has no order")
            descending[k] ? -c : c
        }
    }

    static class FilterStep extends HostStep {
        Expr condition
        List<Map<String, Object>> apply(List<Map<String, Object>> rows) {
            rows.findAll { Map<String, Object> r -> RowEvaluator.eval(condition, r) == Boolean.TRUE }
        }
    }

    /** a column more, of each row */
    static class AddedStep extends HostStep {
        String output
        Closure<Object> value
        List<Map<String, Object>> apply(List<Map<String, Object>> rows) {
            List<Map<String, Object>> result = []
            rows.each { Map<String, Object> r ->
                Map<String, Object> out = new LinkedHashMap<>(r)
                out[output] = value.call(r)
                result << out
            }
            result
        }
    }

    static class ProjectStep extends HostStep {
        LinkedHashMap<String, Expr> outputs
        List<Map<String, Object>> apply(List<Map<String, Object>> rows) {
            List<Map<String, Object>> result = []
            rows.each { Map<String, Object> r ->
                Map<String, Object> out = [:]
                outputs.each { String k, Expr e -> out[k] = RowEvaluator.eval(e, r) }
                result << out
            }
            result
        }
    }

    // ---- execution

    static class SqlResult {
        List<String> columns
        List<List<Object>> rows
        double millis
        String backend
        List<String> profile
        Plan plan

        String table() {
            def cells = rows.collect { r -> r.collect { v -> v instanceof Float || v instanceof Double ? String.format('%,.2f', v) : String.valueOf(v) } }
            def widths = (0..<columns.size()).collect { int i -> Math.max(columns[i].size(), cells.collect { it[i].size() }.max() ?: 0) }
            def line = { List<String> vs -> (0..<vs.size()).collect { int i -> vs[i].padLeft(widths[i]) }.join(' | ') }
            ([line(columns), widths.collect { '-' * it }.join('-+-')] + cells.collect { line(it) }).join('\n')
        }
    }

    SqlResult execute(String sql, Backend backend = Query.backend('auto')) {
        List<List<Object>> rows = []
        def plan = plan(sql)
        long start = System.nanoTime()
        def profile = run(plan, backend, { Object[] r -> rows << (r as List<Object>) } as Consumer<Object[]>)
        new SqlResult(columns: plan.columns, rows: rows, millis: (System.nanoTime() - start) / 1e6d,
                backend: backend.name, profile: profile, plan: plan)
    }

    /** Calcite's plan and Xolve's, where each operator runs, and why; the query isn't run. {@code EXPLAIN SELECT ...} gives the same as rows */
    String explain(String sql, Backend backend = Query.backend('auto')) { plan(sql).explain(backend) }

    /**
     * Runs a plan, handing each output row (in the output columns' order and SQL types) to the
     * consumer as it comes out of the batches. Returns the operator profile.
     */
    static List<String> run(Plan plan, Backend backend, Consumer<Object[]> out) {
        if (plan.explained != null) {
            plan.explain(backend).readLines().each { String line -> out.accept([line] as Object[]) }
            return []
        }
        List<String> profile = null
        // the host steps: as many as GroupRows can do straight from the batches, and rows for the steps after them
        def groups = plan.host ? GroupRows.of(plan.fields, plan.host) : null
        List<Map<String, Object>> collected = groups != null && groups.taken < plan.host.size() ? [] : null
        Output[] outs = (0..<plan.types.size()).collect { int c -> new Output(plan.types[c], plan.zone, groups == null ? c : groups.outputs.indexOf(plan.outputFields[c])) } as Output[]
        def finish = new Finished(outs)
        def asMap = new Mapped(groups == null ? [] : (0..<groups.outputs.size()).collect { int c -> new Named(groups.outputs[c], c) })
        new RootAllocator().withCloseable { BufferAllocator allocator ->
            Operator root = null
            DeviceBatch first = null
            if (plan.taken != null) {
                try {
                    root = plan.taken.run(allocator)
                    first = root.next()
                } catch (RuntimeException e) {
                    plan.describe << "${plan.taken.describe()} failed, so Xolve ran it: ${e.message}".toString()
                    root?.close()
                    root = null
                }
            }
            if (root == null) root = Plan.checked { plan.query.build(backend, allocator) }
            try {
                DeviceBatch b
                while ((groups == null || !groups.enough) && (b = first ?: root.next()) != null) {
                    first = null
                    if (groups != null) {
                        fitting {
                            if (groups.sorts) groups.keep(b)
                            else if (collected != null) collected.addAll(groups.each(b, asMap))
                            else groups.each(b, finish).each { Object[] row -> out.accept(row) }
                        }
                        continue
                    }
                    FieldVector[] vectors = plan.fields.collect { b.vector(it) } as FieldVector[]
                    int n = b.rowCount
                    for (int r = 0; r < n; r++) {
                        if (!b.isSelected(r)) continue
                        Object[] row = new Object[vectors.length]
                        for (int c = 0; c < vectors.length; c++) row[c] = outs[c].of(value(vectors[c], r))
                        out.accept(row)
                    }
                }
                profile = new Result([], 0, root, backend.name).profile
            } finally {
                root.close()
            }
        }
        if (groups != null && groups.sorts) {
            fitting {
                if (collected != null) collected.addAll(groups.kept(asMap))
                else groups.kept(finish).each { Object[] row -> out.accept(row) }
            }
        }
        if (collected != null) {
            List<Map<String, Object>> rows = collected
            fitting { plan.host.drop(groups.taken).each { HostStep s -> rows = s.apply(rows) } }
            List<String> fields = plan.outputFields
            rows.each { Map<String, Object> r ->
                Object[] row = new Object[fields.size()]
                for (int c = 0; c < row.length; c++) row[c] = outs[c].of(r[fields[c]])
                out.accept(row)
            }
        }
        profile
    }

    /**
     * An output column: its type, and where its value is among the host steps'. An object for each, and a class for
     * what makes a row of them: a type taken from a list and handed on is a dynamic cast for every value
     * ({@link GroupRows}), and so is each use of a variable that a lambda took from around it.
     */
    @CompileStatic
    private static final class Output {
        private final SqlTypeName type
        private final String zone
        private final int from

        Output(SqlTypeName type, String zone, int from) { this.type = type; this.zone = zone; this.from = from }

        Object of(Object value) { coerce(value, type, zone) }

        Object in(Object[] values) { coerce(values[from], type, zone) }
    }

    /** an output row */
    @CompileStatic
    private static final class Finished implements GroupRows.Made<Object[]> {
        private final Output[] outs

        Finished(Output[] outs) { this.outs = outs }

        Object[] from(Object[] values) {
            Object[] row = new Object[outs.length]
            for (int c = 0; c < row.length; c++) row[c] = outs[c].in(values)
            row
        }
    }

    /** a value the host steps after the first ones know by its name */
    @CompileStatic
    private static final class Named {
        private final String name
        private final int from

        Named(String name, int from) { this.name = name; this.from = from }

        void put(Object[] values, Map<String, Object> row) { row.put(name, values[from]) }
    }

    /** a row for those steps */
    @CompileStatic
    private static final class Mapped implements GroupRows.Made<Map<String, Object>> {
        private final Named[] names

        Mapped(List<Named> names) { this.names = names.toArray(new Named[0]) }

        Map<String, Object> from(Object[] values) {
            Map<String, Object> row = new LinkedHashMap<>()
            for (int c = 0; c < names.length; c++) names[c].put(values, row)
            row
        }
    }

    private static void fitting(Closure work) {
        try {
            work.call()
        } catch (ArithmeticException e) {
            throw new RexToXolve.Refused("whole-number arithmetic that doesn't fit: ${e.message}")
        }
    }

    static Object value(FieldVector v, int r) {
        def o = v.getObject(r)
        if (o != null && v instanceof org.apache.arrow.vector.DateDayVector) return java.time.LocalDate.ofEpochDay(((Integer) o).longValue())
        o instanceof Text ? o.toString() : o
    }

    /**
     * Values in their SQL type's Java form. Integer types are exact (an INTEGER AVG truncates, as
     * in Calcite); floating point keeps Xolve's precision (a SUM over REAL is accumulated in double).
     * Sums are accumulated in double, so an integer one past 2^53 might not be exact, and is refused.
     */
    static Object coerce(Object v, SqlTypeName type, String zone = java.time.ZoneId.systemDefault().id) {
        if (v == null) return null
        switch (type) {
            case SqlTypeName.BOOLEAN: return v instanceof Number ? ((Number) v).intValue() != 0 : v
            case SqlTypeName.INTEGER: return integer((Number) v, Integer.MAX_VALUE, type).intValue()
            case SqlTypeName.TIMESTAMP: return v instanceof Number ? (Object) TimeFn.dateTime(((Number) v).longValue()) : v
            // a moment, with the offset the session's clock has then
            case SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE: case SqlTypeName.TIMESTAMP_TZ:
                return v instanceof Number ? (Object) TimeFn.dateTime(((Number) v).longValue()).toInstant(java.time.ZoneOffset.UTC).atZone(java.time.ZoneId.of(zone)).toOffsetDateTime() : v
            case SqlTypeName.BIGINT: return integer((Number) v, (1L << 53) - 1, type).longValue()
            case SqlTypeName.DATE: return v instanceof Number ? (Object) java.time.LocalDate.ofEpochDay(((Number) v).longValue()) : v    // a day count, computed
            case SqlTypeName.DOUBLE:
            case SqlTypeName.FLOAT: return ((Number) v).doubleValue()
            default: return v
        }
    }

    /** a whole number, if its type can hold it, and a double was able to hold it exactly */
    private static Number integer(Number v, long most, SqlTypeName type) {
        boolean fits = v instanceof Double || v instanceof Float ? Math.abs(v.doubleValue()) <= most || (type == SqlTypeName.INTEGER && v.doubleValue() == (double) Integer.MIN_VALUE)
                : type != SqlTypeName.INTEGER || (v.longValue() >= Integer.MIN_VALUE && v.longValue() <= Integer.MAX_VALUE)
        if (!fits) throw new RexToXolve.Refused("$v as $type: past what ${type == SqlTypeName.INTEGER ? 'an INTEGER holds (CAST a column to BIGINT for more)' : 'Xolve computes exactly'}")
        v
    }
}
