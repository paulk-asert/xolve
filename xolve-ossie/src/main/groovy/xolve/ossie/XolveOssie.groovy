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

import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import org.antlr.v4.runtime.tree.ParseTree
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.calcite.tools.ValidationException
import xolve.Query
import xolve.exec.Backend
import xolve.ossie.OssieExpressionParser.FunctionCallContext
import xolve.ossie.OssieModel.Dataset
import xolve.ossie.OssieModel.Member
import xolve.ossie.OssieModel.Step
import xolve.sql.FileTable
import xolve.sql.ParquetTable
import xolve.sql.RexToXolve
import xolve.sql.XolveSql

import java.nio.file.Path
import java.util.function.Function

/**
 * Questions of an Apache Ossie (incubating) semantic model, answered by Xolve: Ossie's Wide Table Query
 * Interface (its Layer 3), where a query names dimensions, metrics and at most one filter, and the model
 * says what they mean and how its datasets join.
 * <pre>
 *   def ossie = new XolveOssie(OssieModel.load(path)).table('retail.orders', orders).table('retail.customers', customers)
 *   ossie.query(dimensions: ['customers.region'], metrics: ['orders.total_revenue'], filters: ['orders.amount &gt; 100'])
 * </pre>
 * A spike. Each dataset that the metrics aggregate becomes one Xolve SQL query: it, left joined to those of the
 * dimensions and the filter. With several, or a COUNT(DISTINCT ...), the queries' groups are then matched
 * here, in memory, and the metrics evaluated from their parts ({@link Combine}). What the specification
 * rejects is rejected with its error code; what it allows and Xolve can't compute is declined with
 * E_UNSUPPORTED_QUERY and the reason.
 */
@CompileStatic
class XolveOssie {
    final OssieModel model
    /** where the models' sources are tables; it can be shared, with other models or with SQL */
    final XolveSql sql
    Backend backend = Query.backend('auto')

    XolveOssie(OssieModel model, XolveSql sql = new XolveSql()) {
        this.model = model
        this.sql = sql
    }

    /** the table that a dataset's {@code source} names */
    XolveOssie table(String source, Path path) { table(source, new ParquetTable(path)) }

    XolveOssie table(String source, FileTable table) {
        sql.table(source, table)
        this
    }

    @CompileStatic
    static class Answer {
        /** by position: two can have the same name */
        List<String> columns
        List<List<Object>> rows
        /** the Xolve SQL that was run */
        String lowering
    }

    Answer query(String json) {
        def q
        try {
            q = new JsonSlurper().parseText(json)
        } catch (RuntimeException e) {
            throw new OssieException('E_INVALID_QUERY', "not JSON: ${e.message}", e)
        }
        if (!(q instanceof Map)) throw new OssieException('E_INVALID_QUERY', 'a query is an object')
        query((Map<String, Object>) q)
    }

    Answer query(Map<String, Object> q) { answer(lower(q)) }

    /**
     * The answer as the specification's JSON result binding has it (its section 3.8.2), for JsonOutput: {@code columns}, each with
     * its name, expression and name in SQL, and {@code rows}, each a map by name. A column without an alias is named
     * by its whole reference, as the model spells it. Names must differ: {@code E_NAME_COLLISION}, if nothing else is wrong.
     * A date or a time, which the specification leaves open, is an ISO string.
     */
    Map<String, Object> json(Map<String, Object> q) {
        def lowered = lower(q)
        def named = entries(q, 'dimensions', 'field') + entries(q, 'metrics', 'metric')
        List<Map<String, String>> columns = named.collect { Entry e ->
            def m = model.resolveField(e.ref) ?: model.resolveMetric(e.ref)
            String expression = (e.ref.size() == 2 ? [(String) model.datasets[e.ref[0]].yaml.name, m.name] : [m.name]).collect { declared(it) }.join('.')
            [name: e.alias ? e.column : expression, expression: expression, sql_name: e.alias ? e.column : spelling(m.name)]
        } as List<Map<String, String>>
        // equal as they are written, or as identifiers: region and Region
        Map<Object, Integer> seen = [:]
        named.eachWithIndex { Entry e, int i ->
            def before = [columns[i].name, e.alias ? [Expression.normalize(e.alias)] : e.ref].collect { Object key -> seen.putIfAbsent(key, i) }.find { it != null }
            if (before != null) throw new OssieException('E_NAME_COLLISION', "columns ${before + 1} and ${i + 1} are both named ${columns[i].name} in the JSON result binding")
        }
        def rows = answer(lowered).rows.collect { List<Object> row ->
            Map<String, Object> out = [:]
            columns.eachWithIndex { Map<String, String> c, int i -> out[c.name] = row[i] instanceof java.time.temporal.Temporal ? row[i].toString() : row[i] }
            out
        }
        [columns: columns, rows: rows] as Map<String, Object>
    }

    private Answer answer(Lowered lowered) {
        declining {
            lowered.joins.each { checkCardinality(it) }
            // one statement, however many SQL queries it takes: CURRENT_DATE and CURRENT_TIMESTAMP are the same in all of them
            def rows = sql.statement { lowered.metrics == null ? sql.execute(lowered.sql, backend).rows : combine(lowered) } as List<List<Object>>
            new Answer(columns: lowered.columns, rows: rows, lowering: lowered.sql)
        }
    }

    /** section 5.5: the groups of every query, each metric from its parts, a part with no rows for a group having its value for none */
    private List<List<Object>> combine(Lowered lowered) {
        int n = lowered.dimensions
        Map<List<Object>, List<Object>> keys = new LinkedHashMap<>()
        Map<String, Map<List<Object>, Object>> values = [:]
        Map<String, SqlTypeName> types = new LinkedHashMap<>()
        lowered.parts.each { Part p ->
            if (p.distinct) return
            def r = sql.execute(p.sql, backend)
            p.names.eachWithIndex { String name, int i ->
                types[name] = r.plan.types[n + i]
                values[name] = [:]
            }
            Set<List<Object>> seen = new HashSet<>()
            r.rows.each { List<Object> row ->
                def key = normal(row.take(n))
                if (!seen.add(key)) throw OssieException.declined("two groups that compare equal: $key")
                keys.putIfAbsent(key, row.take(n))
                p.names.eachWithIndex { String name, int i -> values[name][key] = row[n + i] }
            }
        }
        lowered.parts.each { Part p ->
            if (!p.distinct) return
            def r = sql.execute(p.sql, backend)
            if (p.distinct == 'PERCENTILE') {
                Map<List<Object>, TreeMap<Object, Long>> counted = [:]
                r.rows.each { List<Object> row ->
                    if (row[n] != null) counted.computeIfAbsent(normal(row.take(n))) { new TreeMap<Object, Long>() }.merge(normal([row[n]])[0], ((Number) row[n + 1]).longValue()) { Long a, Long b -> a + b }
                }
                types[p.names[0]] = p.continuous ? SqlTypeName.DOUBLE : r.plan.types[n]
                values[p.names[0]] = counted.collectEntries { List<Object> key, TreeMap<Object, Long> v -> [(key): percentile(v, p)] } as Map<List<Object>, Object>
                return
            }
            Map<List<Object>, Set<Object>> found = [:]
            r.rows.each { List<Object> row ->
                if (row[n] != null) found.computeIfAbsent(normal(row.take(n))) { new HashSet<Object>() } << normal([row[n]])[0]
            }
            boolean whole = r.plan.types[n] in SqlTypeName.INT_TYPES
            types[p.names[0]] = p.distinct == 'COUNT' || whole ? SqlTypeName.BIGINT : SqlTypeName.DOUBLE
            values[p.names[0]] = found.collectEntries { List<Object> key, Set<Object> v ->
                [(key): p.distinct == 'COUNT' ? (Object) (long) v.size() : whole ? (Object) v.inject(0L) { long a, Object b -> Math.addExact(a, ((Number) b).longValue()) }
                        : (Object) v.inject(0d) { double a, Object b -> a + ((Number) b).doubleValue() }]
            } as Map<List<Object>, Object>
        }
        def metrics = new Combine(types, lowered.metrics, sql.currentTimestamp(), sql.timeZone.id)
        keys.collect { List<Object> key, List<Object> dimensions ->
            def row = types.keySet().collectEntries { String name ->
                def v = values[name]
                [name, v.containsKey(key) ? v[key] : name in lowered.counts ? 0L : null]
            } as Map<String, Object>
            dimensions + metrics.evaluate(row)
        }
    }

    /**
     * A percentile of values, given how often each is there: the one at that place in order, or (continuous)
     * between the two nearest. The fraction is kept as written, as 0.7 * 10 in binary is a little over 7.
     */
    private static Object percentile(TreeMap<Object, Long> counted, Part p) {
        if (p.continuous && !(counted.firstKey() instanceof Number)) throw OssieException.declined('a median or PERCENTILE_CONT of something other than numbers')
        long total = (long) counted.values().sum(0L)
        def sorted = (p.descending ? counted.descendingMap() : counted).entrySet()
        def at = { long place ->
            long passed = 0
            sorted.find { passed += it.value; passed > place }.key
        }
        if (!p.continuous) return at(Math.max(1L, (p.fraction * total).setScale(0, java.math.RoundingMode.CEILING).longValueExact()) - 1)
        def place = p.fraction * (total - 1)
        long below = place.longValue()
        double low = ((Number) at(below)).doubleValue(), between = (place - below).doubleValue()
        between == 0d ? low : low + between * (((Number) at(below + 1)).doubleValue() - low)
    }

    /** values to compare as SQL does, NULLs equal and 0.0 the same as -0.0 */
    private static List<Object> normal(List<Object> values) {
        values.collect { Object v -> v instanceof Double ? (Object) ((double) v + 0d) : v instanceof Float ? (Object) (((Float) v).floatValue() + 0f) : v }
    }

    /** plans a question without running it: throws what asking it would, short of what only the data shows */
    void check(Map<String, Object> q) {
        def lowered = lower(q)
        declining {
            if (lowered.metrics == null) return sql.plan(lowered.sql)
            Map<String, SqlTypeName> types = [:]
            lowered.parts.each { Part p ->
                def planned = sql.plan(p.sql).types
                p.names.eachWithIndex { String n, int i -> types[n] = p.distinct == 'COUNT' ? SqlTypeName.BIGINT : p.continuous ? SqlTypeName.DOUBLE : planned[lowered.dimensions + i] }
            }
            new Combine(types, lowered.metrics, sql.currentTimestamp(), sql.timeZone.id)
        }
    }

    /**
     * What can be asked, for a person or an agent to choose from: the metrics and the dimensions, each as a query
     * names it, with what the model says of it. A metric has the datasets it reaches, whose fields
     * can be its dimensions or in its filter, and if Xolve can't compute it, why. Those the model hides are left out, as it asks;
     * they can still be named.
     */
    Map<String, Object> describe() {
        List<Map<String, Object>> metrics = [], dimensions = []
        def metric = { String reference, Member m ->
            def it = about(reference, m)
            try {
                check([metrics: [reference]] as Map<String, Object>)
            } catch (OssieException e) {
                it.unavailable = e.message - "$e.code: "
            }
            def direction = ((Map<String, Object>) m.yaml.extended_metadata)?.desired_direction
            if (direction) it.desired_direction = direction
            def homes = reference.contains('.') ? [Expression.reference(reference)[0]] : homes(Expression.reference(reference))
            it.reaches = model.datasets.values().findAll { Dataset d -> homes && homes.every { String h -> model.paths(h, d.name).size() == 1 } }.collect { Dataset d -> d.yaml.name }
            metrics << it
        }
        model.datasets.values().each { Dataset d ->
            d.fields.values().each { Member f -> if (!hidden(f) && f.expression != null) dimensions << about("${d.yaml.name}.${f.name}", f) }
            d.metrics.values().each { Member m -> if (!hidden(m)) metric("${d.yaml.name}.${m.name}".toString(), m) }
        }
        model.metrics.values().each { Member m -> if (!hidden(m)) metric(m.name, m) }
        def out = [model: model.name] as Map<String, Object>
        ['description', 'ai_context'].each { if (model.yaml[it]) out[it] = model.yaml[it] }
        out.metrics = metrics
        out.dimensions = dimensions
        out
    }

    private static boolean hidden(Member m) { ((Map<String, Object>) m.yaml.extended_metadata)?.hidden == true }

    private static Map<String, Object> about(String reference, Member m) {
        def out = [name: reference.toString()] as Map<String, Object>
        ['display_name', 'description', 'datatype', 'ai_context'].each { if (m.yaml[it]) out[it] = m.yaml[it] }
        out
    }

    /** the datasets a model's metric aggregates, if it can be told */
    private List<String> homes(List<String> metric) {
        try {
            model.resolveMetric(metric).expression?.aggregates?.collect { home(new Entry(text: metric[0], ref: metric), it) }?.unique() ?: (List<String>) []
        } catch (OssieException ignored) {
            []
        }
    }

    /** what Xolve refuses, as Ossie's way to say so */
    private static <T> T declining(Closure<T> body) {
        try {
            body()
        } catch (OssieException e) {
            throw e
        } catch (Exception e) {
            for (Throwable t = e; t != null; t = t.cause) {
                if (t instanceof RexToXolve.Refused || t instanceof ValidationException || t instanceof UnsupportedOperationException) throw OssieException.declined((t.cause ?: t).message, e)
            }
            throw e
        }
    }

    /**
     * A join would repeat a row, and a sum count it twice, if a dataset that is joined to has a key
     * twice. The model's cardinality is only a claim, so the data is checked.
     */
    private void checkCardinality(Step s) {
        def set = model.datasets[s.to]
        String keys = s.toFields.collect { Expression.quote(it) }.join(', ')
        def twice = sql.execute("SELECT $keys, COUNT(*) AS n FROM ${relation(set, s.toFields as Set)} WHERE ${s.toFields.collect { Expression.quote(it) + ' IS NOT NULL' }.join(' AND ')} GROUP BY $keys HAVING COUNT(*) > 1", backend)
        if (twice.rows) throw OssieException.declined("${set.name} has ${twice.rows.size()} key(s) more than once, against ${s.relationship}'s cardinality")
    }

    // ---- section 3: the query, and section 8: its errors, in order

    @CompileStatic
    private static class Entry {
        String text, column
        /** as the query writes it, if it gives one */
        String alias
        List<String> ref
    }

    @CompileStatic
    static class Lowered {
        List<String> columns
        List<Step> joins
        /** everything that is run */
        String sql
        /** when one query isn't enough: the queries, the metrics in SQL over their parts, and the parts that are 0 for no rows, not NULL */
        List<Part> parts
        List<String> metrics
        Set<String> counts
        int dimensions
    }

    /** one of several queries: a row for each group, of the dimensions and then the parts named; or for a DISTINCT or a PERCENTILE, of each value there, and how often */
    @CompileStatic
    static class Part {
        String home, sql, distinct
        /** a percentile's */
        BigDecimal fraction
        boolean continuous, descending
        List<String> names = []
    }

    private static OssieException invalid(String message) { new OssieException('E_INVALID_QUERY', message) }

    private static List<Entry> entries(Map<String, Object> q, String part, String key) {
        if (!q.containsKey(part)) return []
        if (!(q[part] instanceof List)) throw invalid("$part must be an array")
        ((List) q[part]).collect { Object e ->
            def m = e instanceof Map ? (Map<String, Object>) e : [(key): e] as Map<String, Object>
            def extra = m.keySet() - [key, 'alias']
            if (extra) throw invalid("$part: unsupported property ${extra[0]}")
            if (!(m[key] instanceof CharSequence)) throw invalid("$part: an entry is a reference, or an object with $key and alias")
            String text = m[key].toString()
            def ref = Expression.reference(text)
            if (ref == null) throw invalid("$part: not a reference: $text")
            String alias = null
            if (m.containsKey('alias')) {
                alias = m.alias instanceof CharSequence ? m.alias.toString() : null
                if (alias == null || Expression.reference(alias)?.size() != 1) throw invalid("$part: alias ${m.alias} isn't an identifier")
            }
            new Entry(text: text, ref: ref, alias: alias, column: spelling(alias ?: text))
        }
    }

    /** an identifier as the model declares it, in quotes only if it needs them */
    private static String declared(String name) {
        String value = Expression.normalize(name)
        name.startsWith('"') && value ==~ /[A-Z_][A-Z0-9_]*/ ? value : name
    }

    /** the last identifier as the query spells it, without quotes */
    private static String spelling(String reference) {
        def last = Expression.findAll(new Expression(reference).tree, OssieExpressionParser.QualifiedNameContext)[0].identifier().last().text
        last.startsWith('"') ? Expression.normalize(last) : last
    }

    /** the Xolve SQL for a query, and the joins it makes; throws what section 8 says for one that is wrong */
    Lowered lower(Map<String, Object> q) {
        def extra = q.keySet() - ['dimensions', 'metrics', 'filters']
        if (extra) throw invalid("unsupported key ${extra[0]}")
        def dimensions = entries(q, 'dimensions', 'field'), wanted = entries(q, 'metrics', 'metric')
        if (q.containsKey('filters') && !(q.filters instanceof List)) throw invalid('filters must be an array')
        List<Expression> filters = ((List) (q.filters ?: [])).collect { Object f ->
            if (!(f instanceof CharSequence)) throw invalid('a filter is a string')
            Expression e
            try {
                e = new Expression(f.toString())
            } catch (IllegalArgumentException x) {
                throw new OssieException('E_INVALID_QUERY', x.message, x)
            }
            if (!e.canBeBoolean()) throw invalid("a filter is a condition: $f")
            e
        }
        if (filters.size() > 1) throw new OssieException('E_DEFERRED_MULTIPLE_FILTERS', "the query has ${filters.size()} filters; this version allows at most one")
        if (!dimensions && !wanted) throw new OssieException('E_EMPTY_AGGREGATION_QUERY', 'the query has neither dimensions nor metrics')
        def filter = filters ? filters[0] : null

        def all = (dimensions + wanted).collect { it.ref } + (filter ? filter.references : (List<List<String>>) [])
        all.each { if (model.resolveField(it) == null && model.resolveMetric(it) == null) throw new OssieException('E_NAME_NOT_FOUND', "${it.join('.')} does not resolve") }
        dimensions.each { if (model.resolveField(it.ref) == null) throw new OssieException('E_METRIC_IN_DIMENSIONS', "dimension ${it.text} is a metric") }
        wanted.each { if (model.resolveMetric(it.ref) == null) throw new OssieException('E_FIELD_IN_METRICS', "metric ${it.text} is a field") }
        List<String> filterSets = []
        if (filter) {
            if (filter.aggregates || filter.references.any { model.resolveField(it) == null }) throw new OssieException('E_AGGREGATE_IN_WHERE', "the filter has an aggregate or a metric: ${filter.text}")
            if (filter.windows) throw new OssieException('E_WINDOW_IN_WHERE', "the filter has a window function: ${filter.text}")
            filterSets = filter.references*.get(0).unique()
            if (filterSets.size() > 1) throw new OssieException('E_CROSS_DATASET_FILTER', "the filter reads ${filterSets.join(' and ')}: ${filter.text}")
        }

        // the model's own metrics, whose aggregates can be of several datasets (section 5.2)
        def own = wanted.findAll { it.ref.size() == 1 && model.resolveMetric(it.ref).expression != null }
        own.each {
            def loose = model.resolveMetric(it.ref).expression.loose
            if (loose) throw new OssieException('E_UNAGGREGATED_FINER_GRAIN_REFERENCE', "metric ${it.text} has ${loose[0].join('.')} outside every aggregate")
        }
        own.each { if (model.resolveMetric(it.ref).expression.windows) throw new OssieException('E_DEFERRED_WINDOWED_METRIC', "metric ${it.text} has a window function") }
        own.each { Entry e -> model.resolveMetric(e.ref).expression.aggregates.each { home(e, it) } }

        // the datasets each metric aggregates, and what they reach (section 5.3)
        Map<Entry, List<String>> homes = new LinkedHashMap<>()
        wanted.each { Entry e ->
            homes[e] = e.ref.size() == 2 ? [e.ref[0]] : model.resolveMetric(e.ref).expression?.aggregates?.collect { home(e, it) }?.unique() ?: (List<String>) []
        }
        def reaches = { Entry e, String set -> homes[e].every { model.paths(it, set) } }
        if (wanted) {
            dimensions.each { Entry d ->
                if (!wanted.any { reaches(it, d.ref[0]) }) throw new OssieException('E_NO_PATH', "no metric reaches ${d.ref[0]}, the dataset of dimension ${d.text}; metric ${wanted[0].text} does not")
            }
            dimensions.each { Entry d ->
                def not = wanted.find { !reaches(it, d.ref[0]) }
                if (not) throw new OssieException('E_PARTIAL_DIMENSION_REACHABILITY', "metric ${not.text} does not reach ${d.ref[0]}, the dataset of dimension ${d.text}")
            }
        }
        def sets = dimensions*.ref*.get(0).unique(false)
        List<String> from = wanted ? homes.values().flatten().unique() as List<String> : sets.findAll { String a -> sets.every { model.paths(a, it) } }
        if (!wanted && !from) throw new OssieException('E_NO_ANCHOR', "none of ${sets.join(', ')} reaches the others")
        if (filterSets) {
            def not = from.find { !model.paths(it, filterSets[0]) }
            if (not && (wanted || from.size() == 1)) {
                throw new OssieException('E_UNSUPPORTED_FILTER_PATH', "${wanted ? 'metric ' + homes.find { not in it.value }.key.text : "the anchor $not"} does not reach ${filterSets[0]}, the dataset of the filter")
            }
        }
        if (!wanted && from.size() > 1) throw new OssieException('E_AMBIGUOUS_PATH', "each of ${from.join(', ')} reaches the others")
        Map<String, List<Step>> joins = from.collectEntries { String h ->
            [h, (sets + filterSets).unique(false).collectMany { String to ->
                def paths = model.paths(h, to)
                if (paths.size() > 1) throw new OssieException('E_AMBIGUOUS_PATH', "${paths.size()} paths lead from $h to $to")
                paths[0]
            }.unique()]
        } as Map<String, List<Step>>

        // what is right, but more than this does
        wanted.each { if (!homes[it]) throw OssieException.declined(model.resolveMetric(it.ref).expression == null ? "metric ${it.text} has no portable expression" : "metric ${it.text} has no aggregate") }
        def distinct = wanted.any { Entry e -> aggregates(e.ref).any { byValue(it) } }
        from.size() == 1 && !distinct ? whole(dimensions, wanted, filter, from[0], joins[from[0]]) : parts(dimensions, wanted, filter, joins)
    }

    /** whether an aggregate is worked out here, from each value there is, not by SQL */
    private static boolean byValue(FunctionCallContext c) { c.DISTINCT() || Expression.isPercentile(c) }

    /** a metric's aggregates, those of the dataset's metrics it evaluates among them */
    private List<FunctionCallContext> aggregates(List<String> metric) {
        def e = model.resolveMetric(metric).expression
        if (e == null) throw OssieException.declined("metric ${metric.join('.')} has no portable expression")
        e.aggregates.collectMany { FunctionCallContext c ->
            Expression.name(c) == 'AGG' && metric.size() == 1 ? aggregates(Expression.references(c)[0]) : [c]
        }
    }

    /** the dataset an aggregate of a model's metric belongs to */
    private String home(Entry metric, FunctionCallContext aggregate) {
        def ambiguous = { String why -> new OssieException('E_AMBIGUOUS_MEASURE_GRAIN', "in metric ${metric.text}, $why: ${Expression.source(aggregate)}") }
        List<ParseTree> arguments = new ArrayList<ParseTree>(aggregate.expr())
        if (aggregate.withinGroup() != null) arguments << aggregate.withinGroup()
        def read = arguments.collectMany { Expression.references(it) }*.get(0).unique()
        if (read.size() != 1) throw ambiguous(read ? "the arguments read datasets ${read.join(', ')}" : 'the arguments read no dataset')
        if (aggregate.filterClause() && Expression.references(aggregate.filterClause()).any { it[0] != read[0] }) throw ambiguous('FILTER reads another dataset')
        read[0]
    }

    // ---- section 5: the lowering, for one branch

    /** a dataset as a relation of the fields needed, so that a field of a row with no match is NULL whatever its expression */
    private String relation(Dataset d, Set<String> needed) {
        if (!sql.tables.containsKey(d.source)) throw OssieException.declined("no table registered for ${d.source}, the source of ${d.name}")
        def columns = needed.collect { String n ->
            if (n.startsWith('SOURCE.')) return "${Expression.quote(n.substring(7))} AS ${Expression.quote(n)}"
            def f = d.fields[n]
            if (f.expression == null) throw OssieException.declined("field ${d.name}.$n has no portable expression")
            String e = f.expression.toSql { List<String> ref ->
                if (ref.size() != 1) throw OssieException.declined("field ${d.name}.$n: ${ref.join('.')}")
                Expression.quote(ref[0])
            }
            "$e AS ${Expression.quote(n)}"
        }
        "(SELECT ${columns ? columns.join(', ') : '*'} FROM ${Expression.quote(d.source)}) AS ${Expression.quote(d.name)}"
    }

    /** one query: a dataset, the joins from it, and what {@code items} selects besides the dimensions, all reading fields through the function given */
    private String select(List<Entry> dimensions, Expression filter, String home, List<Step> joins, Closure<List<String>> items, Closure<String> also = null, Closure<String> by = null) {
        Map<String, Set<String>> needed = [:].withDefault { new LinkedHashSet<String>() }
        def field = { List<String> ref ->
            needed[ref[0]] << ref[1]
            "${Expression.quote(ref[0])}.${Expression.quote(ref[1])}".toString()
        }
        List<String> select = dimensions.withIndex().collect { Entry d, int i -> "${field(d.ref)} AS d$i".toString() } + items.call(field)
        List<String> groups = dimensions.collect { field(it.ref) } + (by ? [by.call(field)] : (List<String>) [])
        List<String> where = []
        if (filter) where << filter.toSql { List<String> ref -> field(ref) }
        if (also) where << also.call(field)
        joins.each { Step s ->
            s.fromFields.each { needed[s.from] << it }
            s.toFields.each { needed[s.to] << it }
        }
        def text = new StringBuilder("SELECT ${select.join(', ')}\nFROM ${relation(model.datasets[home], needed[home])}")
        joins.each { Step s ->
            def on = (0..<s.fromFields.size()).collect { int i -> "${Expression.quote(s.from)}.${Expression.quote(s.fromFields[i])} = ${Expression.quote(s.to)}.${Expression.quote(s.toFields[i])}" }
            text << "\nLEFT JOIN ${relation(model.datasets[s.to], needed[s.to])} ON ${on.join(' AND ')}"
        }
        if (where) text << "\nWHERE ${where.join(' AND ')}"
        if (groups) text << "\nGROUP BY ${groups.unique().join(', ')}"
        text.toString()
    }

    /** a name in a dataset's own metric: a field, or a column of the source as source.column */
    private static List<String> inDataset(String dataset, List<String> ref) { [dataset, ref.size() == 1 ? ref[0] : 'SOURCE.' + ref[1]] }

    /** a metric in SQL: {@code aggregate} gives that of an aggregate, with the dataset whose metric it is in (null for the model's) */
    private String metric(List<String> ref, Closure<String> aggregate) {
        String set = ref.size() == 2 ? ref[0] : null
        def e = model.resolveMetric(ref).expression
        if (e == null) throw OssieException.declined("metric ${ref.join('.')} has no portable expression")
        if (set && e.windows) throw OssieException.declined("metric ${ref.join('.')} has a window function")
        if (set && e.aggregates.any { Expression.name(it) == 'AGG' }) throw OssieException.declined("metric ${ref.join('.')} evaluates a measure of its source")
        Expression.toSql(e.tree, { List<String> r ->
            if (set || r.size() != 2 || !model.resolveMetric(r)) throw OssieException.declined("metric ${ref.join('.')} has ${r.join('.')} outside every aggregate")
            '(' + metric(r, aggregate) + ')'
        } as Function<List<String>, String>, { FunctionCallContext c -> aggregate.call(c, set) } as Function<FunctionCallContext, String>)
    }

    /** everything in one query */
    private Lowered whole(List<Entry> dimensions, List<Entry> wanted, Expression filter, String home, List<Step> joins) {
        String text = select(dimensions, filter, home, joins, { Closure<String> field ->
            wanted.withIndex().collect { Entry m, int i ->
                "${metric(m.ref) { FunctionCallContext c, String set -> Expression.toSql(c, reading(field, set), null) }} AS m$i".toString()
            }
        })
        new Lowered(columns: (dimensions + wanted).collect { Entry e -> e.column }, joins: joins, sql: text)
    }

    private static Function<List<String>, String> reading(Closure<String> field, String set) {
        { List<String> r -> field.call(set ? inDataset(set, r) : r) } as Function<List<String>, String>
    }

    /** what a MEDIAN or a percentile is of, its fraction and order put in the part; null if it is written another way */
    private static OssieExpressionParser.ExprContext percentileOf(FunctionCallContext c, String fn, Part part) {
        part.distinct = 'PERCENTILE'
        part.continuous = fn != 'PERCENTILE_DISC'
        if (c.expr().size() != 1) return null
        if (fn == 'MEDIAN') {
            part.fraction = 0.5
            return c.withinGroup() ? null : c.expr(0)
        }
        String p = c.expr(0).text
        if (c.withinGroup()?.sortItem()?.size() != 1 || !(p ==~ /\d*\.?\d+/) || new BigDecimal(p) > 1) return null
        part.fraction = new BigDecimal(p)
        def order = c.withinGroup().sortItem(0)
        part.descending = order.direction?.text?.equalsIgnoreCase('DESC')       // NULLs don't count, wherever they sort
        order.expr()
    }

    /** a query for each dataset aggregated, and one for each DISTINCT, which are grouped by the value too */
    private Lowered parts(List<Entry> dimensions, List<Entry> wanted, Expression filter, Map<String, List<Step>> joins) {
        Map<String, String> names = new LinkedHashMap<>()        // an aggregate, with its dataset, to its part's name
        Map<String, List> found = new LinkedHashMap<>()
        Set<String> counts = []
        def metrics = wanted.collect { Entry m ->
            metric(m.ref) { FunctionCallContext c, String set ->
                String home = set ?: home(m, c)
                String name = names.computeIfAbsent("$set|${Expression.source(c)}".toString()) { "p${names.size()}".toString() }
                found[name] = [home, c, set]
                if (Expression.name(c) == 'COUNT') counts << name
                name
            }
        }
        List<Part> parts = joins.collect { String home, List<Step> steps ->
            def mine = found.findAll { it.value[0] == home && !byValue((FunctionCallContext) it.value[1]) }
            String text = select(dimensions, filter, home, steps, { Closure<String> field ->
                // a DISTINCT's groups come from here too, so there is always something to select
                (mine.collect { String name, List p -> "${Expression.toSql((FunctionCallContext) p[1], reading(field, (String) p[2]), null)} AS $name".toString() } ?: ['COUNT(*) AS n']) as List<String>
            })
            new Part(home: home, sql: text, names: mine.keySet().toList())
        }
        found.findAll { byValue((FunctionCallContext) it.value[1]) }.each { String name, List p ->
            def c = (FunctionCallContext) p[1]
            String fn = Expression.name(c)
            def part = new Part(home: (String) p[0], distinct: fn, names: [name])
            def of = c.DISTINCT() ? (fn in ['COUNT', 'SUM'] && c.expr().size() == 1 ? c.expr(0) : null) : percentileOf(c, fn, part)
            if (of == null) throw OssieException.declined("Xolve doesn't translate ${Expression.source(c)}")
            def value = { Closure<String> field -> Expression.toSql(of, reading(field, (String) p[2]), null) }
            def keep = c.filterClause() ? { Closure<String> field -> Expression.toSql(c.filterClause().expr(), reading(field, (String) p[2]), null) } : null
            String count = part.distinct == 'PERCENTILE' ? ', COUNT(*) AS n' : ''
            part.sql = select(dimensions, filter, part.home, joins[part.home], { Closure<String> field -> ["${value(field)} AS v$count".toString()] }, keep, value)
            parts << part
        }
        new Lowered(columns: (dimensions + wanted).collect { Entry e -> e.column }, joins: joins.values().flatten().unique() as List<Step>, parts: parts, metrics: metrics, counts: counts,
                dimensions: dimensions.size(), sql: (parts*.sql + ["-- then, for each group: ${metrics.join(', ')}".toString()]).join(';\n'))
    }
}
