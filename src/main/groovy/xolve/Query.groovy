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

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import xolve.ai.BatchModel
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.expr.ClosureSource
import xolve.expr.Col
import xolve.expr.Expr
import xolve.expr.ExprParser
import xolve.expr.JoinMatch
import xolve.expr.JoinValue
import xolve.expr.Logic
import xolve.expr.Not
import xolve.expr.Rewrites
import xolve.expr.StrPred
import xolve.expr.Cmp
import xolve.expr.Lit
import xolve.expr.IsNull
import xolve.memory.MemoryBudget
import xolve.memory.MemoryBudgetExceeded
import xolve.io.WriteFormat
import xolve.memory.DeviceBatch
import xolve.ops.*

import java.nio.file.Files
import java.nio.file.Path

/**
 * A small fluent plan builder over the operators: what an engine adapter (Spark, Flink, Calcite)
 * would produce from its own plan, and handy from Groovy directly:
 * <pre>
 * Query.parquet('sales')
 *      .filter('price > 10 && qty != null')
 *      .project(region: 'region', revenue: 'price * qty * (1 + tax)')
 *      .aggregate(['region'], sum('revenue'), count())
 *      .execute()
 * </pre>
 * A filter followed by a projection is fused into one kernel.
 */
@CompileStatic
class Query implements Cloneable {
    private final List<Path> files
    /** the files' format: Parquet unless the query was made with {@link #files} */
    private xolve.io.ScanFormat format = xolve.io.ParquetFormat.INSTANCE
    /** the output columns a consumer wants, for a plain scan (see keep); null: all */
    private List<String> wanted
    /** the row groups to read per file (null: every row group of every file) */
    private Map<Path, List<Integer>> rowGroups
    private List<String> columns
    /** the source's columns, when the query reads them all: a SQL table leaves out those Xolve can't take. Null: every one */
    private List<String> sourceColumns
    /** DECIMAL columns read as whole units of 10^-scale, and their scales: by a caller that keeps track of them */
    private Map<String, Integer> decimals = [:]
    private int batchSize = 64 * 1024
    /** this query's memory budget in bytes; null: the default ({@link MemoryBudget#DEFAULT}) */
    private Long memoryLimit
    /** fuse filter + projection + GROUP BY into one kernel pipeline where possible (-Dxolve.fuse=false to compare) */
    boolean fuse = !'false'.equals(System.getProperty('xolve.fuse'))
    private final List<Map<String, Object>> steps = []

    /** the source of a query over another engine's batches (see {@link #from}), else null */
    private Operator source

    private Query(List<Path> files) { this.files = files }

    /**
     * A query over batches another engine produces (Spark's, say): its steps run on the source's
     * columns. Built once ({@link #build} takes the source), and nothing is pruned or pushed into it.
     */
    static Query from(Operator source) {
        def q = new Query([])
        q.source = source
        q
    }

    static Query parquet(Object... paths) { files(xolve.io.ParquetFormat.INSTANCE, paths) }

    /** files of a format (xolve-orc's OrcFormat, say): the files given, and those in directories given */
    static Query files(xolve.io.ScanFormat format, Object... paths) {
        List<Path> files = paths.collectMany { Object p ->
            def path = p instanceof Path ? (Path) p : xolve.io.XolvePaths.of(p.toString())
            Files.isDirectory(path) ? xolve.io.XolvePaths.dataFiles(path, format.extension) : [path]
        } as List<Path>
        if (!files) throw new IllegalArgumentException("No ${format.name} files in ${paths.toList()}")
        def q = new Query(files)
        q.format = format
        q
    }

    xolve.io.ScanFormat getFormat() { format }

    Query columns(String... names) { columns = names.toList(); this }

    /** what a query that names no columns reads; one that does still reads only those it needs */
    Query sourceColumns(List<String> names) { sourceColumns = names; this }

    /**
     * These DECIMAL columns are read as whole units of 10^-scale, BIGINTs: 12.34 as 1234 at scale 2. For a
     * caller that keeps track of the scales, as Xolve SQL does; without it, reading one is refused.
     */
    Query decimals(Map<String, Integer> scales) { decimals = new LinkedHashMap<>(scales); this }

    /** true if the last step is a GROUP BY: a filter on the output can't be added as a step after it */
    boolean isAggregate() { steps && steps.last().kind == 'aggregate' }

    List<Path> getFiles() { files.asImmutable() }

    /** the GROUP BY keys of the last step, if it is an aggregate */
    List<String> getAggregateKeys() { aggregate ? (List<String>) steps.last().keys : null }

    /**
     * Another query with this one's steps so far, to go on from separately: the builder methods change a query and
     * return it, so two consumers of one plan each take a copy. Not for a query over another engine's batches.
     */
    Query copy() {
        if (source != null) throw new IllegalStateException('a query over batches can be run only once, so it has no copies')
        def q = new Query(files)
        q.format = format
        q.wanted = wanted
        q.rowGroups = rowGroups
        q.columns = columns
        q.sourceColumns = sourceColumns
        q.decimals = new LinkedHashMap<>(decimals)
        q.batchSize = batchSize
        q.memoryLimit = memoryLimit
        q.fuse = fuse
        steps.each { q.steps << new LinkedHashMap<String, Object>(it) }
        q
    }

    /** the aggregates of the last step, if it is an aggregate */
    List<HashAggregate.Agg> getAggregates() { aggregate ? (List<HashAggregate.Agg>) steps.last().aggs : null }

    /**
     * The same query over some of its files, to run partitions of it side by side. With aggs, the
     * last step (a GROUP BY) computes those instead: partial aggregates, merged by the caller.
     */
    Query over(List<Path> subset, List<HashAggregate.Agg> aggs = null) {
        over(subset.collectEntries { [it, null] } as Map<Path, List<Integer>>, aggs)
    }

    /**
     * The same query over some row groups of some files (by index; null for a whole file), to run
     * partitions of it side by side; with aggs, as partial aggregates (see above).
     */
    Query over(Map<Path, List<Integer>> slices, List<HashAggregate.Agg> aggs = null) {
        def q = new Query(slices.keySet().toList())
        q.format = format
        q.rowGroups = slices.values().any { it != null } ? new LinkedHashMap<Path, List<Integer>>(slices) : null
        q.columns = columns
        q.sourceColumns = sourceColumns
        q.decimals = decimals
        q.batchSize = batchSize
        q.memoryLimit = memoryLimit
        q.fuse = fuse
        q.wanted = wanted
        q.steps.addAll(steps)
        if (aggs != null) {
            if (!aggregate) throw new IllegalStateException('not an aggregate')
            q.steps[q.steps.size() - 1] = ([kind: 'aggregate', keys: aggregateKeys, aggs: aggs] as Map<String, Object>)
        }
        q
    }

    Query batchSize(int rows) { batchSize = rows; this }

    /**
     * The most memory this query may use: a number of bytes, or a string such as {@code '512m'} or
     * {@code '2g'}. Arrow's allocators count every buffer against it, and a join's build table is
     * charged too; past it the query stops with {@link MemoryBudgetExceeded}, naming the operator.
     * Default: {@code -Dxolve.memory}, or half the machine's memory.
     */
    Query memory(Object budget) { memoryLimit = MemoryBudget.parse(budget); this }

    /** the budget this query runs with, in bytes */
    long getMemoryBudget() { memoryLimit != null ? memoryLimit : MemoryBudget.DEFAULT }

    /**
     * Only these output columns are wanted. For a plain scan (with at most filter steps, which may
     * read other columns) the scan then decodes only these and the filters' columns, instead of every
     * column of the files; a query with projections or a GROUP BY already reads only what it needs,
     * and is unaffected. Its output is then those columns (plus any the filters read).
     */
    Query keep(Collection<String> names) { wanted = names.toList(); this }

    Query filter(Object predicate) { steps << ([kind: 'filter', expr: toExpr(predicate)] as Map<String, Object>); this }

    Query project(Map<String, Object> projections) {
        steps << [kind: 'project', exprs: projections.collectEntries { k, v -> [k, toExpr(v)] }]
        this
    }

    Query enrich(String output, String input, BatchModel model) {
        steps << [kind: 'enrich', output: output, input: input, model: model]
        this
    }

    /** {@code output}: the string column {@code input} in lower case (SQL's LOWER), to filter, group by or return */
    Query lower(String output, String input) { string(output, input, StringFn.LOWER) }

    /** {@code output}: the string column {@code input} in upper case */
    Query upper(String output, String input) { string(output, input, StringFn.UPPER) }

    /** {@code output}: characters of the string column {@code input} from a position counted from 1, {@code length} of them or all the rest (SQL's SUBSTRING) */
    Query substring(String output, String input, int start, Integer length = null) {
        string(output, input, StringFn.substring((long) start, length == null ? null : (Long) length.longValue()))
    }

    /** {@code output}: the string column {@code input} without the spaces at its ends (SQL's TRIM) */
    Query trim(String output, String input) { string(output, input, StringFn.trim()) }

    /** {@code output}: how many characters the string column {@code input} has, an INT (SQL's CHAR_LENGTH) */
    Query length(String output, String input) { string(output, input, StringFn.LENGTH) }

    /** {@code output}: a function of the string column {@code input}: {@link StringFn} has these and REPLACE, SPLIT_PART, RIGHT and POSITION */
    Query string(String output, String input, StringFn function) {
        steps << ([kind: 'string', output: output, inputs: [input], function: function] as Map<String, Object>)
        this
    }

    /** {@code output}: string columns one after the other with {@code separator} between them (SQL's a || ' ' || b): NULL where one is */
    Query concat(String output, String separator, String... columns) {
        if (!columns) throw new IllegalArgumentException("concat: no columns for '$output'")
        List<Object> parts = []
        columns.each { String c ->
            if (parts && separator) parts << separator.getBytes('UTF-8')
            parts << c
        }
        concat(output, parts)
    }

    /** {@code output}: strings one after the other, each a column's name or a constant's UTF-8 bytes */
    Query concat(String output, List<Object> parts) {
        steps << ([kind: 'string', output: output, inputs: ConcatOperator.inputs(parts), parts: parts] as Map<String, Object>)
        this
    }

    /** {@code output}: the INT, BIGINT or DATE column {@code input} as a string (SQL's CAST AS VARCHAR) */
    Query text(String output, String input, NumberText text) {
        steps << ([kind: 'string', output: output, inputs: [input], text: text] as Map<String, Object>)
        this
    }

    /** {@code output}: a vector column of the model's embeddings of the string column {@code input} */
    Query embed(String output, String input, xolve.ai.TextEmbedder model) {
        steps << [kind: 'embed', output: output, input: input, model: model]
        this
    }

    /**
     * Any operator, built over the stage before it: the extension point for modules the core
     * doesn't depend on (models from xolve-jitnn, for example).
     */
    Query then(java.util.function.BiFunction<Operator, BufferAllocator, Operator> stage) {
        steps << ([kind: 'custom', stage: stage] as Map<String, Object>)
        this
    }

    /**
     * A broadcast hash join against a small table: the build query runs once, its rows are laid out
     * for kernels to probe ({@link JoinTable}), and the probe fuses into the filter, projection and
     * aggregation around it, on the CPU or the GPU. Options:
     * <ul>
     *   <li>{@code on}: the key, an INT column: {@code 'region'} (the same name on both sides) or
     *   {@code [region: 'id']} (this side's column: the build side's). Keys may repeat on the
     *   build side (one-to-many): each probe row then comes out once per match;</li>
     *   <li>{@code type}: {@code inner} (the default), {@code left} (build columns NULL where nothing
     *   matches), {@code semi} or {@code anti} (rows with, or without, a match: NOT EXISTS semantics,
     *   so a NULL key is kept by an anti join);</li>
     *   <li>{@code columns}: the build columns to add, a list or {@code [outputName: buildColumn]};
     *   by default every build column but the key;</li>
     *   <li>{@code name}: for plans and errors (default: the build side's file or directory name).</li>
     * </ul>
     * <pre>
     * Query.parquet('sales')
     *      .join(Query.parquet('regions'), on: [region: 'id'], columns: ['weight', 'name'])
     *      .filter('weight > 0.5')
     *      .aggregate(['region'], sum('price'))
     * </pre>
     */
    /**
     * A join against a table built elsewhere ({@link JoinTable#fromRows}, from another engine's
     * broadcast rows): {@code on} names this side's key columns in the table's key order.
     */
    Query join(Map<String, Object> options, JoinTable table) {
        def opts = new LinkedHashMap<String, Object>(options)
        opts.name = table.name
        join(opts, (Query) null)
        def step = steps.last()
        step.table = table
        step.buildKeys = table.keyColumns ?: [table.key]
        if (step.columns == null) step.columns = [:]
        this
    }

    Query join(Map<String, Object> options, Query build) {
        def on = options.on
        if (on == null) throw new IllegalArgumentException('join: give the key, on: column or on: [thisSide: buildSide]')
        List<String> probeKeys = [], buildKeys = []
        def pair = { Object o ->
            if (o instanceof Map) ((Map) o).each { k, v -> probeKeys << k.toString(); buildKeys << v.toString() }
            else { probeKeys << o.toString(); buildKeys << o.toString() }
        }
        if (on instanceof Collection) ((Collection) on).each(pair) else pair(on)
        if (!probeKeys) throw new IllegalArgumentException('join: on: names no columns')
        String type = (options.type ?: 'inner').toString().toLowerCase()
        if (!(type in ['inner', 'left', 'semi', 'anti'])) throw new IllegalArgumentException("join: type $type, not inner, left, semi or anti")
        Map<String, String> columns = null
        if (options.columns instanceof Map) columns = ((Map) options.columns).collectEntries { k, v -> [k.toString(), v.toString()] } as Map<String, String>
        else if (options.columns != null) columns = ((Collection) options.columns).collectEntries { [it.toString(), it.toString()] } as Map<String, String>
        if (columns && type in ['semi', 'anti']) throw new IllegalArgumentException("join: a $type join adds no columns")
        String name = options.name?.toString()
        if (name == null) {
            def first = build.files[0]
            name = first == null ? 'build'                      // another engine's batches, or constant rows
                    : build.files.size() == 1 ? first.fileName.toString().replaceFirst(/\.[^.]+$/, '') : first.parent?.fileName?.toString() ?: 'build'
        }
        steps << ([kind: 'join', build: build, probeKeys: probeKeys, buildKeys: buildKeys, type: type, columns: columns, name: name] as Map<String, Object>)
        this
    }

    /** the build columns a join step adds, output name -> build column (worked out from the build side once) */
    private static Map<String, String> joinColumns(Map<String, Object> step) {
        if (step.type in ['semi', 'anti']) return [:]
        synchronized (step) {
            if (step.columns == null) {
                def build = (Query) step.build
                def names = new RootAllocator().withCloseable { BufferAllocator a ->
                    build.build(new CpuBackend(), a).withCloseable { Operator op -> op.outputFields.keySet().toList() }
                }
                step.columns = names.findAll { !((List<String>) step.buildKeys).contains(it) }.collectEntries { [it, it] }
            }
            (Map<String, String>) step.columns
        }
    }

    /** while a plan is explained: what there is to say about its joins' build sides, which aren't run */
    private List<String> explaining

    /**
     * Where each operator runs, and why a kernel stays on the CPU or a GROUP BY on the JVM, without running
     * the query: a tree, the last operator first. Only files' footers are read. A join's build side isn't run
     * either, and is taken to have one row for a key. (A query {@link #from} batches is used up by this.)
     */
    String explain(Backend backend = backend('auto')) {
        String device = backend.name == 'cpu' ? (TornadoBackend.available() ? 'the CPU' : 'the CPU (no TornadoVM in this JVM)') : "${backend.name}${TornadoBackend.fp64Supported() ? '' : ' (its device has no fp64)'}"
        (["on $device:".toString()] + explained(backend, null).collect { '  ' + it }).join('\n')
    }

    /**
     * The operators whose kernels the backend would run on its device, by name, without running the query (as
     * {@link #explain} works it out): none on the CPU backend, nor where every kernel is too cheap to be worth the device.
     */
    List<String> deviceWork(Backend backend = backend('auto')) {
        def q = (Query) clone()
        q.explaining = []
        new RootAllocator().withCloseable { BufferAllocator allocator ->
            new QueryMemory(allocator, q.memoryBudget).withCloseable { QueryMemory memory ->
                q.build(backend, memory).withCloseable { Operator root ->
                    List<String> names = []
                    onDevice(root, backend, names)
                    names
                }
            }
        } as List<String>
    }

    private static void onDevice(Operator op, Backend backend, List<String> into) {
        def kernel = op instanceof FusedAggregate ? ((FusedAggregate) op).kernel : op instanceof ComputeOperator ? ((ComputeOperator) op).kernel : null
        if (kernel != null && backend.place(kernel).onDevice) into << op.getClass().simpleName
        op.children.each { onDevice(it, backend, into) }
    }

    /**
     * What another engine needs to run this query itself, as xolve-datafusion does when Xolve wouldn't be faster: the
     * steps, read only, and whether the query reads whole files of its own with nothing a caller has set on the scan
     * (row groups, columns, DECIMAL units, another engine's batches).
     */
    List<Map<String, Object>> getStepList() { steps.collect { Collections.unmodifiableMap(new LinkedHashMap<String, Object>(it)) }.asImmutable() }

    boolean isWholeFiles() { source == null && rowGroups == null && columns == null && sourceColumns == null && decimals.isEmpty() }

    /** the output columns a consumer asked for with {@link #keep}, or null */
    List<String> getWanted() { wanted?.asImmutable() }

    /** the operators' lines; {@code fields}, if given, gets the output columns */
    private List<String> explained(Backend backend, Map<String, org.apache.arrow.vector.types.pojo.Field> fields) {
        def q = (Query) clone()
        q.explaining = []
        new RootAllocator().withCloseable { BufferAllocator allocator ->
            new QueryMemory(allocator, q.memoryBudget).withCloseable { QueryMemory memory ->
                q.build(backend, memory).withCloseable { Operator root ->
                    fields?.putAll(root.outputFields)
                    List<String> lines = []
                    describe(root, backend, 0, lines)
                    lines + q.explaining
                }
            }
        } as List<String>
    }

    private static void describe(Operator op, Backend backend, int depth, List<String> into) {
        String where = 'on the JVM'
        if (op instanceof FusedAggregate) where = backend.place(((FusedAggregate) op).kernel).toString()
        else if (op instanceof ComputeOperator) where = ((ComputeOperator) op).kernel == null ? 'passes its columns through' : backend.place(((ComputeOperator) op).kernel).toString()
        else if (op instanceof HashAggregate && ((HashAggregate) op).notFused) where += ", not fused into a kernel: ${((HashAggregate) op).notFused}"
        else if (op instanceof StringPredicateOperator) where += ', as kernels read numbers: once for each distinct string where the file has a dictionary'
        else if (op instanceof ParquetScan && ((ParquetScan) op).pruning) where += ", ${((ParquetScan) op).pruning} by statistics"
        into << "${'  ' * depth}${op.stats.name}: $where".toString()
        op.children.each { describe(it, backend, depth + 1, into) }
    }

    /** a join's build side as a plan needs it, without running it: its columns, and no rows */
    private JoinTable plannedTable(Map<String, Object> step, Backend backend, boolean direct) {
        Map<String, org.apache.arrow.vector.types.pojo.Field> fields = new LinkedHashMap<>()
        def keys = (List<String>) step.buildKeys
        def lines = ((Query) step.build).explained(backend, fields)
        def wanted = step.type in ['semi', 'anti'] ? [:] as Map<String, String> : (Map<String, String>) step.columns ?: fields.keySet().findAll { !keys.contains(it) }.collectEntries { [it, it] } as Map<String, String>
        explaining << "${step.name}, built into a table first (here taken to have one row for each ${keys.join(', ')}):".toString()
        explaining.addAll(lines.collect { '  ' + it })
        def table = JoinTable.fromRows((String) step.name, [], fields, keys, wanted, direct)
        table.planned = true
        table
    }

    /** the build side of a join step, run and laid out once, and shared by every partition of the query */
    private JoinTable joinTable(Map<String, Object> step, Backend backend, boolean direct) {
        if (explaining != null && step.table == null) return plannedTable(step, backend, direct)
        synchronized (step) {
            if (step.table == null) {
                // the build side runs within the probe query's budget, unless it was given its own
                def build = (Query) step.build
                if (build.memoryLimit == null && memoryLimit != null) build.memoryLimit = memoryLimit
                step.table = JoinTable.build((String) step.name, build, (List<String>) step.buildKeys, joinColumns(step), backend, direct)
            }
            (JoinTable) step.table
        }
    }

    /**
     * Keeps the rows a model answers yes for: {@code question} asked of {@code model} about each row's
     * {@code column} (a string). The planner runs the cheap filters first, so the model sees only the
     * rows they keep. Options: {@code column} (required), {@code model} (a {@link SemanticModel},
     * required), {@code threshold} (the probability of yes to keep a row, default 0.5), {@code batch}
     * (texts per model call, default 16), {@code maxCalls} (the model calls this query may make,
     * default 100: past it the query stops with {@link xolve.ai.SemanticBudgetExceeded}),
     * {@code parallel} (batches asked at once, default 1: more only if the model is safe to call
     * from several threads, and never more than its {@code maxParallel}, 4 for remote chat models
     * and 1 for jitLLM), {@code probability} (a FLOAT
     * column with each row's probability of yes, which later steps can read).
     * <pre>
     * Query.parquet('reviews').filter('stars <= 2').semanticFilter(column: 'text', model: judge,
     *         'Is this review about late delivery?')
     * </pre>
     */
    Query semanticFilter(Map<String, Object> options, String question) {
        if (options.column == null || !(options.model instanceof xolve.ai.SemanticModel)) {
            throw new IllegalArgumentException('semanticFilter: give column: and model: (a SemanticModel)')
        }
        steps << ([kind: 'semantic', question: question, column: options.column.toString(), model: options.model,
                   threshold: options.threshold == null ? 0.5d : ((Number) options.threshold).doubleValue(),
                   batch: options.batch == null ? 16 : ((Number) options.batch).intValue(),
                   maxCalls: options.maxCalls == null ? 100 : ((Number) options.maxCalls).intValue(),
                   parallel: parallel(options), probability: options.probability?.toString()] as Map<String, Object>)
        this
    }

    /**
     * Adds a label column: each row's {@code column} (a string) put by {@code model} into one of
     * {@code labels}, the most probable one, or NULL where the model gave no answer among the labels
     * (never a label it didn't give). The planner runs the cheap filters first, so the model sees only
     * the rows they keep. Options: {@code column}, {@code output} (the label column's name),
     * {@code labels} (a list of strings, or a map of each label to what it means, for the prompt:
     * the column still holds the label) and {@code model} (a {@link xolve.ai.SemanticClassifier}),
     * all required; {@code confidence} (a FLOAT column with the label's probability, which later
     * steps can filter on), {@code minProbability} (below it the label is NULL, default 0),
     * {@code batch} (texts per model call, default 16), {@code maxCalls} (default 100: past it the
     * query stops with {@link xolve.ai.SemanticBudgetExceeded}), {@code parallel} (as for
     * {@link #semanticFilter}).
     * <pre>
     * Query.parquet('reviews').filter('stars <= 2')
     *      .semanticClassify(column: 'text', output: 'topic', labels: ['delivery', 'quality', 'price'],
     *                        model: chat, 'What is this review mainly about?')
     *      .aggregate(['topic'], count())
     * </pre>
     */
    Query semanticClassify(Map<String, Object> options, String question) {
        if (options.column == null || options.output == null || !(options.model instanceof xolve.ai.SemanticClassifier)) {
            throw new IllegalArgumentException('semanticClassify: give column:, output:, labels: and model: (a SemanticClassifier)')
        }
        Map<?, ?> described = options.labels instanceof Map ? (Map) options.labels : null
        List<String> labels = (described != null ? described.keySet() : options.labels instanceof Collection ? (Collection) options.labels : [])
                .collect { it?.toString()?.trim() }
        List<String> descriptions = described == null ? null : described.values().collect { it?.toString()?.trim() ?: null }
        if (labels.size() < 2 || labels.any { !it } || labels.toSet().size() != labels.size()) {
            throw new IllegalArgumentException("semanticClassify: labels: two or more distinct, non-blank labels, not ${options.labels}")
        }
        steps << ([kind: 'classify', question: question, column: options.column.toString(), output: options.output.toString(),
                   confidence: options.confidence?.toString(), labels: labels, descriptions: descriptions, model: options.model,
                   minProbability: options.minProbability == null ? 0d : ((Number) options.minProbability).doubleValue(),
                   batch: options.batch == null ? 16 : ((Number) options.batch).intValue(),
                   maxCalls: options.maxCalls == null ? 100 : ((Number) options.maxCalls).intValue(),
                   parallel: parallel(options)] as Map<String, Object>)
        this
    }

    /** a semantic step's batches at once: as asked (default 1, opt-in), capped at the model's most */
    private static int parallel(Map<String, Object> options) {
        int most = Math.max(1, ((xolve.ai.ParallelCalls) options.model).maxParallel)
        if (options.parallel == null) return 1
        int asked = ((Number) options.parallel).intValue()
        if (asked < 1) throw new IllegalArgumentException("parallel: at least 1, not $asked")
        Math.min(asked, most)
    }

    /** the column a semantic filter adds, if any */
    private static List<String> semanticOutputs(Map<String, Object> step) {
        step.probability == null ? [] as List<String> : [(String) step.probability]
    }

    /** the columns a classify step adds */
    private static List<String> classifyOutputs(Map<String, Object> step) {
        ([(String) step.output, (String) step.confidence] - [null]) as List<String>
    }

    /**
     * The k rows with the highest values of a column (lowest with {@code descending: false}), best
     * first: ORDER BY column LIMIT k, for vector search. Its output is its input's columns. Rows
     * with a NULL value are left out, or with {@code nulls} 'first' or 'last' kept there (up to k),
     * as SQL orders them.
     */
    Query topK(int k, String column, boolean descending = true, String nulls = null) {
        steps << ([kind: 'topk', k: k, column: column, descending: descending, nulls: nulls] as Map<String, Object>)
        this
    }

    Query aggregate(List<String> keys, HashAggregate.Agg... aggs) {
        steps << [kind: 'aggregate', keys: keys, aggs: aggs.toList()]
        this
    }

    /**
     * [filter] [project] aggregate over the scan, grouped by one INT column whose range the Parquet
     * statistics give, or by nothing (a global aggregate): one fused kernel pipeline instead of
     * FilterProject + HashAggregate. Returns
     * [operator, index of the next step], or null to plan it unfused.
     */
    /** refuses a step whose whole-number arithmetic might overflow: by its columns' types, or if that isn't enough by their statistics */
    private static void fits(Map<String, Object> step, Map<String, org.apache.arrow.vector.types.pojo.Field> fields, Set<String> scanned, Operator scan) {
        stepExprs(step).each { Expr e ->
            def most = xolve.expr.WholeNumbers.byType(fields)
            try {
                xolve.expr.WholeNumbers.check(e, fields, most)
            } catch (xolve.expr.WholeNumbers.TooLarge t) {
                if (!(scan instanceof xolve.ops.WholeNumberScan)) throw t
                e.columns.findAll { String c -> c in scanned && fields[c]?.type instanceof org.apache.arrow.vector.types.pojo.ArrowType.Int }.each { String c ->
                    Double largest = ((xolve.ops.WholeNumberScan) scan).largest(c)
                    if (largest != null) most[c] = Math.min(most[c], largest)
                }
                xolve.expr.WholeNumbers.check(e, fields, most)
            }
        }
    }

    private List tryFuse(List<Map<String, Object>> steps, Scan scan, Backend backend, BufferAllocator allocator, List<String> why) {
        int i = 0
        Expr filter = null
        Map<String, Expr> projections = null
        boolean passAll = false   // an extend: the input's columns pass through too
        if (i < steps.size() && steps[i].kind == 'filter') filter = (Expr) steps[i++].expr
        if (i < steps.size() && steps[i].kind in ['project', 'extend']) {
            passAll = steps[i].kind == 'extend'
            projections = (Map<String, Expr>) steps[i++].exprs
        }
        if (i >= steps.size() || steps[i].kind != 'aggregate') return null
        def keys = (List<String>) steps[i].keys
        def aggs = (List<HashAggregate.Agg>) steps[i].aggs
        // strings are the JVM's, and the kernel is planned without them
        Set<String> strings = new LinkedHashSet<>()
        ([filter] + (projections == null ? [] : projections.values().toList())).each { Expr e -> if (e != null) stringColumns(e, scan.outputFields, strings) }
        if (strings) return no(why, "the query tests ${strings.join(', ')}, a string, before it")
        if (keys.size() > 1) return no(why, "${keys.size()} keys")
        if (keys.isEmpty()) return fused(scan, filter, null, null, aggs, projections, backend, allocator, i, why)
        String key = keys[0]
        def keyExpr = projections == null ? new xolve.expr.Col(key)
                : projections[key] ?: (passAll ? new xolve.expr.Col(key) : null)
        if (!(keyExpr instanceof xolve.expr.Col) || ((xolve.expr.Col) keyExpr).name != key) return no(why, 'the key is computed, or comes from a join')
        def field = scan.outputFields[key]
        if (field == null || !xolve.memory.DeviceColumn.isInt32(field.type)) return no(why, "the key $key isn't an INTEGER column")
        def range = scan.intRange(key)
        if (range == null) return no(why, "the files' statistics don't say between what values $key is")
        if ((long) range[1] - range[0] > 4096) return no(why, "$key ranges over ${String.format('%,d', (long) range[1] - range[0] + 1)} values, and a kernel has a slot for each, up to 4,097")
        fused(scan, filter, key, range, aggs, projections, backend, allocator, i, why)
    }

    private static List no(List<String> why, String reason) {
        why << reason
        null
    }

    /** how far from 0 an INTEGER expression's values can be, by the scan's statistics (infinite if they don't say); null if it isn't an INTEGER */
    private static Double magnitude(Expr e, Scan scan) {
        if (e instanceof JoinValue) return ((JoinValue) e).table.column(((JoinValue) e).column).type == 'int' ? Double.POSITIVE_INFINITY : null
        // a part of a date or time is at most so much (a month 12, a minute 59); a year, a day count or a difference isn't small
        if (e instanceof xolve.expr.DateFn || e instanceof xolve.expr.LongArith || xolve.expr.TimeFn.isWhole(e) || (e instanceof xolve.expr.Call && ((xolve.expr.Call) e).type == 'long')) return xolve.expr.TimeFn.most(e) ?: Double.POSITIVE_INFINITY
        if (e instanceof xolve.expr.Lit) {
            def v = ((xolve.expr.Lit) e).value
            return v instanceof Integer || (v instanceof Number && ((xolve.expr.Lit) e).type == 'int') ? Math.abs(((Number) v).doubleValue()) : null
        }
        if (e instanceof xolve.expr.Col) {
            String name = ((xolve.expr.Col) e).name
            def field = scan.outputFields[name]
            if (field == null || !xolve.memory.DeviceColumn.isInt32(field.type)) return null
            def range = scan.intRange(name)
            return range == null ? Double.POSITIVE_INFINITY : Math.max(Math.abs((double) range[0]), Math.abs((double) range[1]))
        }
        if (e instanceof xolve.expr.Case) {
            def c = (xolve.expr.Case) e
            def known = (c.values + [c.otherwise]).collect { Expr v -> v == null ? null : magnitude(v, scan) }.findAll { it != null }
            return known ? known.max() : null
        }
        null
    }

    /** the fused operator, or null if the kernel can't do it (DOUBLE values, a non-device column...) */
    private List fused(Scan scan, Expr filter, String key, int[] range, List<HashAggregate.Agg> aggs,
                       Map<String, Expr> projections, Backend backend, BufferAllocator allocator, int i, List<String> why) {
        if (aggs.any { it.fn in HashAggregate.SKETCHES }) return no(why, 'a sketch is kept on the JVM')
        if (aggs.any { it.fn in HashAggregate.SPREADS }) return no(why, 'a variance or standard deviation is worked out in double')
        List<Expr> values = aggs.collect { HashAggregate.Agg a ->
            a.column == null ? (Expr) null : projections != null && projections.containsKey(a.column) ? projections[a.column]
                    : (Expr) new xolve.expr.Col(a.column)
        }
        // the kernel adds up a batch in float: integers only where that is exact (else HashAggregate, in double)
        for (int k = 0; k < values.size(); k++) {
            if (aggs[k].fn == HashAggregate.Fn.COUNT) continue
            Double most = magnitude(values[k], scan)
            if (most != null && most * (aggs[k].fn in [HashAggregate.Fn.SUM, HashAggregate.Fn.AVG] ? batchSize : 1) > (1 << 24)) {
                return no(why, "a kernel adds up in float, and ${aggs[k].fn}(${values[k]}) of whole numbers could pass the 2^24 it is exact to")
            }
        }
        try {
            [new FusedAggregate(scan, filter, key, range, aggs, values, backend, allocator, batchSize), i + 1]
        } catch (UnsupportedOperationException | IllegalArgumentException e) {
            no(why, e.message)   // plan it unfused
        }
    }

    /**
     * The steps as they run: each join becomes a filter (inner, semi, anti) and an extend (the build
     * columns as expressions over the probe), filters move ahead of extends and merge, so a join fuses
     * with the filter, projection and aggregation around it.
     */
    private List<Map<String, Object>> plan(Map<String, org.apache.arrow.vector.types.pojo.Field> scanFields, Backend backend) {
        Set<String> scanColumns = scanFields.keySet()
        List<Map<String, Object>> plan = []
        Set<String> current = new LinkedHashSet<>(scanColumns)   // the columns at this point; null if unknown
        List<String> hidden = []                                 // the planner's key columns (mapped joins)
        // the scan's INT columns that still hold the scan's values here
        Set<String> scanInts = new HashSet<>(scanFields.findAll { k, f -> xolve.memory.DeviceColumn.isInt32(f.type) }.keySet())
        for (def step : steps) {
            switch (step.kind) {
                case 'join':
                    def keys = (List<String>) step.probeKeys
                    keys.each { String k ->
                        if (current != null && !current.contains(k)) throw new IllegalArgumentException("join: no column '$k' on this side, it has $current")
                    }
                    def planned = explaining != null && step.table == null ? joinTable(step, backend, keys.size() == 1 && scanInts.contains(keys[0])) : null
                    def wanted = planned == null ? joinColumns(step) : planned.columns.keySet().collectEntries { [it, it] } as Map<String, String>
                    def clash = current == null ? [] : wanted.keySet().findAll { current.contains(it) }
                    if (clash) throw new IllegalArgumentException("join: ${clash} on both sides; rename with columns: [newName: 'buildColumn']")
                    // one INT key on this side (a scan's INT column, still itself) is probed as it is
                    boolean direct = keys.size() == 1 && scanInts.contains(keys[0])
                    def table = planned ?: joinTable(step, backend, direct)
                    String key = keys[0]
                    if (table.mapped) {
                        // any other key: the build side's id for it, in a column of the planner's own
                        key = "#join${hidden.size()}".toString()
                        hidden << key
                        plan << ([kind: 'keymap', table: table, keys: keys, output: key] as Map<String, Object>)
                        current?.add(key)
                    }
                    Expr match = new JoinMatch(table, new Col(key))
                    if (step.type == 'inner' || step.type == 'semi') plan << ([kind: 'filter', expr: match] as Map<String, Object>)
                    if (step.type == 'anti') plan << ([kind: 'filter', expr: new Not(match)] as Map<String, Object>)
                    if (!table.unique && step.type in ['inner', 'left']) {
                        // one-to-many: the probe rows multiply (a kernel has already dropped an inner join's misses)
                        plan << ([kind: 'expand', table: table, key: key, columns: wanted.keySet().toList(), left: step.type == 'left'] as Map<String, Object>)
                        current?.addAll(wanted.keySet())
                    } else if (wanted) {
                        Map<String, Expr> exprs = wanted.collectEntries { String out, String c -> [out, new JoinValue(table, new Col(key), out)] } as Map<String, Expr>
                        plan << ([kind: 'extend', exprs: exprs] as Map<String, Object>)
                        current?.addAll(wanted.keySet())
                    }
                    break
                case 'project':
                    plan << step
                    current = new LinkedHashSet<>(((Map<String, Expr>) step.exprs).keySet())
                    scanInts.retainAll(((Map<String, Expr>) step.exprs).findAll { String k, Expr e -> e instanceof Col && ((Col) e).name == k }.keySet())
                    break
                case 'aggregate':
                    plan << step
                    scanInts.retainAll((List<String>) step.keys)
                    current = new LinkedHashSet<>((List<String>) step.keys)
                    current.addAll(((List<HashAggregate.Agg>) step.aggs)*.alias)
                    break
                case 'enrich':
                case 'embed':
                case 'string':
                    plan << step
                    current?.add((String) step.output)
                    break
                case 'classify':
                    plan << step
                    current?.addAll(classifyOutputs(step))
                    break
                case 'semantic':
                    plan << step
                    current?.addAll(semanticOutputs(step))
                    break
                case 'custom':
                    plan << step
                    current = null
                    scanInts.clear()
                    break
                default:
                    plan << step
            }
        }
        // the planner's key columns are dropped before the rows go out (a projection or GROUP BY drops them anyway)
        if (hidden && current != null && !(plan && plan.last().kind in ['project', 'aggregate'])) {
            plan << ([kind: 'project', exprs: current.findAll { !hidden.contains(it) }.collectEntries { [it, new Col(it)] }] as Map<String, Object>)
        }
        boolean changed = true
        while (changed) {
            changed = false
            for (int i = 0; i + 1 < plan.size() && !changed; i++) {
                def a = plan[i], b = plan[i + 1]
                if (a.kind == 'string' && b.kind == 'filter' && !((Expr) b.expr).columns.contains(a.output)) {
                    // a filter that doesn't read the new column goes first: fewer to convert, and it fuses or prunes
                    plan[i] = b
                    plan[i + 1] = a
                    changed = true
                } else if (a.kind == 'classify' && b.kind == 'filter' && !((Expr) b.expr).columns.any { it in classifyOutputs(a) }) {
                    // the cheap filter first, unless it reads the labels: the model only sees the rows it keeps
                    plan[i] = b
                    plan[i + 1] = a
                    changed = true
                } else if (a.kind == 'semantic' && b.kind == 'filter' && !((Expr) b.expr).columns.any { it in semanticOutputs(a) }) {
                    // the cheap filter first, unless it reads the probability: the model only sees the rows it keeps
                    plan[i] = b
                    plan[i + 1] = a
                    changed = true
                } else if (a.kind in ['expand', 'keymap'] && b.kind == 'filter') {
                    // conjuncts on probe columns alone run before the rows multiply (or the keys are looked up)
                    def added = a.kind == 'keymap' ? [(String) a.output] : (List<String>) a.columns
                    def parts = Rewrites.conjuncts((Expr) b.expr)
                    def before = parts.findAll { Expr e -> !e.columns.any { it in added } }
                    if (before) {
                        def after = Rewrites.and(parts - before)
                        plan[i] = [kind: 'filter', expr: Rewrites.and(before)] as Map<String, Object>
                        plan[i + 1] = a
                        if (after != null) plan.add(i + 2, [kind: 'filter', expr: after] as Map<String, Object>)
                        changed = true
                    }
                } else if (a.kind == 'extend' && b.kind == 'filter') {
                    // a filter on build columns reads them straight from the build side, before the extend
                    plan[i] = [kind: 'filter', expr: Rewrites.substitute((Expr) b.expr, (Map<String, Expr>) a.exprs)] as Map<String, Object>
                    plan[i + 1] = a
                    changed = true
                } else if (a.kind == 'filter' && b.kind == 'filter') {
                    plan[i] = [kind: 'filter', expr: new Logic('and', (Expr) a.expr, (Expr) b.expr)] as Map<String, Object>
                    plan.remove(i + 1)
                    changed = true
                } else if (a.kind == 'extend' && b.kind == 'extend') {
                    def first = (Map<String, Expr>) a.exprs
                    Map<String, Expr> merged = new LinkedHashMap<>(first)
                    ((Map<String, Expr>) b.exprs).each { String k, Expr e -> merged[k] = Rewrites.substitute(e, first) }
                    plan[i] = [kind: 'extend', exprs: merged] as Map<String, Object>
                    plan.remove(i + 1)
                    changed = true
                } else if (a.kind == 'project' && b.kind == 'filter') {
                    // filters first, over the projection's inputs: they fuse with what follows
                    plan[i] = [kind: 'filter', expr: Rewrites.substitute((Expr) b.expr, (Map<String, Expr>) a.exprs)] as Map<String, Object>
                    plan[i + 1] = a
                    changed = true
                } else if (a.kind == 'project' && b.kind in ['project', 'extend'] && !(b.kind == 'extend' && hostColumns(b))) {
                    // one projection: the second's expressions over the first's inputs (an extend keeps the first's columns)
                    def first = (Map<String, Expr>) a.exprs
                    Map<String, Expr> merged = b.kind == 'extend' ? new LinkedHashMap<String, Expr>(first) : new LinkedHashMap<String, Expr>()
                    ((Map<String, Expr>) b.exprs).each { String k, Expr e -> merged[k] = Rewrites.substitute(e, first) }
                    plan[i] = [kind: 'project', exprs: merged] as Map<String, Object>
                    plan.remove(i + 1)
                    changed = true
                } else if (a.kind == 'extend' && b.kind == 'project' && hostColumns(a)) {
                    // build columns the projection doesn't read aren't added
                    Set<String> read = new HashSet<>()
                    ((Map<String, Expr>) b.exprs).values().each { Expr e -> read.addAll(e.columns) }
                    def exprs = (Map<String, Expr>) a.exprs
                    def used = exprs.findAll { String k, Expr e -> read.contains(k) }
                    if (used.size() < exprs.size()) {
                        if (used) plan[i] = [kind: 'extend', exprs: used] as Map<String, Object>
                        else plan.remove(i)
                        changed = true
                    }
                } else if (a.kind == 'extend' && b.kind == 'project' && !hostColumns(a)) {
                    // the projection computes from the build side directly
                    def first = (Map<String, Expr>) a.exprs
                    plan[i] = [kind: 'project', exprs: ((Map<String, Expr>) b.exprs).collectEntries { String k, Expr e -> [k, Rewrites.substitute(e, first)] }] as Map<String, Object>
                    plan.remove(i + 1)
                    changed = true
                }
            }
        }
        prune(plan)
        plan
    }

    /**
     * Drops what nothing downstream reads: projection and extend outputs (a projection may list
     * columns the scan doesn't decode, since what is read is worked out from what is used).
     */
    private static void prune(List<Map<String, Object>> plan) {
        Set<String> needed = null                              // null: every column
        for (int i = plan.size() - 1; i >= 0; i--) {
            def step = plan[i]
            switch (step.kind) {
                case 'project':
                    def exprs = (Map<String, Expr>) step.exprs
                    if (needed != null) {
                        Set<String> keep = needed
                        exprs = exprs.findAll { String k, Expr e -> keep.contains(k) } as Map<String, Expr>
                        plan[i] = [kind: 'project', exprs: exprs] as Map<String, Object>
                    }
                    needed = new LinkedHashSet<String>()
                    exprs.values().each { Expr e -> needed.addAll(e.columns) }
                    break
                case 'extend':
                    def exprs = (Map<String, Expr>) step.exprs
                    if (needed != null) {
                        Set<String> keep = needed
                        exprs = exprs.findAll { String k, Expr e -> keep.contains(k) } as Map<String, Expr>
                        needed.removeAll(((Map<String, Expr>) step.exprs).keySet())
                        if (exprs) plan[i] = [kind: 'extend', exprs: exprs] as Map<String, Object>
                        else { plan.remove(i); break }
                    }
                    exprs.values().each { Expr e -> needed?.addAll(e.columns) }
                    break
                case 'filter':
                    needed?.addAll(((Expr) step.expr).columns)
                    break
                case 'aggregate':
                    needed = new LinkedHashSet<String>((List<String>) step.keys)
                    ((List<HashAggregate.Agg>) step.aggs).each { HashAggregate.Agg a -> if (a.column != null) needed << a.column }
                    break
                case 'keymap':
                    if (needed != null) { needed.remove((String) step.output); needed.addAll((List<String>) step.keys) }
                    break
                case 'expand':
                    if (needed != null) { needed.removeAll((List<String>) step.columns); needed << (String) step.key }
                    break
                case 'enrich':
                case 'embed':
                    if (needed != null) { needed.remove((String) step.output); needed << (String) step.input }
                    break
                case 'string':
                    if (needed != null) { needed.remove((String) step.output); needed.addAll((List<String>) step.inputs) }
                    break
                case 'classify':
                    if (needed != null) { needed.removeAll(classifyOutputs(step)); needed << (String) step.column }
                    break
                case 'topk':
                    needed?.add((String) step.column)
                    break
                case 'semantic':
                    if (needed != null) { needed.removeAll(semanticOutputs(step)); needed << (String) step.column }
                    break
                default:
                    needed = null
            }
        }
    }

    /** an extend's build columns kernels can't carry (strings, BIGINTs): added on the host */
    private static Map<String, JoinValue> hostColumns(Map<String, Object> step) {
        ((Map<String, Expr>) step.exprs).findAll { String k, Expr e ->
            e instanceof JoinValue && !((JoinValue) e).table.column(((JoinValue) e).column).kernelType
        } as Map<String, JoinValue>
    }

    private static Map<String, Expr> passThrough(Operator op) {
        op.outputFields.keySet().collectEntries { [it, new Col(it)] } as Map<String, Expr>
    }

    /** an extend as a projection: every input column, and the build columns */
    private static Map<String, Expr> extended(Operator op, Map<String, Object> step) {
        passThrough(op) + (Map<String, Expr>) step.exprs
    }

    /** the expressions a step evaluates */
    private static List<Expr> stepExprs(Map<String, Object> step) {
        switch (step.kind) {
            case 'filter': return [(Expr) step.expr]
            case 'project': case 'extend': return ((Map<String, Expr>) step.exprs).values().toList()
        }
        []
    }

    /** the string columns e tests (string predicates, IS NULL on a string column), into {@code into} */
    private static void stringColumns(Expr e, Map<String, org.apache.arrow.vector.types.pojo.Field> fields, Set<String> into) {
        Rewrites.transform(e) { Expr n ->
            def p = asStringPredicate(n, fields)
            if (p != null && fields[p.column]?.type instanceof org.apache.arrow.vector.types.pojo.ArrowType.Utf8) into << p.column
            p == null ? null : n
        }
    }

    private int stringPredicates

    /**
     * e with each string predicate replaced by a test of a planner's INT column (1, 0 or NULL) that a
     * StringPredicateOperator fills on the host, into {@code preds}: what kernels can't read, they
     * read as an INT
     */
    private Expr lowerStrings(Expr e, Map<String, org.apache.arrow.vector.types.pojo.Field> fields, Map<String, StrPred> preds) {
        if (e == null) return null
        Rewrites.transform(e) { Expr n ->
            def p = asStringPredicate(n, fields)
            if (p == null) return null
            String name = "#str${stringPredicates++}".toString()
            preds[name] = p
            (Expr) new Cmp('==', new Col(name), new Lit(1, 'int'))
        }
    }

    private Map<String, Expr> lowerStrings(Map<String, Expr> exprs, Map<String, org.apache.arrow.vector.types.pojo.Field> fields, Map<String, StrPred> preds) {
        exprs == null ? null : exprs.collectEntries { String k, Expr e -> [k, lowerStrings(e, fields, preds)] } as Map<String, Expr>
    }

    /**
     * n as one string predicate, or null: a StrPred; IS [NOT] NULL on a string column; an OR of
     * equalities and INs on one string column (as SQL's IN arrives, expanded), as one IN
     */
    private static StrPred asStringPredicate(Expr n, Map<String, org.apache.arrow.vector.types.pojo.Field> fields) {
        if (n instanceof StrPred) return (StrPred) n
        if (n instanceof IsNull && ((IsNull) n).operand instanceof Col) {
            String c = ((Col) ((IsNull) n).operand).name
            if (fields[c]?.type instanceof org.apache.arrow.vector.types.pojo.ArrowType.Utf8) return new StrPred(c, ((IsNull) n).negated ? 'isnotnull' : 'isnull', [])
        }
        if (n instanceof Logic && ((Logic) n).op == 'or') {
            List<Expr> parts = disjuncts(n)
            if (parts.every { it instanceof StrPred && ((StrPred) it).op in ['==', 'in'] } &&
                    parts.collect { ((StrPred) it).column }.unique().size() == 1) {
                return new StrPred(((StrPred) parts[0]).column, 'in', parts.collectMany { ((StrPred) it).values }.unique())
            }
        }
        null
    }

    private static List<Expr> disjuncts(Expr e) {
        e instanceof Logic && ((Logic) e).op == 'or' ? disjuncts(((Logic) e).left) + disjuncts(((Logic) e).right) : [e]
    }

    private static Expr toExpr(Object o) {
        if (o instanceof Expr) return (Expr) o
        if (o instanceof Closure) return ClosureSource.expr((Closure) o)   // xolve-groovy kept its source
        ExprParser.parse(o.toString())
    }

    static Backend backend(String name) {
        switch (name) {
            case 'cpu': return new CpuBackend()
            case 'gpu':
            case 'tornado':
                if (!TornadoBackend.available()) throw new IllegalStateException('TornadoVM runtime not found: run through the tornado launcher')
                return new TornadoBackend()
            default:
                return TornadoBackend.available() ? new TornadoBackend() : new CpuBackend()
        }
    }

    /**
     * The columns the steps read, worked out backwards from the end (projection pushdown): only
     * those are decoded. Null (every column) when a custom stage could read anything, or nothing
     * at the end narrows the output.
     */
    List<String> neededColumns() {
        // null: every column of the stage's input; a plain scan (filters only) can start from `wanted`
        Set<String> needed = wanted != null && steps.every { it.kind == 'filter' } ? new LinkedHashSet<String>(wanted) : null
        for (int i = steps.size() - 1; i >= 0; i--) {
            def step = steps[i]
            switch (step.kind) {
                case 'aggregate':
                    needed = new LinkedHashSet<String>((List<String>) step.keys)
                    ((List<HashAggregate.Agg>) step.aggs).each { HashAggregate.Agg a -> if (a.column != null) needed << a.column }
                    break
                case 'project':
                    def exprs = (Map<String, Expr>) step.exprs
                    Set<String> refs = new LinkedHashSet<>()
                    exprs.each { String name, Expr e -> if (needed == null || needed.contains(name)) refs.addAll(e.columns) }
                    needed = refs
                    break
                case 'filter':
                    needed?.addAll(((Expr) step.expr).columns)
                    break
                case 'enrich':
                case 'embed':
                    if (needed != null) { needed.remove((String) step.output); needed << (String) step.input }
                    break
                case 'string':
                    if (needed != null) { needed.remove((String) step.output); needed.addAll((List<String>) step.inputs) }
                    break
                case 'classify':
                    if (needed != null) { needed.removeAll(classifyOutputs(step)); needed << (String) step.column }
                    break
                case 'join':
                    if (needed != null) { needed.removeAll(joinColumns(step).keySet()); needed.addAll((List<String>) step.probeKeys) }
                    break
                case 'topk':
                    needed?.add((String) step.column)
                    break
                case 'semantic':
                    if (needed != null) { needed.removeAll(semanticOutputs(step)); needed << (String) step.column }
                    break
                default:
                    return null
            }
        }
        needed == null ? null : needed.toList()
    }

    /**
     * The query's operators, ready to pull batches from, in a memory scope of the query's budget
     * ({@link #memory}) under {@code allocator}: closing the root operator closes the scope.
     */
    Operator build(Backend backend, BufferAllocator allocator) {
        def memory = new QueryMemory(allocator, memoryBudget)
        try {
            memory.wrap(build(backend, memory))
        } catch (Throwable t) {
            def reported = memory.translate(t)
            memory.close()
            throw reported
        }
    }

    private Operator build(Backend backend, QueryMemory memory) {
        // each operator allocates from its own allocator in the query's scope (named after it once built)
        BufferAllocator allocator = null
        def newAllocator = { String kind -> allocator = memory.forOperator(kind) }
        def attach = { Operator o -> memory.attach(allocator, o); o }
        newAllocator('scan')
        List<String> needed = columns ?: neededColumns()
        Operator scan = source != null ? source : attach(format.open(files, needed == null ? sourceColumns : needed, allocator, batchSize, rowGroups))
        if (source == null) {
            if (scan instanceof DecimalScan) ((DecimalScan) scan).readUnits(decimals)
            refuseDecimals(scan.outputFields)
        }
        def steps = plan(scan.outputFields, backend)
        // join tables live outside Arrow's buffers: charged to the budget as estimates
        this.steps.findAll { it.kind == 'join' && it.table != null }.each { Map<String, Object> step ->
            def table = (JoinTable) step.table
            memory.reserve(table.name, table.estimatedBytes())
        }
        // a leading filter reads only scan columns: the scan may use it to skip what statistics rule out
        // (the parts of it that probe a join's build side are left out)
        if (scan instanceof xolve.ops.FilterableScan && steps && steps[0].kind == 'filter') {
            def scanPart = Rewrites.and(Rewrites.conjuncts((Expr) steps[0].expr).findAll { !Rewrites.hasJoin(it) })
            if (scanPart != null) ((xolve.ops.FilterableScan) scan).pushFilter(xolve.expr.Ranges.pruning(xolve.expr.WholeNumbers.resolve(scanPart, scan.outputFields)))
        }
        // string columns a string predicate tests: the scan gives their codes, so each distinct string is tested once
        if (scan instanceof xolve.ops.StringCodeScan) {
            def coded = ((xolve.ops.StringCodeScan) scan).codedColumns
            steps.each { Map<String, Object> s ->
                stepExprs(s).each { Expr e -> stringColumns(e, scan.outputFields, coded) }
                if (s.kind == 'string') coded.addAll(((List<String>) s.inputs).findAll { String c -> scan.outputFields[c]?.type instanceof org.apache.arrow.vector.types.pojo.ArrowType.Utf8 })
            }
        }
        if (scan instanceof xolve.ops.WholeNumberScan) {
            Set<String> bigints = []
            steps.each { Map<String, Object> s ->
                if (s.kind == 'filter') bigints.addAll(((Expr) s.expr).columns)
                // a column that only passes through isn't computed with
                if (s.kind in ['project', 'extend']) ((Map<String, Expr>) s.exprs).each { String name, Expr e -> if (!(e instanceof Col && ((Col) e).name == name)) bigints.addAll(e.columns) }
            }
            bigints.retainAll { String c -> scan.outputFields[c] != null && xolve.expr.WholeNumbers.isBigint(scan.outputFields[c]) }
            if (bigints) ((xolve.ops.WholeNumberScan) scan).computeWith(bigints)
        }
        Set<String> scanned = new HashSet<>(scan.outputFields.keySet())           // still the scan's own columns, whose statistics say how large they are
        Operator op = scan
        int i = 0
        // the fused aggregate takes a filter and a projection of the scan's columns
        for (int k = 0; k < Math.min(2, steps.size()) && steps[k].kind in ['filter', 'project', 'extend'] && (k == 0 || steps[0].kind == 'filter'); k++) fits(steps[k], scan.outputFields, scanned, scan)
        List<String> notFused = []
        def fused = fuse && scan instanceof Scan ? tryFuse(steps, (Scan) scan, backend, newAllocator('aggregate'), notFused) : null
        if (!fuse) notFused << 'fusing is turned off'
        else if (!(scan instanceof Scan)) notFused << "its rows don't come from files"
        else if (!notFused) notFused << 'other steps come between it and the scan'
        if (fused != null) { op = attach(fused[0] as Operator); i = fused[1] as int; computeWith(op, steps, i) }
        for (; i < steps.size(); i++) {
            def step = steps[i]
            newAllocator((String) step.kind)
            fits(step, op.outputFields, scanned, scan)
            if (step.kind == 'filter' && i + 1 < steps.size()) fits(steps[i + 1], op.outputFields, scanned, scan)       // they may fuse
            if (step.kind == 'project') scanned.retainAll(((Map<String, Expr>) step.exprs).findAll { String k, Expr e -> e instanceof Col && ((Col) e).name == k }.keySet())
            else if (step.kind == 'extend') scanned.removeAll(((Map<String, Expr>) step.exprs).keySet())
            else if (step.kind == 'aggregate') scanned.retainAll((List<String>) step.keys)
            else if (step.kind != 'filter') { scanned.remove(step.output); if (step.columns instanceof Collection) scanned.removeAll((Collection) step.columns) }
            switch (step.kind) {
                case 'filter':
                    def next = i + 1 < steps.size() ? steps[i + 1] : null
                    Map<String, Expr> projections = null
                    if (next?.kind == 'project') { projections = (Map<String, Expr>) next.exprs; i++ }   // fuse
                    else if (next?.kind == 'extend' && !hostColumns(next)) { projections = extended(op, next); i++ }
                    Map<String, StrPred> preds = [:]
                    def before = op
                    Expr condition = lowerStrings((Expr) step.expr, op.outputFields, preds)
                    projections = lowerStrings(projections, op.outputFields, preds)
                    if (preds) {
                        op = attach(new StringPredicateOperator(op, preds, allocator))
                        newAllocator('filter')
                        if (projections == null) projections = passThrough(before)   // the predicates' columns stay the planner's
                    }
                    op = attach(new ComputeOperator(op, condition, projections, backend, allocator))
                    break
                case 'project':
                    Map<String, StrPred> preds = [:]
                    def exprs = lowerStrings((Map<String, Expr>) step.exprs, op.outputFields, preds)
                    if (preds) { op = attach(new StringPredicateOperator(op, preds, allocator)); newAllocator('project') }
                    op = attach(new ComputeOperator(op, null, exprs, backend, allocator))
                    break
                case 'extend':
                    def host = hostColumns(step)
                    Map<String, StrPred> preds = [:]
                    def kernelSide = lowerStrings(((Map<String, Expr>) step.exprs).findAll { String k, Expr e -> !host.containsKey(k) }, op.outputFields, preds)
                    def passing = passThrough(op)
                    if (preds) { op = attach(new StringPredicateOperator(op, preds, allocator)); newAllocator('extend') }
                    if (kernelSide) op = attach(new ComputeOperator(op, null, passing + kernelSide, backend, allocator))
                    if (host) {
                        if (kernelSide) newAllocator('join columns')
                        op = attach(new JoinColumnsOperator(op, host, allocator))
                    }
                    break
                case 'keymap':
                    op = attach(new JoinKeyOperator(op, (JoinTable) step.table, (List<String>) step.keys, (String) step.output, allocator))
                    break
                case 'expand':
                    op = attach(new JoinExpandOperator(op, (JoinTable) step.table, (String) step.key, (List<String>) step.columns, (boolean) step.left, allocator))
                    break
                case 'enrich':
                    op = attach(new EnrichOperator(op, (String) step.output, (String) step.input, (BatchModel) step.model, allocator))
                    break
                case 'embed':
                    op = attach(new EmbedOperator(op, (String) step.output, (String) step.input, (xolve.ai.TextEmbedder) step.model, allocator))
                    break
                case 'string':
                    op = attach(step.parts != null ? new ConcatOperator(op, (String) step.output, (List<Object>) step.parts, allocator)
                            : step.text != null ? new NumberTextOperator(op, (String) step.output, ((List<String>) step.inputs)[0], (NumberText) step.text, allocator)
                            : new StringFunctionOperator(op, (String) step.output, ((List<String>) step.inputs)[0], (StringFn) step.function, allocator))
                    break
                case 'custom':
                    op = attach(((java.util.function.BiFunction<Operator, BufferAllocator, Operator>) step.stage).apply(op, allocator))
                    break
                case 'classify':
                    op = attach(new SemanticClassifyOperator(op, (String) step.column, (String) step.output, (String) step.confidence,
                            (String) step.question, (List<String>) step.labels, (List<String>) step.descriptions,
                            (xolve.ai.SemanticClassifier) step.model,
                            (double) step.minProbability, (int) step.batch, (int) step.maxCalls, (int) step.parallel, allocator))
                    break
                case 'semantic':
                    op = attach(new SemanticFilterOperator(op, (String) step.column, (String) step.question,
                            (xolve.ai.SemanticModel) step.model, (double) step.threshold, (int) step.batch, (int) step.maxCalls,
                            (int) step.parallel, (String) step.probability, allocator))
                    break
                case 'topk':
                    op = attach(new TopKOperator(op, (String) step.column, (int) step.k, (boolean) step.descending, (String) step.nulls, allocator))
                    break
                case 'aggregate':
                    def aggregate = new HashAggregate(op, (List<String>) step.keys, (List<HashAggregate.Agg>) step.aggs, allocator)
                    aggregate.notFused = notFused[0]
                    op = attach(aggregate)
                    computeWith(op, steps, i + 1)
                    break
            }
        }
        op
    }

    /** a DECIMAL whose scale nobody keeps would be computed with as another number: 12.34 as 1234 */
    static void refuseDecimals(Map<String, org.apache.arrow.vector.types.pojo.Field> fields) {
        def d = fields.values().find { it.type instanceof org.apache.arrow.vector.types.pojo.ArrowType.Decimal }
        if (d == null) return
        def t = (org.apache.arrow.vector.types.pojo.ArrowType.Decimal) d.type
        throw new UnsupportedOperationException("column '${d.name}' is a DECIMAL(${t.precision},${t.scale}): Xolve SQL computes with it exactly, " +
                "but this query's numbers are floating point (a query that doesn't need it can name the columns it does)")
    }

    /** the BIGINTs of an aggregate's result (a COUNT, a MAX) that the steps straight after it compute with, as kernels read them */
    private static void computeWith(Operator aggregate, List<Map<String, Object>> steps, int next) {
        for (int k = next; k < steps.size() && steps[k].kind in ['filter', 'project', 'extend']; k++) {
            // a column that keeps its name passes through; under another name, a kernel copies it
            def exprs = steps[k].kind == 'filter' ? [(Expr) steps[k].expr] : ((Map<String, Expr>) steps[k].exprs).findAll { String name, Expr e -> !(e instanceof Col && ((Col) e).name == name) }.values()
            exprs.each { Expr e ->
                e.columns.each { String c ->
                    def f = aggregate.outputFields[c]
                    if (f != null && xolve.expr.WholeNumbers.isBigint(f)) aggregate.outputFields[c] = xolve.memory.DeviceColumn.int64(c, f.nullable)
                }
            }
        }
    }

    /**
     * Runs the query and writes its rows to files, batch by batch (the rows are never collected).
     * {@code target}: a file (its name ending in the format's extension) or a directory, written as
     * {@code part-00000.parquet}, {@code part-00001.parquet}... (replacing the directory's files of that
     * format; see parallel, below). Any path {@link xolve.io.XolvePaths} knows: a local file, or an object store's
     * through xolve-opendal. Options:
     * <ul>
     *   <li>{@code format}: a {@link WriteFormat} (default Parquet; ORC is xolve-orc's OrcFormat);</li>
     *   <li>{@code rowsPerFile}: in a directory, start a new file after about this many rows (at a
     *   batch boundary);</li>
     *   <li>{@code parallel}: in a directory, writers side by side (default: one per core), each over
     *   a contiguous run of row groups or stripes, writing {@code part-PPPPP-KKKKK} files, so the
     *   directory read back is in the query's order. A query ending in a GROUP BY is written by one
     *   writer;</li>
     *   <li>the format's own, such as {@code compression} (Parquet: snappy by default).</li>
     * </ul>
     * A local file is written under a temporary name and renamed into place when complete, so a
     * reader never sees half a file; an object store's object appears only once it is complete anyway.
     * A query with no rows still writes one file, so the schema is there.
     */
    WriteResult write(Map<String, Object> options = [:], Object target, Backend backend = backend('auto')) {
        def opts = new LinkedHashMap<String, Object>(options)
        def format = (WriteFormat) (opts.remove('format') ?: xolve.io.ParquetFormat.INSTANCE)
        long rowsPerFile = opts.containsKey('rowsPerFile') ? ((Number) opts.remove('rowsPerFile')).longValue() : Long.MAX_VALUE
        Path path = target instanceof Path ? (Path) target : xolve.io.XolvePaths.of(target.toString())
        boolean single = path.fileName != null && path.fileName.toString().endsWith(format.extension)
        int parallel = opts.containsKey('parallel') ? ((Number) opts.remove('parallel')).intValue() : single ? 1 : Runtime.runtime.availableProcessors()
        if (single && rowsPerFile != Long.MAX_VALUE) throw new IllegalArgumentException('rowsPerFile needs a directory to write to')
        if (single && parallel > 1) throw new IllegalArgumentException('parallel needs a directory to write to')
        if (single) {
            if (path.parent != null) Files.createDirectories(path.parent)
        } else {
            Files.createDirectories(path)
            Files.list(path).withCloseable { st -> st.filter { it.fileName.toString().endsWith(format.extension) }.toList() }.each { Files.delete(it) }
        }
        // a GROUP BY can't be split: each partition would write partial groups
        List<Query> parts = single || parallel <= 1 || steps.any { it.kind == 'aggregate' } ? [this] : partitions(parallel)
        if (parts.size() == 1) return parts[0].writeFiles(path, single, null, format, opts, rowsPerFile, backend)
        long start = System.nanoTime()
        def pool = java.util.concurrent.Executors.newFixedThreadPool(parts.size())
        try {
            def futures = parts.withIndex().collect { Query q, int p ->
                pool.submit({ -> q.writeFiles(path, false, p, format, opts, rowsPerFile, backend) } as java.util.concurrent.Callable<WriteResult>)
            }
            List<WriteResult> results = futures.collect { it.get() }
            new WriteResult(results.collectMany { it.files }, (long) results.sum { it.rows }, System.nanoTime() - start, results[0].profile)
        } catch (java.util.concurrent.ExecutionException e) {
            throw e.cause
        } finally {
            pool.shutdownNow()
        }
    }

    /**
     * The query as up to {@code n} queries over contiguous runs of its files' row groups, to run side by side, as
     * {@link #write} does: the rows of all of them are the query's. A query with a GROUP BY is not split, as each part
     * would have partial groups.
     */
    List<Query> slices(int n) { n <= 1 || steps.any { it.kind == 'aggregate' } ? [this] : partitions(n) }

    /**
     * The query over contiguous runs of its units (row groups, stripes), about equal in size: in
     * order, so files written from them in order hold the rows in the query's order.
     */
    private List<Query> partitions(int n) {
        List<List<Object>> units = []   // [file, unit, bytes]
        for (Path f : files) {
            long[] bytes = format.unitBytes(f)
            List<Integer> allowed = rowGroups == null ? null : rowGroups[f]
            for (int u = 0; u < bytes.length; u++) if (allowed == null || allowed.contains(u)) units << ([f, u, bytes[u]] as List<Object>)
        }
        if (units.size() < 2) return [this]
        n = Math.min(n, units.size())
        long total = (long) units.sum { (long) it[2] }
        List<Map<Path, List<Integer>>> slices = []
        Map<Path, List<Integer>> current = new LinkedHashMap<>()
        long acc = 0
        units.eachWithIndex { List<Object> unit, int k ->
            ((List<Integer>) current.computeIfAbsent((Path) unit[0]) { [] }) << (int) unit[1]
            acc += (long) unit[2]
            int left = units.size() - k - 1
            // close a slice at its share of the bytes, or when every remaining slice needs its own unit
            if (slices.size() < n - 1 && (acc >= total * (slices.size() + 1) / n || left == n - 1 - slices.size())) {
                slices << current
                current = new LinkedHashMap<>()
            }
        }
        if (current) slices << current
        slices.collect { over(it) }
    }

    /** writes this query's rows to one file, or to files in a directory (partition: in their names) */
    private WriteResult writeFiles(Path path, boolean single, Integer partition, WriteFormat format, Map<String, Object> opts,
                                   long rowsPerFile, Backend backend) {
        def nameOf = { int k ->
            partition == null ? String.format('part-%05d%s', k, format.extension) : String.format('part-%05d-%05d%s', partition, k, format.extension)
        }
        new RootAllocator().withCloseable { BufferAllocator allocator ->
            build(backend, allocator).withCloseable { Operator root ->
                long start = System.nanoTime()
                List<Path> files = []
                long rows = 0
                WriteFormat.BatchWriter writer = null
                Path writing = null
                def finish = {
                    writer.close()
                    rows += writer.rows
                    files << place(writing, single ? path : path.resolve(nameOf(files.size())))
                    writer = null
                }
                def open = {
                    def finalName = single ? path : path.resolve(nameOf(files.size()))
                    writing = xolve.io.XolvePaths.isLocal(finalName) ? finalName.resolveSibling(".${finalName.fileName}.inprogress") : finalName
                    writer = format.create(writing, root.outputFields, opts)
                }
                try {
                    DeviceBatch b
                    while ((b = root.next()) != null) {
                        if (writer == null) open()
                        writer.write(b)
                        if (writer.rows >= rowsPerFile) finish()
                    }
                    if (writer == null && files.isEmpty() && (partition == null || partition == 0)) open()
                    if (writer != null) finish()
                } catch (Throwable t) {
                    try { writer?.close() } catch (Throwable ignored) {}
                    if (writing != null && writing.fileName.toString().endsWith('.inprogress')) Files.deleteIfExists(writing)
                    throw t
                }
                new WriteResult(files, rows, System.nanoTime() - start, root)
            }
        }
    }

    WriteResult write(Object target, Backend backend) { write([:], target, backend) }

    /** a finished file into its place: renamed (atomically where the file system can) from its temporary name */
    private static Path place(Path written, Path target) {
        if (written == target) return target
        try {
            Files.move(written, target, java.nio.file.StandardCopyOption.ATOMIC_MOVE, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
        } catch (java.nio.file.AtomicMoveNotSupportedException ignored) {
            Files.move(written, target, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
        }
        target
    }

    /** the result by column, for a join to build its table from: no map for each row */
    JoinTable.Columns byColumn(Backend backend) {
        new RootAllocator().withCloseable { BufferAllocator allocator ->
            build(backend, allocator).withCloseable { Operator root ->
                def all = new JoinTable.Columns(new LinkedHashMap<>(root.outputFields))
                DeviceBatch b
                while ((b = root.next()) != null) all.add(b)
                all
            }
        }
    }

    Result execute(Backend backend = backend('auto'), int limit = Integer.MAX_VALUE) {
        new RootAllocator().withCloseable { BufferAllocator allocator ->
            build(backend, allocator).withCloseable { Operator root ->
                long start = System.nanoTime()
                List<Map<String, Object>> rows = []
                DeviceBatch b
                while ((b = root.next()) != null) {
                    if (rows.size() < limit) rows.addAll(Result.rowsOf(b, limit - rows.size()))
                }
                new Result(rows, System.nanoTime() - start, root, backend.name)
            }
        }
    }
}
