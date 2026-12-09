package org.apache.xolve

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.xolve.ai.BatchModel
import org.apache.xolve.exec.Backend
import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.exec.TornadoBackend
import org.apache.xolve.expr.Expr
import org.apache.xolve.expr.ExprParser
import org.apache.xolve.memory.DeviceBatch
import org.apache.xolve.ops.*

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
class Query {
    private final List<Path> files
    /** the files' format: Parquet unless the query was made with {@link #files} */
    private org.apache.xolve.io.ScanFormat format = org.apache.xolve.io.ParquetFormat.INSTANCE
    /** the output columns a consumer wants, for a plain scan (see keep); null: all */
    private List<String> wanted
    /** the row groups to read per file (null: every row group of every file) */
    private Map<Path, List<Integer>> rowGroups
    private List<String> columns
    private int batchSize = 64 * 1024
    /** fuse filter + projection + GROUP BY into one kernel pipeline where possible (-Dxolve.fuse=false to compare) */
    boolean fuse = !'false'.equals(System.getProperty('xolve.fuse'))
    private final List<Map<String, Object>> steps = []

    private Query(List<Path> files) { this.files = files }

    static Query parquet(Object... paths) { files(org.apache.xolve.io.ParquetFormat.INSTANCE, paths) }

    /** files of a format (xolve-orc's OrcFormat, say): the files given, and those in directories given */
    static Query files(org.apache.xolve.io.ScanFormat format, Object... paths) {
        List<Path> files = paths.collectMany { Object p ->
            def path = p instanceof Path ? (Path) p : org.apache.xolve.io.XolvePaths.of(p.toString())
            Files.isDirectory(path) ? Files.list(path).withCloseable { s -> s.filter { it.toString().endsWith(format.extension) }.sorted().toList() } : [path]
        } as List<Path>
        if (!files) throw new IllegalArgumentException("No ${format.name} files in ${paths.toList()}")
        def q = new Query(files)
        q.format = format
        q
    }

    org.apache.xolve.io.ScanFormat getFormat() { format }

    Query columns(String... names) { columns = names.toList(); this }

    /** true if the last step is a GROUP BY: a filter on the output can't be added as a step after it */
    boolean isAggregate() { steps && steps.last().kind == 'aggregate' }

    List<Path> getFiles() { files.asImmutable() }

    /** the GROUP BY keys of the last step, if it is an aggregate */
    List<String> getAggregateKeys() { aggregate ? (List<String>) steps.last().keys : null }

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
        q.batchSize = batchSize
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

    /**
     * Any operator, built over the stage before it: the extension point for modules the core
     * doesn't depend on (models from xolve-jitnn, for example).
     */
    Query then(java.util.function.BiFunction<Operator, BufferAllocator, Operator> stage) {
        steps << ([kind: 'custom', stage: stage] as Map<String, Object>)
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
    private List tryFuse(Scan scan, Backend backend, BufferAllocator allocator) {
        int i = 0
        Expr filter = null
        Map<String, Expr> projections = null
        if (i < steps.size() && steps[i].kind == 'filter') filter = (Expr) steps[i++].expr
        if (i < steps.size() && steps[i].kind == 'project') projections = (Map<String, Expr>) steps[i++].exprs
        if (i >= steps.size() || steps[i].kind != 'aggregate') return null
        def keys = (List<String>) steps[i].keys
        def aggs = (List<HashAggregate.Agg>) steps[i].aggs
        if (keys.size() > 1) return null
        if (keys.isEmpty()) return fused(scan, filter, null, null, aggs, projections, backend, allocator, i)
        String key = keys[0]
        def keyExpr = projections == null ? new org.apache.xolve.expr.Col(key) : projections[key]
        if (!(keyExpr instanceof org.apache.xolve.expr.Col) || ((org.apache.xolve.expr.Col) keyExpr).name != key) return null
        def field = scan.outputFields[key]
        if (field == null || !org.apache.xolve.memory.DeviceColumn.isInt32(field.type)) return null
        def range = scan.intRange(key)
        if (range == null || range[1] - range[0] > 4096) return null
        fused(scan, filter, key, range, aggs, projections, backend, allocator, i)
    }

    /** the fused operator, or null if the kernel can't do it (DOUBLE values, a non-device column...) */
    private List fused(Scan scan, Expr filter, String key, int[] range, List<HashAggregate.Agg> aggs,
                       Map<String, Expr> projections, Backend backend, BufferAllocator allocator, int i) {
        List<Expr> values = aggs.collect { HashAggregate.Agg a ->
            a.column == null ? (Expr) null : projections != null && projections.containsKey(a.column) ? projections[a.column]
                    : (Expr) new org.apache.xolve.expr.Col(a.column)
        }
        try {
            [new FusedAggregate(scan, filter, key, range, aggs, values, backend, allocator, batchSize), i + 1]
        } catch (UnsupportedOperationException | IllegalArgumentException ignored) {
            null   // plan it unfused
        }
    }

    private static Expr toExpr(Object o) { o instanceof Expr ? (Expr) o : ExprParser.parse(o.toString()) }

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
                    if (needed != null) { needed.remove((String) step.output); needed << (String) step.input }
                    break
                default:
                    return null
            }
        }
        needed == null ? null : needed.toList()
    }

    Operator build(Backend backend, BufferAllocator allocator) {
        def scan = format.open(files, columns ?: neededColumns(), allocator, batchSize, rowGroups)
        // a leading filter reads only scan columns: the scan may use it to skip what statistics rule out
        if (scan instanceof org.apache.xolve.ops.FilterableScan && steps && steps[0].kind == 'filter') {
            ((org.apache.xolve.ops.FilterableScan) scan).pushFilter((Expr) steps[0].expr)
        }
        Operator op = scan
        int i = 0
        def fused = fuse ? tryFuse(scan, backend, allocator) : null
        if (fused != null) { op = fused[0] as Operator; i = fused[1] as int }
        for (; i < steps.size(); i++) {
            def step = steps[i]
            switch (step.kind) {
                case 'filter':
                    def next = i + 1 < steps.size() ? steps[i + 1] : null
                    Map<String, Expr> projections = null
                    if (next?.kind == 'project') { projections = (Map<String, Expr>) next.exprs; i++ }   // fuse
                    op = new ComputeOperator(op, (Expr) step.expr, projections, backend, allocator)
                    break
                case 'project':
                    op = new ComputeOperator(op, null, (Map<String, Expr>) step.exprs, backend, allocator)
                    break
                case 'enrich':
                    op = new EnrichOperator(op, (String) step.output, (String) step.input, (BatchModel) step.model, allocator)
                    break
                case 'custom':
                    op = ((java.util.function.BiFunction<Operator, BufferAllocator, Operator>) step.stage).apply(op, allocator)
                    break
                case 'aggregate':
                    op = new HashAggregate(op, (List<String>) step.keys, (List<HashAggregate.Agg>) step.aggs, allocator)
                    break
            }
        }
        op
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
