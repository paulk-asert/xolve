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
package xolve.datafusion

import groovy.transform.CompileStatic
import groovy.transform.TupleConstructor
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.datafusion.ExecutionPlan
import org.apache.datafusion.ScanArgs
import org.apache.datafusion.SessionContext
import org.apache.datafusion.TableProvider
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.datafusion.protobuf.LogicalExprNode
import xolve.Query
import xolve.ops.HashAggregate
import xolve.ops.ParquetScan
import xolve.expr.Expr
import xolve.expr.Logic
import xolve.exec.Backend
import xolve.memory.Compaction
import xolve.memory.DeviceBatch
import xolve.ops.Operator

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import java.util.function.Supplier

/**
 * Xolve tables for Apache DataFusion (DataFusion Java). DataFusion plans the SQL and runs what it
 * runs (joins, strings, window functions...); the tables it reads are Xolve queries, so the scan
 * and the numeric work (filters, arithmetic, GROUP BY, fused, on the GPU or the CPU) happen in Xolve:
 * <pre>
 *   def ctx = new SessionContext()
 *   XolveTables.register(ctx, 'sales', { Query.parquet(dir) })                       // a Parquet scan by Xolve
 *   XolveTables.register(ctx, 'revenue', { Query.parquet(dir).filter(...).aggregate(...) })   // a whole Xolve query
 *   ctx.sql('SELECT r.region, r.revenue, n.name FROM revenue r JOIN names n ...').collect(allocator)
 * </pre>
 * Each scan builds the query afresh (DataFusion may scan a table more than once) and streams its
 * batches to DataFusion: the selected rows of each Xolve batch are compacted, on raw memory, into
 * new vectors of the allocator DataFusion supplies (new ones for every batch: DataFusion may hold
 * earlier batches); DataFusion Java hands them to Rust through the Arrow C Data Interface. Only
 * the columns DataFusion asks for are handed over (projection pushdown), and the filters Xolve can
 * evaluate run in Xolve's kernels before any row crosses (filter pushdown, INEXACT: DataFusion
 * re-checks; see {@link DataFusionFilters}).
 */
@CompileStatic
class XolveTables {
    /** rows and batches handed to DataFusion, for demos and tests */
    static final AtomicLong rowsOut = new AtomicLong(), batchesOut = new AtomicLong(), scans = new AtomicLong()
    /** the filters each scan ran in Xolve (as Xolve's IR), for demos and tests */
    static final List<String> pushed = Collections.synchronizedList([])
    /** false: push no filters (to measure what pushdown saves) */
    static volatile boolean pushdown = true

    /** partitions by default: one per core, at most one per row group */
    static final int DEFAULT_PARTITIONS = Runtime.runtime.availableProcessors()

    /**
     * A Xolve query as DataFusion table {@code name}. DataFusion Java scans a Java table as one
     * partition, on one thread, so with several partitions the table is one Xolve table per group of
     * row groups ({@code name__xolve_p0}, ...) under a {@code UNION ALL} view called {@code name}:
     * DataFusion runs a union's inputs as separate partitions, side by side, and pushes projections
     * and filters through it into each. If the query ends in a GROUP BY, each partition computes
     * partial aggregates and the view merges them (an AVG travels as a SUM and a COUNT); a GROUP BY with a variance or a sketch is one partition.
     */
    static void register(SessionContext ctx, String name, Supplier<Query> query, Backend backend = Query.backend('auto'),
                         int partitions = DEFAULT_PARTITIONS) {
        def sample = query.get()
        if (handBack) {
            String why = handedBack(ctx, name, sample, backend)
            if (why != null) { decisions[name] = why; return }
        }
        registerWithXolve(ctx, name, query, sample, backend, partitions)
    }

    /**
     * Hand the work to DataFusion where Xolve wouldn't be faster: DataFusion is a fast CPU engine, and a Xolve scan or a
     * CPU kernel in front of it costs it time (§5n of DESIGN.md: 2 to 3.5 times as long); Xolve earns its place with work
     * on the GPU. False: every table is Xolve's, as asked (-Dxolve.datafusion.handBack=false).
     */
    static volatile boolean handBack = !'false'.equals(System.getProperty('xolve.datafusion.handBack'))

    /** who runs each table registered, and why: "DataFusion: ..." or "Xolve: ..." */
    static final Map<String, String> decisions = Collections.synchronizedMap(new LinkedHashMap<String, String>())

    /**
     * Registers {@code name} as DataFusion's own, its files read by DataFusion and the query as a view over them,
     * if nothing in it would run on the device and DataFusion can run all of it; returns why, or null where Xolve
     * keeps it (and then says why in {@link #decisions}).
     */
    private static String handedBack(SessionContext ctx, String name, Query query, Backend backend) {
        List<String> device = query.deviceWork(backend)
        if (device) {
            decisions[name] = "Xolve: ${device.join(', ')} would run on the device (${backend.name})".toString()
            return null
        }
        String why = null, sql = null, path = null
        if (!(query.format instanceof xolve.io.ParquetFormat)) why = "its ${query.format.name} files are read by Xolve"
        else if (!query.wholeFiles) why = 'it reads parts of its files, or as a caller set them up'
        else if ((path = onePath(query.files)) == null) why = 'its files are not one file or one directory DataFusion can read'
        else {
            try {
                sql = DataFusionSql.sql(query, "${name}__parquet")
            } catch (DataFusionSql.Unsupported u) {
                why = "DataFusion has no SQL here for ${u.message}"
            }
        }
        if (why != null) {
            decisions[name] = "Xolve: nothing on the device, but $why".toString()
            return null
        }
        boolean plain = query.stepList.isEmpty() && query.wanted == null
        ctx.registerParquet(plain ? name : "${name}__parquet".toString(), path)
        if (!plain) {
            new RootAllocator().withCloseable { BufferAllocator a ->
                ctx.sql("CREATE VIEW ${quote(name)} AS $sql").withCloseable { df -> df.collect(a).close() }
            }
        }
        "DataFusion: nothing would run on the device (${backend.name}), and DataFusion reads and computes faster on the CPU${plain ? '' : ': its files, and the query as a view'}".toString()
    }

    /** the one file, or the one local directory whose data files are exactly these, else null */
    private static String onePath(List<Path> files) {
        if (files.any { it.fileSystem != java.nio.file.FileSystems.default }) return null
        if (files.size() == 1) return files[0].toAbsolutePath().toString()
        def dir = files[0].parent
        if (files.any { it.parent != dir }) return null
        def all = xolve.io.XolvePaths.dataFiles(dir, xolve.io.ParquetFormat.INSTANCE.extension)
        all*.toAbsolutePath().toSet() == files*.toAbsolutePath().toSet() ? dir.toAbsolutePath().toString() : null
    }

    private static void registerWithXolve(SessionContext ctx, String name, Supplier<Query> query, Query sample, Backend backend,
                                          int partitions) {
        if (!handBack) decisions[name] = 'Xolve: as asked (XolveTables.handBack is off)'
        List<Map<Path, List<Integer>>> groups = split(sample.files, partitions, sample.format)
        // the parts of a variance or a sketch can't be added up: one partition computes them
        if (groups.size() <= 1 || (sample.aggregate && !sample.aggregates.every { HashAggregate.mergeable(it.fn) })) {
            ctx.registerTable(name, new Provider(query, backend))
            return
        }
        List<HashAggregate.Agg> partials = null
        List<String> merged = null
        if (sample.aggregate) {
            partials = []
            merged = sample.aggregateKeys.collect { quote(it) }
            sample.aggregates.each { HashAggregate.Agg a ->
                switch (a.fn) {
                    case HashAggregate.Fn.AVG:
                        String s = "${a.alias}__sum", n = "${a.alias}__n"
                        partials << HashAggregate.sum(a.column, s) << HashAggregate.count(a.column, n)
                        merged << "CASE WHEN SUM(${quote(n)}) = 0 THEN NULL ELSE SUM(${quote(s)}) / SUM(${quote(n)}) END AS ${quote(a.alias)}".toString()
                        break
                    case HashAggregate.Fn.MIN:
                    case HashAggregate.Fn.MAX:
                        partials << a
                        merged << "${a.fn}(${quote(a.alias)}) AS ${quote(a.alias)}".toString()
                        break
                    default:   // SUM, COUNT, COUNT_STAR: the sum of the partials
                        partials << a
                        merged << "SUM(${quote(a.alias)}) AS ${quote(a.alias)}".toString()
                }
            }
        }
        List<String> parts = []
        groups.eachWithIndex { Map<Path, List<Integer>> group, int i ->
            String part = "${name}__xolve_p$i"
            List<HashAggregate.Agg> aggs = partials
            ctx.registerTable(part, new Provider({ -> query.get().over(group, aggs) } as Supplier<Query>, backend))
            parts << "SELECT * FROM ${quote(part)}".toString()
        }
        String union = parts.join(' UNION ALL ')
        String view = merged == null ? union
                : "SELECT ${merged.join(', ')} FROM ($union) AS partials" + (sample.aggregateKeys ? " GROUP BY ${sample.aggregateKeys.collect { quote(it) }.join(', ')}" : '')
        new RootAllocator().withCloseable { BufferAllocator a ->
            ctx.sql("CREATE VIEW ${quote(name)} AS $view").withCloseable { df -> df.collect(a).close() }
        }
    }

    /**
     * The row groups of the files in at most n partitions of about equal size (largest first, into
     * the smallest partition): per partition, file -> its row group indices in file order, or null
     * where the partition has every row group of a file.
     */
    static List<Map<Path, List<Integer>>> split(List<Path> files, int n,
                                                 xolve.io.ScanFormat format = xolve.io.ParquetFormat.INSTANCE) {
        List<List> units = []   // [file, row group index, bytes]
        files.each { Path f ->
            long[] sizes = format.unitBytes(f)
            for (int i = 0; i < sizes.length; i++) units << [f, i, sizes[i]]
        }
        int k = Math.max(1, Math.min(n, units.size()))
        List<List<List>> parts = (0..<k).collect { [] as List<List> }
        long[] load = new long[k]
        units.toSorted { List u -> -(long) u[2] }.each { List u ->
            int g = (0..<k).min { int i -> load[i] } as int
            parts[g] << u
            load[g] += (long) u[2]
        }
        Map<Path, Integer> groupsPerFile = units.countBy { List u -> (Path) u[0] } as Map<Path, Integer>
        List<Map<Path, List<Integer>>> result = []
        for (List<List> part : parts) {
            Map<Path, List<Integer>> m = new LinkedHashMap<Path, List<Integer>>()
            for (Path f : files) {
                List<Integer> idx = part.findAll { List u -> u[0] == f }.collect { List u -> (Integer) u[1] }.sort()
                if (idx) m[f] = idx.size() == groupsPerFile[f] ? null : idx
            }
            result << m
        }
        result
    }

    private static String quote(String identifier) { '"' + identifier.replace('"', '""') + '"' }

    @CompileStatic
    static class Provider implements TableProvider {
        final Supplier<Query> query
        final Backend backend
        private Schema schema
        /** numeric column -> Xolve type (int, float, double); other columns map to null */
        private final Map<String, String> columnTypes = [:]
        /** a GROUP BY's output can't take a filter step: nothing is pushed into such a table */
        private final boolean aggregate

        Provider(Supplier<Query> query, Backend backend) {
            this.query = query
            this.backend = backend
            def sample = query.get()
            this.aggregate = sample.aggregate
            new RootAllocator().withCloseable { BufferAllocator a ->
                def op = sample.build(backend, a)
                try {
                    schema = new Schema(op.outputFields.values().collect { Field f -> new Field(f.name, f.fieldType, f.children) })
                } finally {
                    op.close()
                }
            }
            schema.fields.each { Field f ->
                def t = f.type
                columnTypes[f.name] = t instanceof ArrowType.FloatingPoint
                        ? (((ArrowType.FloatingPoint) t).precision == FloatingPointPrecision.SINGLE ? 'float' : 'double')
                        : t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 32 ? 'int' : null
            }
        }

        /**
         * INEXACT for what Xolve can evaluate (DataFusion re-checks the rows it gets; see
         * DataFusionFilters for why that is safe), UNSUPPORTED for the rest.
         */
        List<TableProvider.FilterPushdown> supportsFiltersPushdown(List<LogicalExprNode> filters) {
            filters.collect { LogicalExprNode f ->
                pushdown && !aggregate && DataFusionFilters.pushable(f, columnTypes) ? TableProvider.FilterPushdown.INEXACT : TableProvider.FilterPushdown.UNSUPPORTED
            }
        }

        /** the query, with the filters DataFusion pushed added as a step Xolve fuses into its kernels */
        private Query withFilters(List<LogicalExprNode> filters) {
            def q = query.get()
            if (aggregate || !filters) return q
            List<Expr> exprs = []
            filters.each { LogicalExprNode f ->
                try { exprs << DataFusionFilters.predicate(f, columnTypes).expr } catch (DataFusionFilters.Unsupported ignored) { }
            }
            if (!exprs) return q
            Expr all = exprs[0]
            for (int i = 1; i < exprs.size(); i++) all = new Logic('and', all, exprs[i])
            pushed << all.toString()
            q.filter(all)
        }

        Schema schema() { schema }

        ArrowReader scan(BufferAllocator allocator) { new XolveReader(allocator, query.get(), backend, null) }

        /** projection pushdown: only the columns DataFusion needs are compacted and handed over */
        ExecutionPlan scanWithArgs(ScanArgs args) {
            List<String> names = args.projection().map { List<Integer> p -> p.collect { int i -> schema.fields[i].name } }.orElse(null)
            List<LogicalExprNode> filters = args.filters()
            // one partition (DataFusion Java tables are single-partition)
            return { int partition, BufferAllocator a -> new XolveReader(a, narrow(withFilters(filters), names), backend, names) } as ExecutionPlan
        }

        /**
         * A plain scan decodes only the columns DataFusion projects (and its pushed filters read): at
         * least one, to count rows by when DataFusion wants none (SELECT COUNT(*)).
         */
        private Query narrow(Query q, List<String> names) {
            if (names == null) return q
            q.keep(names ?: [schema.fields[0].name])
        }
    }

    /** a Xolve query's batches as an ArrowReader over DataFusion's allocator */
    /** batches each reader prepares ahead of DataFusion (0: none, Xolve runs inside loadNextBatch) */
    static volatile int readAhead = 2

    /**
     * Xolve's batches as an ArrowReader. DataFusion calls loadNextBatch from its own thread and waits,
     * so with readAhead > 0 a producer thread runs the Xolve query ahead of it, preparing up to
     * readAhead batches in fresh vectors, and Xolve's work overlaps DataFusion's.
     */
    @CompileStatic
    static class XolveReader extends ArrowReader {
        private static final Object END = new Object()
        private final Query query
        private final Backend backend
        /** the columns to hand over, by name (null: all) */
        private final List<String> projection
        private final int ahead
        private RootAllocator xolveAllocator
        private Operator op
        private List<String> columns
        private int[] sel = new int[0]
        private long bytes
        private ArrayBlockingQueue<Object> queue
        private Thread producer
        private volatile boolean closing
        private boolean done

        XolveReader(BufferAllocator allocator, Query query, Backend backend, List<String> projection) {
            super(allocator)
            this.query = query
            this.backend = backend
            this.projection = projection
            this.ahead = readAhead
            scans.incrementAndGet()
        }

        private void open() {
            if (op != null) return
            xolveAllocator = new RootAllocator()
            op = query.build(backend, xolveAllocator)
            List<String> all = op.outputFields.keySet().toList()
            columns = projection == null ? all : projection
        }

        protected Schema readSchema() {
            open()
            new Schema(columns.collect { String c -> def f = op.outputFields[c]; new Field(c, f.fieldType, f.children) })
        }

        /**
         * The next Xolve batch's selected rows, compacted (on raw memory) into fresh vectors: fresh
         * for every batch, as Arrow's own readers load them, because DataFusion Java lends them to
         * Rust through the C Stream Interface and DataFusion may still hold earlier batches (to
         * coalesce them) when it asks for the next. Null at the end.
         */
        /** a batch's rows (there may be no columns: SELECT COUNT(*)) and its vectors */
        @TupleConstructor
        static class Prepared {
            int rows
            List<FieldVector> vectors
            void close() { vectors.each { it.close() } }
        }

        private Prepared produce() {
            DeviceBatch b
            while ((b = op.next()) != null) {
                int n = b.rowCount
                if (sel.length < n) sel = new int[n]
                int k = 0
                for (int r = 0; r < n; r++) if (b.isSelected(r)) sel[k++] = r
                if (k == 0) continue
                List<FieldVector> out = []
                for (int c = 0; c < columns.size(); c++) {
                    def src = b.vector(columns[c])
                    FieldVector fresh = src.field.createVector(allocator)
                    fresh.setInitialCapacity(k)
                    fresh.allocateNew()
                    Compaction.compact(src, sel, k, fresh)
                    out << fresh
                }
                return new Prepared(k, out)
            }
            null
        }

        private void startProducer() {
            queue = new ArrayBlockingQueue<Object>(ahead)
            producer = Thread.startDaemon('xolve-datafusion-reader') {
                try {
                    Prepared batch
                    while (!closing && (batch = produce()) != null) offer(batch)
                    offer(END)
                } catch (Throwable t) {
                    offer(t)
                }
            }
        }

        /** into the queue, unless the reader is closing (then a batch is freed) */
        private void offer(Object o) {
            while (!closing) {
                if (queue.offer(o, 20, TimeUnit.MILLISECONDS)) return
            }
            if (o instanceof Prepared) ((Prepared) o).close()
        }

        boolean loadNextBatch() {
            if (done) return false
            open()
            Prepared batch
            if (ahead <= 0) {
                batch = produce()
            } else {
                if (producer == null) startProducer()
                Object o = queue.take()
                if (o instanceof Throwable) {
                    done = true
                    throw o instanceof RuntimeException ? (RuntimeException) o : new RuntimeException((Throwable) o)
                }
                batch = o.is(END) ? null : (Prepared) o
            }
            if (batch == null) {
                done = true
                return false
            }
            VectorSchemaRoot root = getVectorSchemaRoot()
            int k = batch.rows
            for (int c = 0; c < batch.vectors.size(); c++) {
                FieldVector target = root.getVector(c)
                batch.vectors[c].makeTransferPair(target).transfer()
                batch.vectors[c].close()
                bytes += target.bufferSize
            }
            root.rowCount = k
            rowsOut.addAndGet(k)
            batchesOut.incrementAndGet()
            true
        }

        long bytesRead() { bytes }

        protected void closeReadSource() {
            closing = true
            producer?.join()
            queue?.each { if (it instanceof Prepared) ((Prepared) it).close() }
            queue?.clear()
            op?.close()
            xolveAllocator?.close()
            op = null
        }
    }

    /** a convenience: a Parquet directory as a table Xolve scans */
    static void registerParquet(SessionContext ctx, String name, Path dir, Backend backend = Query.backend('auto'),
                                int partitions = DEFAULT_PARTITIONS) {
        register(ctx, name, { -> Query.parquet(dir) } as Supplier<Query>, backend, partitions)
    }
}
