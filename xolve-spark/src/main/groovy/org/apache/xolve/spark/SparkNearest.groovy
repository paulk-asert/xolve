package org.apache.xolve.spark

import groovy.transform.CompileStatic
import org.apache.spark.TaskContext
import org.apache.spark.memory.MemoryConsumer
import org.apache.spark.memory.MemoryMode
import org.apache.spark.memory.TaskMemoryManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.expressions.aggregate.First
import org.apache.spark.sql.catalyst.expressions.aggregate.MaxMinByK
import org.apache.spark.sql.catalyst.expressions.aggregate.Partial$
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.GenericArrayData
import org.apache.spark.sql.execution.vectorized.WritableColumnVector
import org.apache.spark.sql.types.ArrayType
import org.apache.spark.sql.types.FloatType
import org.apache.spark.sql.vectorized.ColumnVector
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.UTF8String
import org.apache.xolve.expr.Vectors
import scala.jdk.javaapi.CollectionConverters

import java.util.concurrent.atomic.AtomicLong

/**
 * The k nearest rows to each query vector, in place of what Spark 4.3 plans for
 * {@code q JOIN docs d APPROX|EXACT NEAREST k BY SIMILARITY|DISTANCE vector_...(q.emb, d.emb)}:
 * a cross join, a sort of every pair by query, and a partial aggregate keeping each query's best k
 * (MAX_BY or MIN_BY with a k). Here each row is read once and scored against every query, and only
 * the rows among a query's best k so far are kept.
 * <p>
 * What leaves the task is Spark's own partial aggregate buffer, one row per query, so Spark's
 * shuffle, final aggregate and everything above are unchanged. The scores are Spark's to the bit
 * ({@link Vectors#sparkSimilarity}'s arithmetic); a pair that arithmetic doesn't cover (another length,
 * a NULL element, an empty vector) is evaluated by Spark's own expression, raising Spark's errors.
 * The best k are kept by the algorithm Spark's aggregate uses, so for rows in the same order equal
 * scores keep the same rows; Spark doesn't define which of them it keeps.
 */
@CompileStatic
class SparkNearest implements Serializable {
    /** how many pairs were scored here and by Spark's expression, and the rows kept at some point, for the tests and demos */
    static final AtomicLong pairs = new AtomicLong(), pairsBySpark = new AtomicLong(), rowsKept = new AtomicLong()
    /** times a task gave up its rows so far because Spark had no more memory for it */
    static final AtomicLong flushes = new AtomicLong()

    /** where an output column comes from: a column of {@link Evaluator#queryColumns} (0 and up), or one of these */
    static final int TRUE = -1, VALUES = -2, ORDERINGS = -3, HEAP = -4

    final String metric
    final int k
    /** MAX_BY (a similarity), or MIN_BY (a distance) */
    final boolean largest
    /** the vector column's position in the query (broadcast) side's output, and in the streamed side's */
    final int queryVector, rowVector
    final int[] layout
    private final String text

    private SparkNearest(String metric, int k, boolean largest, int queryVector, int rowVector, int[] layout, String text) {
        this.metric = metric; this.k = k; this.largest = largest
        this.queryVector = queryVector; this.rowVector = rowVector; this.layout = layout; this.text = text
    }

    String toString() { text }

    /** the decision, with the expressions the node evaluates through Spark */
    @CompileStatic
    static class Decision {
        SparkNearest spec
        /** over the query side: the grouping keys, then each FIRST's argument */
        List<Expression> queryColumns
        /** over the streamed side: what is kept of a row */
        Expression value
        /** over both: the score */
        Expression score
    }

    static class Refused extends RuntimeException {
        Refused(String m) { super(m) }
    }

    /**
     * Whether the partial aggregate {@code grouping, aggregates} over a join of every pair of
     * {@code queries} (the broadcast side) and {@code rows} is a nearest-k this does, or null with the
     * reason logged. The expressions are over the two sides' columns.
     */
    static Decision decide(List<Expression> grouping, List<AggregateExpression> aggregates, List<Attribute> output,
                           List<Attribute> queries, List<Attribute> rows, String joinProblem) {
        try {
            if (joinProblem) throw new Refused(joinProblem)
            def d = build(grouping, aggregates, output, queries, rows)
            XolvePlanning.record("nearest k in Xolve: $d.spec")
            d
        } catch (Refused r) {
            XolvePlanning.record("keep Spark's nearest k: ${r.message}")
            null
        }
    }

    private static Decision build(List<Expression> grouping, List<AggregateExpression> aggregates, List<Attribute> output,
                                  List<Attribute> queries, List<Attribute> rows) {
        List<Expression> queryColumns = []
        List<Integer> layout = []
        for (Expression g : grouping) {
            if (!reads(g, queries)) throw new Refused("grouped by ${g.sql()}, which isn't the broadcast side's: the queries must be the side Spark broadcasts")
            layout << queryColumns.size()
            queryColumns << g
        }
        MaxMinByK best = null
        for (AggregateExpression ae : aggregates) {
            def f = ae.aggregateFunction()
            if (ae.mode() != Partial$.MODULE$ || ae.isDistinct() || ae.filter().isDefined()) throw new Refused("${ae.sql()} is not a plain partial aggregate")
            if (f instanceof MaxMinByK) {
                if (best != null) throw new Refused('more than one MAX_BY or MIN_BY with a k')
                best = (MaxMinByK) f
                layout.addAll([VALUES, ORDERINGS, HEAP])
            } else if (f instanceof First) {
                def child = ((First) f).child()
                if (((First) f).ignoreNulls()) throw new Refused("${ae.sql()} ignores NULLs")
                if (!reads(child, queries)) throw new Refused("${ae.sql()} is not of the broadcast side")
                layout.addAll([queryColumns.size(), TRUE])
                queryColumns << child
            } else throw new Refused("${ae.sql()} beside the nearest k")
        }
        if (best == null) throw new Refused('no MAX_BY or MIN_BY with a k')
        if (output.size() != layout.size()) throw new Refused("a partial aggregate of ${output.size()} columns, not ${layout.size()}")
        if (!reads(best.valueExpr(), rows)) throw new Refused("${best.valueExpr().sql()} is not of the streamed side alone")

        def score = best.orderingExpr()
        String name = score.sql()
        if (!(score instanceof StaticInvoke) || ((StaticInvoke) score).staticObject().name != SparkTranslator.VECTOR_FUNCTIONS)
            throw new Refused("ranked by $name, not by one of Spark's vector similarities")
        String function = ((StaticInvoke) score).functionName()
        String metric = SparkTranslator.VECTOR_METRICS[function]
        if (metric == null) throw new Refused("ranked by $function, not one of ${SparkTranslator.VECTOR_METRICS.keySet().join(', ')}")
        String problem = SparkTranslator.SparkArithmetic.PROBLEM
        if (problem) throw new Refused(problem)
        def args = CollectionConverters.asJava(((StaticInvoke) score).arguments()).toList()
        int q = vector(args[0], queries), r = vector(args[1], rows)
        if (q < 0 || r < 0) { q = vector(args[1], queries); r = vector(args[0], rows) }
        if (q < 0 || r < 0) throw new Refused("$function is not between an ARRAY<FLOAT> column of each side")
        boolean largest = !best.reverse()
        String text = "the ${best.k()} rows of ${largest ? 'greatest' : 'least'} $metric(${queries[q].name()}, ${rows[r].name()}) for each query"
        new Decision(spec: new SparkNearest(metric, best.k(), largest, q, r, layout as int[], text),
                queryColumns: queryColumns, value: best.valueExpr(), score: score)
    }

    /** whether a deterministic expression reads nothing but these columns */
    private static boolean reads(Expression e, List<Attribute> columns) {
        e.deterministic() && CollectionConverters.asJava(e.references().toSeq()).every { Attribute a -> columns.any { it.exprId() == a.exprId() } }
    }

    private static int vector(Expression e, List<Attribute> columns) {
        if (!(e instanceof AttributeReference) || !(e.dataType() instanceof ArrayType) || !(((ArrayType) e.dataType()).elementType() instanceof FloatType)) return -1
        columns.findIndexOf { it.exprId() == ((AttributeReference) e).exprId() }
    }

    /** Spark's evaluation of the node's expressions, made per task: its projections aren't thread-safe */
    @CompileStatic
    static interface Evaluator {
        /** the grouping keys and FIRST values of a query (valid until the next call) */
        InternalRow queryColumns(InternalRow query)

        org.apache.spark.sql.types.DataType[] queryTypes()

        /** what is kept of a streamed row: a copy */
        Object value(InternalRow row)

        /** Spark's own score of a pair, or null */
        Float score(InternalRow query, InternalRow row)

        /** the partial aggregate's output row (valid until the next call) */
        InternalRow output(InternalRow row)
    }

    /** the streamed side's rows, and the vector of each */
    @CompileStatic
    private static abstract class Rows {
        abstract boolean next()
        abstract InternalRow row()
        abstract boolean vectorIsNull()
        /** the current row's vector, or null when it has a NULL element */
        abstract float[] vector()
    }

    @CompileStatic
    private static class UnsafeRows extends Rows {
        private final Iterator<InternalRow> rows
        private final int column
        private InternalRow row

        UnsafeRows(Iterator<InternalRow> rows, int column) { this.rows = rows; this.column = column }

        boolean next() { if (!rows.hasNext()) return false; row = rows.next(); true }
        InternalRow row() { row }
        boolean vectorIsNull() { row.isNullAt(column) }
        float[] vector() { SparkNearest.vector(row, column) }
    }

    /** straight from a columnar child: no row is made of the rows that aren't kept */
    @CompileStatic
    private static class BatchRows extends Rows {
        private final Iterator<ColumnarBatch> batches
        private final int column
        private ColumnarBatch batch
        private ColumnVector cv, data
        private boolean elementNulls
        private int r, n

        BatchRows(Iterator<ColumnarBatch> batches, int column) { this.batches = batches; this.column = column }

        boolean next() {
            r++
            while (r >= n) {
                if (!batches.hasNext()) return false
                batch = batches.next()
                cv = batch.column(column)
                data = cv instanceof WritableColumnVector ? ((WritableColumnVector) cv).arrayData() : null
                elementNulls = data != null && data.hasNull()
                r = 0
                n = batch.numRows()
            }
            true
        }
        InternalRow row() { batch.getRow(r) }
        boolean vectorIsNull() { cv.isNullAt(r) }
        float[] vector() {
            if (data == null || elementNulls) return SparkNearest.vector(batch.getRow(r), column)
            data.getFloats(((WritableColumnVector) cv).getArrayOffset(r), ((WritableColumnVector) cv).getArrayLength(r))
        }
    }

    /** a row's vector, or null when it has a NULL element */
    static float[] vector(InternalRow row, int column) {
        def a = row.getArray(column)
        int n = a.numElements()
        for (int j = 0; j < n; j++) if (a.isNullAt(j)) return null
        a.toFloatArray()
    }

    /** one query's best k so far, laid out and kept as Spark's MaxMinByKHeap does: slots, and a heap of slot numbers, the worst first */
    @CompileStatic
    private static class Best {
        final int k
        final boolean largest
        float[] ord
        Object[] values
        int[] heap
        int size
        static final Object SENT = new Object()
        boolean sent

        Best(int k, boolean largest) {
            this.k = k; this.largest = largest
            int n = Math.min(k, 16)
            ord = new float[n]; values = new Object[n]; heap = new int[n]
        }

        /** the rows not sent yet, for the output: these, or the rest of them once some have been */
        Best unsent() {
            if (!sent) return this
            def rest = new Best(k, largest)
            for (int i = 0; i < size; i++) if (!values[i].is(SENT)) rest.add(ord[i], values[i])
            rest
        }

        /** the rows are gone, and their scores stay: a later row must still beat them */
        void markSent() {
            Arrays.fill(values, 0, size, SENT)
            sent = true
        }

        /** whether a row with this score would be kept */
        boolean admits(float score) { size < k || compare(score, ord[heap[0]]) > 0 }

        /** Spark's order of floats (NaN greatest, -0.0 equal to 0.0), reversed for the least */
        private int compare(float a, float b) {
            int c = a < b ? -1 : a > b ? 1 : a == b ? 0 : Float.isNaN(a) ? (Float.isNaN(b) ? 0 : 1) : -1
            largest ? c : -c
        }

        /** keep an admitted row; what it replaced, or null */
        Object add(float score, Object value) {
            if (size < k) {
                if (size == ord.length) {
                    int n = (int) Math.min((long) k, size * 2L)
                    ord = Arrays.copyOf(ord, n); values = Arrays.copyOf(values, n); heap = Arrays.copyOf(heap, n)
                }
                ord[size] = score; values[size] = value; heap[size] = size
                int at = size++
                while (at > 0) {
                    int parent = (at - 1) >> 1
                    if (compare(ord[heap[at]], ord[heap[parent]]) >= 0) break
                    swap(at, parent)
                    at = parent
                }
                return null
            }
            int slot = heap[0]
            Object old = values[slot]
            ord[slot] = score; values[slot] = value
            int at = 0
            while (2 * at + 1 < size) {
                int left = 2 * at + 1, right = left + 1
                int next = right < size && compare(ord[heap[right]], ord[heap[left]]) < 0 ? right : left
                if (compare(ord[heap[at]], ord[heap[next]]) <= 0) break
                swap(at, next)
                at = next
            }
            old
        }

        long bytes() {
            long b = 0L
            for (int i = 0; i < size; i++) if (!values[i].is(SENT)) b += SparkNearest.bytes(values[i])
            b
        }

        private void swap(int i, int j) { int t = heap[i]; heap[i] = heap[j]; heap[j] = t }

        // Spark's buffers: k slots each, NULL where unused, and [size, slot, slot...] in native order

        Object valueArray() { new GenericArrayData(Arrays.copyOf(values, k)) }

        Object orderingArray() {
            Object[] o = new Object[k]
            for (int i = 0; i < size; i++) o[i] = (Float) ord[i]
            new GenericArrayData(o)
        }

        byte[] heapBytes() {
            byte[] b = new byte[(k + 1) * 4]
            Platform.putInt(b, Platform.BYTE_ARRAY_OFFSET, size)
            for (int i = 0; i < size; i++) Platform.putInt(b, Platform.BYTE_ARRAY_OFFSET + (i + 1) * 4L, heap[i])
            b
        }
    }

    /**
     * The kept rows' share of the task's execution memory, as Spark accounts for it. A row kept for
     * several queries counts for each, as each query's output row has its own copy. Two pages are held
     * besides, and given back before the first row goes out, for the sort or shuffle that receives it.
     */
    @CompileStatic
    private static class Kept extends MemoryConsumer {
        private static final long STEP = 1L << 20
        private final long reserve
        private long held, used

        Kept(TaskMemoryManager m) { super(m, MemoryMode.ON_HEAP); reserve = 2 * m.pageSizeBytes() }

        /** false when Spark has no more to give and the rows should go out */
        boolean use(long bytes) {
            used += bytes
            long needed = used + reserve
            if (needed <= held) return true
            held += acquireMemory(Math.max(needed - held, STEP))
            needed <= held || used <= held && used < STEP
        }

        /** the rows of one query are on their way out, and the reserve with the first of them */
        void release(long bytes) {
            used = Math.max(0L, used - bytes)
            if (held > used) { freeMemory(held - used); held = used }
        }

        /** nothing to give another operator at once: the rows go as they are put out */
        long spill(long size, MemoryConsumer trigger) { 0L }
    }

    private static long bytes(Object value) {
        long b = value instanceof UnsafeRow ? ((UnsafeRow) value).sizeInBytes : value instanceof UTF8String ? ((UTF8String) value).numBytes() : 16
        b + 32   // its slot, and the object around it
    }

    Iterator<InternalRow> overRows(Iterator<InternalRow> rows, InternalRow[] queries, Evaluator ev) { new Partition(this, new UnsafeRows(rows, rowVector), queries, ev) }

    Iterator<InternalRow> overBatches(Iterator<ColumnarBatch> batches, InternalRow[] queries, Evaluator ev) { new Partition(this, new BatchRows(batches, rowVector), queries, ev) }

    /**
     * One task: every row of the partition against every query, then a row per query. If Spark runs out
     * of memory for the rows kept, the queries' rows so far go out and their scores stay, so a later row
     * is kept only if it beats them. They are partial results: the final aggregate merges however many there are.
     */
    @CompileStatic
    private static class Partition implements Iterator<InternalRow> {
        private final SparkNearest spec
        private final Rows rows
        private final InternalRow[] queries
        private final Evaluator ev
        private final float[][] vectors
        /** a NULL vector (never a score), or one that only Spark's expression takes */
        private final boolean[] nullVector
        private final double[] norms
        private final Best[] best
        private final Kept kept
        private boolean more = true
        /** the next query to put out, queries.length when the rows must be read on */
        private int out
        /** what query {@code out} has to put out */
        private Best pending

        Partition(SparkNearest spec, Rows rows, InternalRow[] queries, Evaluator ev) {
            this.spec = spec; this.rows = rows; this.queries = queries; this.ev = ev
            int n = queries.length
            vectors = new float[n][]
            nullVector = new boolean[n]
            norms = new double[n]
            best = new Best[n]
            for (int q = 0; q < n; q++) {
                nullVector[q] = queries[q].isNullAt(spec.queryVector)
                if (!nullVector[q]) vectors[q] = SparkNearest.vector(queries[q], spec.queryVector)
                if (vectors[q] != null) norms[q] = Vectors.sparkNormSquared(vectors[q])
                best[q] = new Best(spec.k, spec.largest)
            }
            def task = TaskContext.get()
            kept = task == null ? null : new Kept(task.taskMemoryManager())
            task?.addTaskCompletionListener({ TaskContext t -> kept.release(Long.MAX_VALUE) } as org.apache.spark.util.TaskCompletionListener)
            out = n
        }

        boolean hasNext() {
            while (true) {
                // a query whose rows went out earlier has a row again only with something new
                while (out < queries.length) {
                    pending = best[out].unsent()
                    if (!best[out].sent || pending.size > 0) return true
                    out++
                }
                if (!more || queries.length == 0 || !read()) return false
                out = 0
            }
        }

        InternalRow next() {
            if (!hasNext()) throw new NoSuchElementException()
            int q = out++
            def b = pending
            def columns = ev.queryColumns(queries[q])
            Object[] row = new Object[spec.layout.length]
            for (int i = 0; i < row.length; i++) {
                int from = spec.layout[i]
                switch (from) {
                    case TRUE: row[i] = true; break
                    case VALUES: row[i] = b.valueArray(); break
                    case ORDERINGS: row[i] = b.orderingArray(); break
                    case HEAP: row[i] = b.heapBytes(); break
                    default: row[i] = columns.isNullAt(from) ? null : columns.get(from, ev.queryTypes()[from])
                }
            }
            def result = ev.output(new GenericInternalRow(row))
            kept?.release(b.bytes())
            best[q].markSent()
            result
        }

        /** rows until there are no more, or no memory; whether there were any (a group has at least one row) */
        private boolean read() {
            boolean any = false
            long scored = 0L, bySpark = 0L, keptRows = 0L
            int n = queries.length
            String metric = spec.metric
            boolean cosine = metric == 'cosine', euclidean = metric == 'euclidean'
            boolean room = true
            while (room) {
                if (!rows.next()) { more = false; break }
                any = true
                if (rows.vectorIsNull()) continue
                float[] v = rows.vector()
                double norm = cosine && v != null ? Vectors.sparkNormSquared(v) : 0d
                Object value = null
                long size = 0L
                for (int q = 0; q < n; q++) {
                    if (nullVector[q]) continue
                    float[] w = vectors[q]
                    float score
                    if (v == null || w == null || w.length != v.length || v.length == 0) {
                        bySpark++
                        Float s = ev.score(queries[q], rows.row())
                        if (s == null) continue
                        score = s.floatValue()
                    } else {
                        scored++
                        if (euclidean) score = (float) Math.sqrt(SparkNearest.squares(v, w))
                        else if (cosine) {
                            double product = Math.sqrt(norms[q] * norm)
                            if (product == 0d) continue
                            score = (float) (SparkNearest.dot(v, w) / product)
                        } else score = (float) SparkNearest.dot(v, w)
                    }
                    def b = best[q]
                    if (!b.admits(score)) continue
                    if (value == null) {
                        value = ev.value(rows.row())
                        size = SparkNearest.bytes(value)
                        keptRows++
                    }
                    Object old = b.add(score, value)
                    if (kept != null && !kept.use(old == null || old.is(Best.SENT) ? size : size - SparkNearest.bytes(old))) room = false
                }
            }
            pairs.addAndGet(scored)
            pairsBySpark.addAndGet(bySpark)
            rowsKept.addAndGet(keptRows)
            if (!room) flushes.incrementAndGet()
            any
        }
    }

    // ---- Spark 4.3's sums: double, eight elements to a step (VectorFunctionImplUtils) ----

    static double dot(float[] a, float[] b) {
        int n = a.length, blocks = n & ~7
        double s = 0d
        int i = 0
        for (; i < blocks; i += 8) {
            s += (double) a[i] * (double) b[i] + (double) a[i + 1] * (double) b[i + 1] + (double) a[i + 2] * (double) b[i + 2] + (double) a[i + 3] * (double) b[i + 3] +
                    (double) a[i + 4] * (double) b[i + 4] + (double) a[i + 5] * (double) b[i + 5] + (double) a[i + 6] * (double) b[i + 6] + (double) a[i + 7] * (double) b[i + 7]
        }
        for (; i < n; i++) s += (double) a[i] * (double) b[i]
        s
    }

    static double squares(float[] a, float[] b) {
        int n = a.length, blocks = n & ~7
        double s = 0d
        int i = 0
        for (; i < blocks; i += 8) {
            double d0 = (double) a[i] - (double) b[i], d1 = (double) a[i + 1] - (double) b[i + 1], d2 = (double) a[i + 2] - (double) b[i + 2], d3 = (double) a[i + 3] - (double) b[i + 3]
            double d4 = (double) a[i + 4] - (double) b[i + 4], d5 = (double) a[i + 5] - (double) b[i + 5], d6 = (double) a[i + 6] - (double) b[i + 6], d7 = (double) a[i + 7] - (double) b[i + 7]
            s += d0 * d0 + d1 * d1 + d2 * d2 + d3 * d3 + d4 * d4 + d5 * d5 + d6 * d6 + d7 * d7
        }
        for (; i < n; i++) { double d = (double) a[i] - (double) b[i]; s += d * d }
        s
    }
}
