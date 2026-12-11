package org.apache.xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.util.Text
import org.apache.xolve.memory.DeviceBatch
import org.apache.xolve.memory.DeviceColumn

import java.nio.charset.StandardCharsets

/**
 * The k rows with the highest (or lowest) value of a column, in order: ORDER BY column LIMIT k, as
 * vector search needs it (the scores come from a kernel; choosing the best few is cheap next to
 * them). A heap of k: a row's values are copied out only when it enters the heap. Ties keep the
 * earlier row. NULL scores are left out, or, as SQL's ORDER BY ... LIMIT has them, kept (up to k
 * of them) and put first or last: {@code nulls} 'first' or 'last'. A projection before it decides what is carried (vector
 * columns too: an embedding wanted with each match).
 */
@CompileStatic
class TopKOperator implements Operator {
    private final Operator child
    private final String column
    private final int k
    private final boolean descending
    /** null: rows with a NULL score left out; 'first' or 'last': kept, there */
    private final String nulls
    private final BufferAllocator allocator
    private final Map<String, Field> outFields = new LinkedHashMap<>()
    private final Stats stats
    private DeviceBatch result
    private boolean done

    TopKOperator(Operator child, String column, int k, boolean descending, BufferAllocator allocator) {
        this(child, column, k, descending, null, allocator)
    }

    TopKOperator(Operator child, String column, int k, boolean descending, String nulls, BufferAllocator allocator) {
        if (!(nulls in [null, 'first', 'last'])) throw new IllegalArgumentException("top $k: nulls 'first' or 'last', not $nulls")
        if (k < 1) throw new IllegalArgumentException("top $k")
        if (!child.outputFields.containsKey(column)) throw new IllegalArgumentException("top $k by $column: no such column, have ${child.outputFields.keySet()}")
        this.child = child
        this.column = column
        this.k = k
        this.descending = descending
        this.nulls = nulls
        this.allocator = allocator
        outFields.putAll(child.outputFields)
        stats = new Stats("TopK[$k by $column ${descending ? 'DESC' : 'ASC'}${nulls ? " NULLS ${nulls.toUpperCase()}" : ''}]")
    }

    Map<String, Field> getOutputFields() { outFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    @CompileStatic
    private static class Entry {
        final double score
        final long seq
        final Object[] values
        Entry(double score, long seq, Object[] values) { this.score = score; this.seq = seq; this.values = values }
    }

    /** worst first: what the heap gives up when a better row comes */
    private int worstFirst(Entry a, Entry b) {
        int c = descending ? Double.compare(a.score, b.score) : Double.compare(b.score, a.score)
        c != 0 ? c : Long.compare(b.seq, a.seq)          // of equal scores, the later row is worse
    }

    DeviceBatch next() {
        if (done) return null
        done = true
        def heap = new PriorityQueue<Entry>(k + 1, { Entry a, Entry b -> worstFirst(a, b) } as Comparator<Entry>)
        List<String> names = outFields.keySet().toList()
        long seq = 0
        List<Entry> nullRows = []
        DeviceBatch b
        while ((b = child.next()) != null) {
            long start = System.nanoTime()
            FieldVector scores = b.vector(column)
            List<FieldVector> vectors = names.collect { b.vector(it) }
            for (int r = 0; r < b.rowCount; r++) {
                if (!b.isSelected(r)) continue
                if (scores.isNull(r)) {
                    // kept as they come, up to k: any k of them are a right answer
                    if (nulls != null && nullRows.size() < k) nullRows << new Entry(0d, seq++, values(vectors, r))
                    continue
                }
                double s = ((Number) scores.getObject(r)).doubleValue()
                long at = seq++
                if (heap.size() == k) {
                    def worst = heap.peek()
                    boolean better = descending ? s > worst.score : s < worst.score
                    if (!better) continue
                    heap.poll()
                }
                heap.add(new Entry(s, at, values(vectors, r)))
            }
            stats.nanos += System.nanoTime() - start
        }
        long start = System.nanoTime()
        List<Entry> best = []
        while (!heap.isEmpty()) best.add(0, heap.poll())
        if (nulls == 'first') best = (nullRows + best).take(k)
        else if (nulls == 'last') best = (best + nullRows).take(k)
        result = batchOf(best, names)
        stats.batches = 1
        stats.rowsOut = best.size()
        stats.nanos += System.nanoTime() - start
        result
    }

    private static Object[] values(List<FieldVector> vectors, int r) {
        Object[] values = new Object[vectors.size()]
        for (int c = 0; c < values.length; c++) {
            def o = vectors[c].getObject(r)
            values[c] = o instanceof Text ? o.toString() : o
        }
        values
    }

    private DeviceBatch batchOf(List<Entry> rows, List<String> names) {
        int cap = Math.max(8, (rows.size() + 7) & ~7)
        def out = new DeviceBatch(cap)
        names.eachWithIndex { String n, int c ->
            def f = outFields[n]
            FieldVector v
            DeviceColumn dc = null
            if (DeviceColumn.supports(f.type) || DeviceColumn.isVector(f)) { dc = out.addDevice(new DeviceColumn(allocator, f, cap)); v = dc.vector }
            else {
                v = f.createVector(allocator)
                v.setInitialCapacity(cap)
                v.allocateNew()
                out.addVector(v)
            }
            rows.eachWithIndex { Entry e, int r ->
                def x = e.values[c]
                if (x == null) { v.setNull(r); return }
                if (dc != null && dc.vectorColumn) dc.setVector(r, (List<? extends Number>) x)
                else if (v instanceof IntVector) ((IntVector) v).setSafe(r, ((Number) x).intValue())
                else if (v instanceof Float4Vector) ((Float4Vector) v).setSafe(r, ((Number) x).floatValue())
                else if (v instanceof Float8Vector) ((Float8Vector) v).setSafe(r, ((Number) x).doubleValue())
                else if (v instanceof BigIntVector) ((BigIntVector) v).setSafe(r, ((Number) x).longValue())
                else if (v instanceof VarCharVector) ((VarCharVector) v).setSafe(r, x.toString().getBytes(StandardCharsets.UTF_8))
                else throw new UnsupportedOperationException("top-k of a ${v.class.simpleName} column")
            }
        }
        out.rowCount = rows.size()
        out
    }

    void close() {
        result?.close()
        child.close()
    }
}
