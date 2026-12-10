package org.apache.xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.util.Text
import org.apache.xolve.ai.SemanticBudgetExceeded
import org.apache.xolve.ai.SemanticModel
import org.apache.xolve.memory.DeviceBatch

/**
 * Keeps the rows a model says yes to: a question about a text column, asked of a
 * {@link SemanticModel} for each selected row, kept if the probability of yes is at least the
 * threshold. The planner puts the cheap filters before it, so the model sees only what they keep.
 * Texts go to the model in batches; a text seen before (in this query) is answered from the cache;
 * a NULL text is not asked about and not kept. The budget caps the model calls: past it the query
 * stops with {@link SemanticBudgetExceeded}, before the call.
 */
@CompileStatic
class SemanticFilterOperator implements Operator {
    private final Operator child
    private final String column, question
    private final SemanticModel model
    private final double threshold
    private final int batch, maxCalls
    private final BufferAllocator allocator
    private final Stats stats
    private final Map<String, Double> cache = new HashMap<>()
    private DeviceBatch out
    private DeviceBatch boundTo
    private long judged, cached, calls, kept

    SemanticFilterOperator(Operator child, String column, String question, SemanticModel model, double threshold,
                           int batch, int maxCalls, BufferAllocator allocator) {
        def f = child.outputFields[column]
        if (f == null) throw new IllegalArgumentException("semantic filter on $column: no such column, have ${child.outputFields.keySet()}")
        if (!(f.type instanceof ArrowType.Utf8)) throw new IllegalArgumentException("semantic filter on $column: a string column, not ${f.type}")
        this.child = child
        this.column = column
        this.question = question
        this.model = model
        this.threshold = threshold
        this.batch = batch
        this.maxCalls = maxCalls
        this.allocator = allocator
        String q = question.length() > 40 ? question.take(37) + '...' : question
        stats = new Stats("SemanticFilter[${model.name}: '$q' on $column >= $threshold]")
    }

    Map<String, Field> getOutputFields() { child.outputFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    DeviceBatch next() {
        def in = child.next()
        if (in == null) return null
        long start = System.nanoTime()
        if (in !== boundTo) bind(in)
        FieldVector texts = in.vector(column)
        int n = in.rowCount
        // the selected rows' texts, each distinct one not cached asked once
        List<String> ask = []
        Set<String> asking = new HashSet<>()
        for (int r = 0; r < n; r++) {
            if (!in.isSelected(r) || texts.isNull(r)) continue
            String t = text(texts, r)
            if (!cache.containsKey(t) && asking.add(t)) ask << t
        }
        for (int from = 0; from < ask.size(); from += batch) {
            if (calls >= maxCalls) {
                throw new SemanticBudgetExceeded("semantic filter '${question}': more than its budget of $maxCalls model call(s) " +
                        "($judged text(s) judged so far, ${ask.size() - from} still to ask in this batch). Filter more first, or raise maxCalls.")
            }
            def chunk = ask.subList(from, Math.min(ask.size(), from + batch))
            def answers = model.judge(question, chunk)
            if (answers.size() != chunk.size()) throw new IllegalStateException("${model.name} answered ${answers.size()} of ${chunk.size()} texts")
            calls++
            chunk.eachWithIndex { String t, int i -> cache[t] = answers[i] }
            judged += chunk.size()
        }
        // keep the rows answered yes: a selection of our own over the input's columns
        def sel = out.selection
        for (int b = 0; b < (n + 7) >> 3; b++) sel.buf.setByte(org.apache.xolve.memory.DeviceColumn.HEADER + b, 0)
        long keptHere = 0
        for (int r = 0; r < n; r++) {
            if (!in.isSelected(r) || texts.isNull(r)) continue
            String t = text(texts, r)
            if (!asking.contains(t)) cached++
            Double p = cache[t]
            if (p != null && p >= threshold) {
                long off = org.apache.xolve.memory.DeviceColumn.HEADER + (r >> 3)
                sel.buf.setByte(off, sel.buf.getByte(off) | (1 << (r & 7)))
                keptHere++
            }
        }
        out.rowCount = n
        kept += keptHere
        stats.batches++
        stats.rowsOut += keptHere
        stats.detail = String.format('%,d judged in %,d call(s), %,d from the cache, %,d kept', judged, calls, cached, kept)
        stats.nanos += System.nanoTime() - start
        out
    }

    private static String text(FieldVector v, int r) {
        def o = v.getObject(r)
        o instanceof Text ? o.toString() : o.toString()
    }

    private void bind(DeviceBatch in) {
        if (out != null) out.close()
        out = new DeviceBatch(in.capacity)
        in.columnNames.each { String c -> in.device(c) ? out.addDevice(in.device(c), false) : out.addVector(in.vector(c), false) }
        out.selection = new DeviceBatch.Bitmap(allocator, Math.max(8, (in.capacity + 7) & ~7))
        boundTo = in
    }

    void close() {
        out?.close()
        child.close()
    }
}
