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
package xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xolve.memory.DeviceColumn
import org.apache.arrow.vector.util.Text
import xolve.ai.SemanticBudgetExceeded
import xolve.ai.SemanticModel
import xolve.memory.DeviceBatch

/**
 * Keeps the rows a model says yes to: a question about a text column, asked of a
 * {@link SemanticModel} for each selected row, kept if the probability of yes is at least the
 * threshold. The planner puts the cheap filters before it, so the model sees only what they keep.
 * Texts go to the model in batches; a text seen before (in this query) is answered from the cache;
 * a NULL text is not asked about and not kept. Up to {@code parallel} batches are asked at once (no
 * more than the model's {@code maxParallel}). The budget caps the model calls: past it the query
 * stops with {@link SemanticBudgetExceeded}, before the call. With a probability column, each
 * selected row's probability of yes is added too (a FLOAT, NULL where the model gave no answer or
 * the text is NULL), for later steps to filter, sort or aggregate on.
 */
@CompileStatic
class SemanticFilterOperator implements Operator {
    private final Operator child
    private final String column, question, probability
    private final SemanticModel model
    private final double threshold
    private final ModelCalls<Double> calls
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private final Map<String, Double> cache = new HashMap<>()
    private DeviceColumn probCol
    private DeviceBatch out
    private DeviceBatch boundTo
    private long judged, cached, kept

    SemanticFilterOperator(Operator child, String column, String question, SemanticModel model, double threshold,
                           int batch, int maxCalls, BufferAllocator allocator) {
        this(child, column, question, model, threshold, batch, maxCalls, 1, null, allocator)
    }

    SemanticFilterOperator(Operator child, String column, String question, SemanticModel model, double threshold,
                           int batch, int maxCalls, int parallel, String probability, BufferAllocator allocator) {
        def f = child.outputFields[column]
        if (f == null) throw new IllegalArgumentException("semantic filter on $column: no such column, have ${child.outputFields.keySet()}")
        if (!(f.type instanceof ArrowType.Utf8)) throw new IllegalArgumentException("semantic filter on $column: a string column, not ${f.type}")
        this.child = child
        this.column = column
        this.question = question
        this.model = model
        this.threshold = threshold
        this.probability = probability
        this.calls = new ModelCalls<Double>(model.name, Math.min(parallel, Math.max(1, model.maxParallel)), batch, maxCalls)
        this.allocator = allocator
        outFields = new LinkedHashMap<>(child.outputFields)
        if (probability != null) {
            if (outFields.containsKey(probability)) throw new IllegalArgumentException("semantic filter: there is already a column $probability")
            outFields[probability] = DeviceColumn.float4(probability)    // a device column: kernels after the step can read it
        }
        String q = question.length() > 40 ? question.take(37) + '...' : question
        stats = new Stats("SemanticFilter[${model.name}: '$q' on $column >= $threshold${probability ? ", $probability" : ''}]")
    }

    Map<String, Field> getOutputFields() { outFields }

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
        calls.ask(ask, { List<String> chunk -> model.judge(question, chunk) } as java.util.function.Function<List<String>, List<Double>>,
                { String t, Double p -> cache[t] = p; judged++ } as java.util.function.BiConsumer<String, Double>,
                { int left -> new SemanticBudgetExceeded("semantic filter '${question}': more than its budget of ${calls.maxCalls} model call(s) " +
                        "($judged text(s) judged so far, $left still to ask in this batch). Filter more first, or raise maxCalls.") } as java.util.function.IntFunction<RuntimeException>)
        // keep the rows answered yes: a selection of our own over the input's columns
        def sel = out.selection
        for (int b = 0; b < (n + 7) >> 3; b++) sel.buf.setByte(xolve.memory.DeviceColumn.HEADER + b, 0)
        long keptHere = 0
        for (int r = 0; r < n; r++) {
            probCol?.setNull(r)
            if (!in.isSelected(r) || texts.isNull(r)) continue
            String t = text(texts, r)
            if (!asking.contains(t)) cached++
            Double p = cache[t]
            if (p != null) probCol?.setFloat(r, p.floatValue())
            if (p != null && p >= threshold) {
                long off = xolve.memory.DeviceColumn.HEADER + (r >> 3)
                sel.buf.setByte(off, sel.buf.getByte(off) | (1 << (r & 7)))
                keptHere++
            }
        }
        probCol?.setValueCount(n)
        out.rowCount = n
        kept += keptHere
        stats.batches++
        stats.rowsOut += keptHere
        stats.detail = String.format('%,d judged in %,d call(s)', judged, calls.calls) +
                (calls.parallel > 1 ? String.format(', up to %d at once', calls.parallel) : '') +
                String.format(', %,d from the cache, %,d kept', cached, kept)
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
        if (probability != null) {
            probCol = new DeviceColumn(allocator, outFields[probability], in.capacity)
            out.addDevice(probCol)
        }
        boundTo = in
    }

    void close() {
        calls.close()
        out?.close()
        child.close()
    }
}
