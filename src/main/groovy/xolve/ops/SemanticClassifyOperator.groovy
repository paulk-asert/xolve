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
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xolve.ai.SemanticBudgetExceeded
import xolve.ai.SemanticClassifier
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

/**
 * Adds a label column: each selected row's text, put by a {@link SemanticClassifier} into one of a
 * fixed set of labels. The label is the most probable one, or NULL where the model gave no answer
 * among the labels, or none as probable as {@code minProbability}: never a label the model didn't
 * give. With a confidence column, that label's probability is added too (NULL where the label is).
 * As for the semantic filter: the planner puts the cheap filters first, texts go to the model in
 * batches, a text seen before (in this query) is answered from the cache, a NULL text is not asked
 * about (its label is NULL), and past the budget of model calls the query stops with
 * {@link SemanticBudgetExceeded}, before the call.
 */
@CompileStatic
class SemanticClassifyOperator implements Operator {
    private final Operator child
    private final String column, output, confidence, question
    private final List<String> labels, descriptions
    private final SemanticClassifier model
    private final double minProbability
    private final ModelCalls<List<Double>> calls
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private final Map<String, List<Double>> cache = new HashMap<>()
    private final Map<String, Long> counts = new LinkedHashMap<>()
    private VarCharVector labelVec
    private DeviceColumn confCol
    private DeviceBatch out
    private DeviceBatch boundTo
    private long classified, cached, unlabelled

    SemanticClassifyOperator(Operator child, String column, String output, String confidence, String question, List<String> labels,
                             List<String> descriptions, SemanticClassifier model, double minProbability, int batch, int maxCalls,
                             BufferAllocator allocator) {
        this(child, column, output, confidence, question, labels, descriptions, model, minProbability, batch, maxCalls, 1, allocator)
    }

    SemanticClassifyOperator(Operator child, String column, String output, String confidence, String question, List<String> labels,
                             List<String> descriptions, SemanticClassifier model, double minProbability, int batch, int maxCalls,
                             int parallel, BufferAllocator allocator) {
        def f = child.outputFields[column]
        if (f == null) throw new IllegalArgumentException("semantic classification of $column: no such column, have ${child.outputFields.keySet()}")
        if (!(f.type instanceof ArrowType.Utf8)) throw new IllegalArgumentException("semantic classification of $column: a string column, not ${f.type}")
        [output, confidence].each { String c ->
            if (c != null && child.outputFields.containsKey(c)) throw new IllegalArgumentException("semantic classification: there is already a column $c")
        }
        this.child = child
        this.column = column
        this.output = output
        this.confidence = confidence
        this.question = question
        this.labels = labels
        this.descriptions = descriptions
        this.model = model
        this.minProbability = minProbability
        this.calls = new ModelCalls<List<Double>>(model.name, Math.min(parallel, Math.max(1, model.maxParallel)), batch, maxCalls)
        this.allocator = allocator
        outFields = new LinkedHashMap<>(child.outputFields)
        outFields[output] = new Field(output, new FieldType(true, ArrowType.Utf8.INSTANCE, null), null)
        if (confidence != null) {
            outFields[confidence] = DeviceColumn.float4(confidence)     // a device column: kernels after the step can read it
        }
        labels.each { counts[it] = 0L }
        String q = question.length() > 30 ? question.take(27) + '...' : question
        stats = new Stats("SemanticClassify[$output = ${model.name}('$q', ${labels.size()} labels) on $column]")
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
        List<String> ask = []
        Set<String> asking = new HashSet<>()
        for (int r = 0; r < n; r++) {
            if (!in.isSelected(r) || texts.isNull(r)) continue
            String t = texts.getObject(r).toString()
            if (!cache.containsKey(t) && asking.add(t)) ask << t
        }
        calls.ask(ask, { List<String> chunk -> model.classify(question, labels, descriptions, chunk) } as java.util.function.Function<List<String>, List<List<Double>>>,
                { String t, List<Double> p ->
                    if (p != null && p.size() != labels.size()) throw new IllegalStateException("${model.name} gave ${p.size()} probabilities for ${labels.size()} labels")
                    cache[t] = p
                    classified++
                } as java.util.function.BiConsumer<String, List<Double>>,
                { int left -> new SemanticBudgetExceeded("semantic classification '${question}': more than its budget of ${calls.maxCalls} model call(s) " +
                        "($classified text(s) classified so far, $left still to ask in this batch). Filter more first, or raise maxCalls.") } as java.util.function.IntFunction<RuntimeException>)
        labelVec.reset()
        long labelledHere = 0
        for (int r = 0; r < n; r++) {
            labelVec.setNull(r)
            confCol?.setNull(r)
            if (!in.isSelected(r) || texts.isNull(r)) continue
            String t = texts.getObject(r).toString()
            if (!asking.contains(t)) cached++
            def p = cache[t]
            int best = -1
            if (p != null) {
                for (int j = 0; j < p.size(); j++) if (p[j] != null && (best < 0 || p[j] > p[best])) best = j
            }
            if (best < 0 || p[best] < minProbability) { unlabelled++; continue }
            labelVec.setSafe(r, labels[best].getBytes('UTF-8'))
            confCol?.setFloat(r, p[best].floatValue())
            counts[labels[best]] = counts[labels[best]] + 1
            labelledHere++
        }
        labelVec.setValueCount(n)
        confCol?.setValueCount(n)
        out.selection = in.selection
        out.rowCount = n
        stats.batches++
        stats.rowsOut += labelledHere
        stats.detail = String.format('%,d classified in %,d call(s)', classified, calls.calls) +
                (calls.parallel > 1 ? String.format(', up to %d at once', calls.parallel) : '') +
                String.format(', %,d from the cache, %,d with no label; ', cached, unlabelled) +
                counts.collect { k, v -> "$k ${String.format('%,d', v)}" }.join(', ')
        stats.nanos += System.nanoTime() - start
        out
    }

    private void bind(DeviceBatch in) {
        if (out != null) { out.selection = null; out.close() }
        out = new DeviceBatch(in.capacity)
        in.columnNames.each { String c -> in.device(c) ? out.addDevice(in.device(c), false) : out.addVector(in.vector(c), false) }
        labelVec = (VarCharVector) outFields[output].createVector(allocator)
        labelVec.allocateNew(in.capacity)
        out.addVector(labelVec)
        if (confidence != null) {
            confCol = new DeviceColumn(allocator, outFields[confidence], in.capacity)
            out.addDevice(confCol)
        }
        boundTo = in
    }

    void close() {
        calls.close()
        if (out != null) { out.selection = null; out.close() }
        child.close()
    }
}
