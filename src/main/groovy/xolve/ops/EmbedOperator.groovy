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
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.Field
import xolve.ai.TextEmbedder
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

import java.nio.charset.StandardCharsets

/**
 * A string column's embeddings, a batch at a time, into a vector column (FixedSizeList of float,
 * in device memory: what Xolve's similarity kernels read). Only selected rows are embedded; the
 * others, and NULL texts, are NULL. The model stays open: it's the caller's to close.
 */
@CompileStatic
class EmbedOperator implements Operator {
    private final Operator child
    private final String input, output
    private final TextEmbedder model
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private DeviceBatch out
    private DeviceBatch boundTo
    private DeviceColumn vectors

    EmbedOperator(Operator child, String output, String input, TextEmbedder model, BufferAllocator allocator) {
        this.child = child
        this.input = input
        this.output = output
        this.model = model
        this.allocator = allocator
        outFields = new LinkedHashMap<>(child.outputFields)
        outFields[output] = DeviceColumn.vector(output, model.dimensions)
        stats = new Stats("Embed[$output = ${model.name}($input), ${model.dimensions} dims]")
    }

    Map<String, Field> getOutputFields() { outFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    DeviceBatch next() {
        def in = child.next()
        if (in == null) return null
        long start = System.nanoTime()
        if (in !== boundTo) {
            out?.close()
            out = new DeviceBatch(in.capacity)
            in.columnNames.each { String c -> in.device(c) ? out.addDevice(in.device(c), false) : out.addVector(in.vector(c), false) }
            vectors = out.addDevice(new DeviceColumn(allocator, outFields[output], in.capacity))
            boundTo = in
        }
        def src = (VarCharVector) in.vector(input)
        List<Integer> rows = []
        List<String> texts = []
        for (int r = 0; r < in.rowCount; r++) {
            if (!in.isSelected(r) || src.isNull(r)) { vectors.setNull(r); continue }
            rows << r
            texts << new String(src.get(r), StandardCharsets.UTF_8)
        }
        def embedded = texts ? model.embed(texts) : []
        int dim = model.dimensions
        def floats = vectors.floats
        rows.eachWithIndex { Integer r, int i ->
            float[] v = embedded[i]
            if (v == null) { vectors.setNull(r); return }
            if (v.length != dim) throw new IllegalStateException("${model.name} gave ${v.length} dimensions, not $dim")
            long base = (long) r * dim
            for (int k = 0; k < dim; k++) floats.set((int) (base + k), v[k])
            ((org.apache.arrow.vector.complex.FixedSizeListVector) vectors.vector).setNotNull(r)
        }
        vectors.valueCount = in.rowCount
        out.selection = in.selection
        out.rowCount = in.rowCount
        stats.batches++
        stats.rowsOut += rows.size()
        stats.detail = "${rows.size()} texts embedded in the last batch"
        stats.nanos += System.nanoTime() - start
        out
    }

    /** the model is the caller's: it may embed queries with it afterwards, so it isn't closed here */
    void close() {
        if (out != null) { out.selection = null; out.close() }
        child.close()
    }
}
