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
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xolve.ai.BatchModel
import xolve.memory.DeviceBatch

/**
 * Adds a text column computed by a {@link BatchModel} (e.g. a jitLLM prompt per row) over the
 * selected rows only: put the cheap GPU filter first and the expensive model sees fewer rows.
 */
@CompileStatic
class EnrichOperator implements Operator {
    private final Operator child
    private final String input, output
    private final BatchModel model
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private VarCharVector outVec
    private DeviceBatch out
    private DeviceBatch boundTo

    EnrichOperator(Operator child, String output, String input, BatchModel model, BufferAllocator allocator) {
        this.child = child
        this.input = input
        this.output = output
        this.model = model
        this.allocator = allocator
        outFields = new LinkedHashMap<>(child.outputFields)
        outFields[output] = new Field(output, new FieldType(true, ArrowType.Utf8.INSTANCE, null), null)
        stats = new Stats("Enrich[$output = ${model.name}($input)]")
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
            outVec = (VarCharVector) outFields[output].createVector(allocator)
            outVec.allocateNew(in.capacity)
            out.addVector(outVec)
            boundTo = in
        }
        outVec.reset()
        def src = (VarCharVector) in.vector(input)
        List<Integer> rows = []
        List<String> texts = []
        for (int r = 0; r < in.rowCount; r++) {
            if (!in.isSelected(r)) continue
            rows << r
            texts << (src.isNull(r) ? null : new String(src.get(r), 'UTF-8'))
        }
        def results = model.apply(texts)
        rows.eachWithIndex { Integer r, int i ->
            def text = results[i]
            if (text == null) outVec.setNull(r) else outVec.setSafe(r, text.getBytes('UTF-8'))
        }
        out.selection = in.selection
        out.rowCount = in.rowCount
        stats.batches++
        stats.rowsOut += rows.size()
        stats.nanos += System.nanoTime() - start
        out
    }

    void close() {
        if (out != null) { out.selection = null; out.close() }
        model.close()
        child.close()
    }
}
