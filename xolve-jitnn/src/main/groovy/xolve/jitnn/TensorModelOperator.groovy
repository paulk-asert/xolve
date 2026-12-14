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
package xolve.jitnn

import ai.beestream.jitnn.JitnnRuntime
import ai.beestream.jitnn.Tensor
import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Field
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.ops.Operator

/**
 * Applies a jitNN model to feature columns, batch by batch, adding its output as a column.
 * Features are handed over as tensors over the Arrow buffers themselves when the batch has no
 * nulls; a batch with nulls is copied (null features become 0 and those rows get a NULL output).
 */
@CompileStatic
class TensorModelOperator implements Operator {
    /** what a model does with a [rows, features] tensor */
    @CompileStatic
    interface Model {
        String getName()

        /** one int per row (cluster, class...) */
        int[] apply(Tensor features)
    }

    private final Operator child
    private final List<String> features
    private final String output
    private final Model model
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private DeviceBatch out, boundTo
    private DeviceColumn outCol
    boolean forceCopy = Boolean.getBoolean('xolve.jitnn.copy')
    long zeroCopyBatches, copiedBatches

    TensorModelOperator(Operator child, List<String> features, String output, Model model, BufferAllocator allocator) {
        this.child = child
        this.features = features
        this.output = output
        this.model = model
        this.allocator = allocator
        outFields = new LinkedHashMap<>(child.outputFields)
        outFields[output] = DeviceColumn.int32(output)
        stats = new Stats("TensorModel[$output = ${model.name}(${features.size()} features)]")
    }

    Map<String, Field> getOutputFields() { outFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    DeviceBatch next() {
        def in = child.next()
        if (in == null) return null
        long start = System.nanoTime()
        if (in !== boundTo) {
            if (out != null) { out.selection = null; out.close() }
            out = new DeviceBatch(in.capacity)
            in.columnNames.each { String c -> in.device(c) ? out.addDevice(in.device(c), false) : out.addVector(in.vector(c), false) }
            outCol = out.addDevice(new DeviceColumn(allocator, outFields[output], in.capacity))
            boundTo = in
        }
        int rows = in.rowCount
        boolean nulls = features.any { in.vector(it).nullCount > 0 }
        Tensor x
        if (nulls || forceCopy) {
            x = ColumnTensors.copied(in, features)
            copiedBatches++
        } else {
            x = ColumnTensors.features(in, features)
            zeroCopyBatches++
        }
        int[] result = model.apply(x)
        for (int r = 0; r < rows; r++) {
            boolean anyNull = nulls && features.any { in.vector(it).isNull(r) }
            if (anyNull) outCol.setNull(r) else outCol.setInt(r, result[r])
        }
        out.rowCount = rows
        out.selection = in.selection
        stats.batches++
        stats.rowsOut += out.selectedCount()
        stats.nanos += System.nanoTime() - start
        stats.detail = "jitNN ${JitnnRuntime.backend()}, ${zeroCopyBatches} zero-copy / ${copiedBatches} copied batches"
        out
    }

    void close() {
        if (out != null) { out.selection = null; out.close() }
        child.close()
    }
}
