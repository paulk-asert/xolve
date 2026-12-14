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
package xolve.memory

import groovy.transform.CompileStatic
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.types.pojo.Schema
import uk.ac.manchester.tornado.api.types.arrays.ByteArray

import java.lang.foreign.MemorySegment

/**
 * A batch of rows: Arrow vectors (the lingua franca with Spark, Flink, Arrow Flight, Python...)
 * plus, for fixed-width numeric columns, the TornadoVM views over the very same memory.
 * <p>
 * Like Velox's SelectivityVector, a filter doesn't compact the batch: it attaches a selection
 * bitmap and downstream operators skip unselected rows. Nothing is copied to apply a filter.
 * <p>
 * Batches are recycled: a producer refills the same batch on every {@code next()}, which is what
 * lets a compiled TornadoVM plan stay bound to the same buffers for the whole query.
 */
@CompileStatic
class DeviceBatch implements AutoCloseable {
    final int capacity
    private final Map<String, DeviceColumn> device = [:]
    private final Map<String, FieldVector> vectors = [:]
    private final List<AutoCloseable> owned = []
    int rowCount
    /** selected rows, or null when every row is selected */
    Bitmap selection
    /** string columns a scan also gave scan-wide codes for (see StringCodes), by name */
    final Map<String, xolve.io.StringCodes> stringCodes = [:]

    DeviceBatch(int capacity) {
        this.capacity = capacity
    }

    DeviceColumn addDevice(DeviceColumn col, boolean owns = true) {
        device[col.name] = col
        vectors[col.name] = col.vector
        if (owns) owned << col
        col
    }

    /** the same column under another name (not owned): lets an operator see a producer's columns renamed */
    DeviceColumn alias(String name, DeviceColumn col) {
        device[name] = col
        vectors[name] = col.vector
        col
    }

    FieldVector addVector(FieldVector v, boolean owns = true) {
        vectors[v.name] = v
        if (owns) owned << v
        v
    }

    DeviceColumn device(String name) { device[name] }

    FieldVector vector(String name) {
        def v = vectors[name]
        if (v == null) throw new IllegalArgumentException("No column '$name' in batch ${vectors.keySet()}")
        v
    }

    boolean has(String name) { vectors.containsKey(name) }

    Set<String> getColumnNames() { vectors.keySet() }

    void setRowCount(int n) {
        rowCount = n
        vectors.values().each { it.valueCount = n }
    }

    boolean isSelected(int row) {
        selection == null || selection.get(row)
    }

    int selectedCount() {
        selection == null ? rowCount : selection.cardinality(rowCount)
    }

    /** An Arrow view of the batch, e.g. to hand to Arrow Flight, Spark or PyArrow. Selection is not applied. */
    VectorSchemaRoot toArrow() {
        def vs = vectors.values().toList()
        new VectorSchemaRoot(vs.collect { it.field }, vs, rowCount)
    }

    Schema getSchema() { new Schema(vectors.values().collect { it.field }) }

    void close() {
        owned.reverseEach { it.close() }
        selection?.close()
    }

    /** A bitmap in Arrow's layout (LSB first) that kernels can also write, as a TornadoVM ByteArray. */
    @CompileStatic
    static class Bitmap implements AutoCloseable {
        final ArrowBuf buf
        final ByteArray bytes
        final int capacity

        Bitmap(BufferAllocator allocator, int capacity) {
            this.capacity = capacity
            long n = capacity.intdiv(8) as long
            buf = allocator.buffer(DeviceColumn.HEADER + n)
            buf.setZero(0, buf.capacity())
            bytes = ByteArray.fromSegmentShallow(MemorySegment.ofAddress(buf.memoryAddress()).reinterpret(DeviceColumn.HEADER + n))
        }

        boolean get(int row) {
            ((buf.getByte(DeviceColumn.HEADER + (row >> 3)) >> (row & 7)) & 1) != 0
        }

        void set(int row, boolean on) {
            long at = DeviceColumn.HEADER + (row >> 3)
            int b = buf.getByte(at)
            buf.setByte(at, on ? (b | (1 << (row & 7))) : (b & ~(1 << (row & 7))))
        }

        int cardinality(int rows) {
            int count = 0
            int fullBytes = rows >> 3
            for (int b = 0; b < fullBytes; b++) count += Integer.bitCount(buf.getByte(DeviceColumn.HEADER + b) & 0xff)
            for (int r = fullBytes << 3; r < rows; r++) if (get(r)) count++
            count
        }

        private boolean closed

        void close() {
            if (!closed) { closed = true; buf.close() }
        }
    }
}
