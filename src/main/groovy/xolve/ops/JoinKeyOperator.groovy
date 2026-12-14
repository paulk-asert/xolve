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
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.SmallIntVector
import org.apache.arrow.vector.TinyIntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

import java.nio.charset.StandardCharsets
import java.util.stream.IntStream

/**
 * A join's key, when it isn't one INT column on both sides (a BIGINT, a string, several columns),
 * as the build side's dense id: for each selected probe row, the key is looked up on the host in
 * the table's map and the id (NULL if no build row has the key, or a key column is NULL) written
 * to an INT device column. The probe, the build columns and a one-to-many expand then work on
 * that column in kernels, as for an INT key. The column is the planner's, never in the output.
 */
@CompileStatic
class JoinKeyOperator implements Operator {
    private final Operator child
    private final JoinTable table
    private final List<String> keys
    private final String output
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private DeviceBatch out
    private DeviceBatch boundTo
    private DeviceColumn ids
    private long found

    JoinKeyOperator(Operator child, JoinTable table, List<String> keys, String output, BufferAllocator allocator) {
        this.child = child
        this.table = table
        this.keys = keys
        this.output = output
        this.allocator = allocator
        keys.each { String k ->
            def f = child.outputFields[k]
            if (f == null) throw new IllegalArgumentException("join: no column '$k' on this side, it has ${child.outputFields.keySet()}")
            if (!(f.type instanceof ArrowType.Int || f.type instanceof ArrowType.Utf8)) {
                throw new UnsupportedOperationException("join: the key '$k' must be an integer or a string, it is ${f.type}")
            }
        }
        outFields = new LinkedHashMap<>(child.outputFields)
        outFields[output] = DeviceColumn.int32(output)
        stats = new Stats("JoinKey[${keys.join(', ')} -> $table]")
    }

    Map<String, Field> getOutputFields() { outFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    DeviceBatch next() {
        def in = child.next()
        if (in == null) return null
        long start = System.nanoTime()
        if (in !== boundTo) bind(in)
        List<FieldVector> vectors = keys.collect { in.vector(it) }
        int n = in.rowCount
        boolean whole = table.longIds != null && (vectors[0] instanceof IntVector || vectors[0] instanceof BigIntVector)
        if (whole) lookUp(vectors[0], in, n)
        else for (int r = 0; r < n; r++) {
            if (!in.isSelected(r)) { ids.setNull(r); continue }
            Object key
            if (vectors.size() == 1) {
                key = part(vectors[0], r)
            } else {
                List<Object> parts = new ArrayList<>(vectors.size())
                for (FieldVector v : vectors) parts.add(part(v, r))
                key = parts.contains(null) ? null : parts
            }
            int id = key == null ? -1 : table.idOf(key)
            if (id < 0) ids.setNull(r)
            else { ids.setInt(r, id); found++ }
        }
        ids.valueCount = n
        out.rowCount = n
        out.selection = in.selection
        stats.batches++
        stats.rowsOut += in.selectedCount()
        stats.detail = String.format('%,d keys found', found)
        stats.nanos += System.nanoTime() - start
        out
    }

    /** rows looked up at a time by one thread: a multiple of 8, as two must not write one byte of the validity bits */
    private static final int ROWS_PER_TASK = 8 * 1024

    /** one INT or BIGINT key: read on raw memory, looked up without an object, on several threads */
    private void lookUp(FieldVector v, DeviceBatch in, int n) {
        if (n == 0) return
        def table = this.table.longIds
        boolean wide = v instanceof BigIntVector, nulls = v.nullCount > 0, all = in.selection == null
        def values = java.lang.foreign.MemorySegment.ofAddress(v.dataBuffer.memoryAddress()).reinterpret(n * (wide ? 8L : 4L))
        int tasks = (n + ROWS_PER_TASK - 1).intdiv(ROWS_PER_TASK) as int
        found += IntStream.range(0, tasks).parallel().mapToLong { int t ->
            lookUp(v, in, table, values, wide, nulls, all, t * ROWS_PER_TASK, Math.min(n, (t + 1) * ROWS_PER_TASK))
        }.sum()
    }

    private long lookUp(FieldVector v, DeviceBatch in, JoinTable.LongIds table, java.lang.foreign.MemorySegment values, boolean wide, boolean nulls, boolean all, int from, int to) {
        long hits = 0L
        for (int r = from; r < to; r++) {
            int id = -1
            if ((all || in.isSelected(r)) && !(nulls && v.isNull(r))) {
                id = table.get(wide ? values.getAtIndex(java.lang.foreign.ValueLayout.JAVA_LONG, r) : (long) values.getAtIndex(java.lang.foreign.ValueLayout.JAVA_INT, r))
            }
            if (id < 0) ids.setNull(r)
            else { ids.setInt(r, id); hits++ }
        }
        hits
    }

    /** one key column's value, as the table's map holds it (see JoinTable.keyPart) */
    private static Object part(FieldVector v, int r) {
        if (v.isNull(r)) return null
        if (v instanceof IntVector) return (long) ((IntVector) v).get(r)
        if (v instanceof BigIntVector) return ((BigIntVector) v).get(r)
        if (v instanceof VarCharVector) return new String(((VarCharVector) v).get(r), StandardCharsets.UTF_8)
        if (v instanceof SmallIntVector) return (long) ((SmallIntVector) v).get(r)
        if (v instanceof TinyIntVector) return (long) ((TinyIntVector) v).get(r)
        JoinTable.keyPart(v.getObject(r))
    }

    private void bind(DeviceBatch in) {
        if (out != null) { out.selection = null; out.close() }
        int capacity = Math.max(8, (in.capacity + 7) & ~7)
        out = new DeviceBatch(capacity)
        in.columnNames.each { String c -> in.device(c) ? out.addDevice(in.device(c), false) : out.addVector(in.vector(c), false) }
        ids = out.addDevice(new DeviceColumn(allocator, outFields[output], capacity))
        boundTo = in
    }

    void close() {
        if (out != null) { out.selection = null; out.close() }
        child.close()
    }
}
