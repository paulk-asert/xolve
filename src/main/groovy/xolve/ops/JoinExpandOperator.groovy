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
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xolve.memory.Compaction
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

import java.nio.charset.StandardCharsets

/**
 * The probe side of a one-to-many join (a build side whose keys repeat): each selected probe row
 * comes out once per matching build row, with that row's columns; a left join also keeps a row
 * with no match, its build columns NULL. Rows are gathered by index into dense batches (probe
 * columns from the input, build columns from the build side), as device columns where kernels can
 * read them, so the filters, projections and aggregations after it run as kernels again.
 * <p>
 * An inner join's probe rows without a match are already dropped by a kernel filter before this
 * (a {@code JoinMatch}), as are filters on probe columns alone; filters on build columns come after.
 */
@CompileStatic
class JoinExpandOperator implements Operator {
    private final Operator child
    private final JoinTable table
    private final String probeKey
    private final List<String> buildColumns
    private final boolean left
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Map<String, FieldVector> buildVecs = [:]
    private final Stats stats

    private DeviceBatch in
    private int pos, offset     // the next probe row of `in`, and how many of its matches are out already
    private DeviceBatch out
    private final Map<String, FieldVector> outVecs = [:]
    private int[] probeIdx, buildIdx
    private long rowsIn

    JoinExpandOperator(Operator child, JoinTable table, String probeKey, List<String> buildColumns, boolean left, BufferAllocator allocator) {
        this.child = child
        this.table = table
        this.probeKey = probeKey
        this.buildColumns = buildColumns
        this.left = left
        this.allocator = allocator
        outFields = new LinkedHashMap<>(child.outputFields)
        outFields.values().each { Field f ->
            if (!DeviceColumn.supports(f.type) && !(f.type instanceof ArrowType.Utf8) && !isBigInt(f.type)) {
                throw new UnsupportedOperationException("join: column ${f.name} (${f.type}) can't pass through a one-to-many join")
            }
        }
        buildColumns.each { String c ->
            def v = buildVector(c, table.column(c))
            buildVecs[c] = v
            outFields[c] = table.column(c).type == 'bigint' ? DeviceColumn.int64(c, true, table.column(c).largest) : new Field(c, new FieldType(true, v.field.type, null), null)
        }
        stats = new Stats("JoinExpand[${left ? 'left ' : ''}$probeKey -> $table]")
    }

    private static boolean isBigInt(ArrowType t) { t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 64 }

    /** a build column as an Arrow vector of rows + 1 values: the last one NULL, for a left join's misses */
    private FieldVector buildVector(String name, JoinTable.Column c) {
        int n = table.rows
        FieldVector v
        switch (c.type) {
            case 'int': v = new IntVector(name, allocator); break
            case 'float': v = new Float4Vector(name, FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)), allocator); break
            case 'double': v = new Float8Vector(name, allocator); break
            case 'long': case 'bigint': v = new BigIntVector(name, allocator); break
            case 'timestamp': v = new org.apache.arrow.vector.TimeStampMicroVector(name, allocator); break
            case 'instant': v = (FieldVector) DeviceColumn.instant(name).createVector(allocator); break
            case 'string': v = new VarCharVector(name, allocator); break
            default: throw new UnsupportedOperationException("join: build column $name has a type Xolve can't carry")
        }
        v.setInitialCapacity(n + 1)
        v.allocateNew()
        for (int r = 0; r < n; r++) {
            def x = c.host[r]
            if (x == null) { v.setNull(r); continue }
            if (v instanceof IntVector) ((IntVector) v).setSafe(r, ((Number) x).intValue())
            else if (v instanceof Float4Vector) ((Float4Vector) v).setSafe(r, ((Number) x).floatValue())
            else if (v instanceof Float8Vector) ((Float8Vector) v).setSafe(r, ((Number) x).doubleValue())
            else if (v instanceof BigIntVector) ((BigIntVector) v).setSafe(r, ((Number) x).longValue())
            else if (v instanceof org.apache.arrow.vector.TimeStampVector) ((org.apache.arrow.vector.TimeStampVector) v).setSafe(r, ((Number) x).longValue())
            else ((VarCharVector) v).setSafe(r, x.toString().getBytes(StandardCharsets.UTF_8))
        }
        v.setNull(n)
        v.valueCount = n + 1
        v
    }

    Map<String, Field> getOutputFields() { outFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    /**
     * Each output batch is gathered from one input batch (the child refills its batch on every
     * call, so the rows of one can't wait for the next): a probe row with more matches than fit
     * carries over into the next call.
     */
    DeviceBatch next() {
        while (true) {
            if (in == null || pos >= in.rowCount) {
                in = child.next()
                if (in == null) return null
                pos = 0; offset = 0
                rowsIn += in.selectedCount()
            }
            long start = System.nanoTime()
            if (out == null) bind(in.capacity)
            int k = fill()
            if (k > 0) {
                gather(k)
                stats.batches++
                stats.rowsOut += k
                stats.nanos += System.nanoTime() - start
                stats.detail = String.format('%,d probe rows in', rowsIn)
                return out
            }
            stats.nanos += System.nanoTime() - start
        }
    }

    /** the (probe row, build row) pairs of the next output batch, up to its capacity */
    private int fill() {
        int cap = out.capacity
        def keys = (IntVector) in.vector(probeKey)
        int k = 0
        while (pos < in.rowCount && k < cap) {
            int r = pos
            int first = in.isSelected(r) && !keys.isNull(r) ? table.rowOf(keys.get(r)) : -1
            if (first < 0) {
                if (left && in.isSelected(r)) { probeIdx[k] = r; buildIdx[k] = table.rows; k++ }
                pos++
                continue
            }
            int count = table.count(first)
            while (offset < count && k < cap) {
                probeIdx[k] = r
                buildIdx[k] = first + offset
                k++; offset++
            }
            if (offset == count) { pos++; offset = 0 }
        }
        k
    }

    private void gather(int k) {
        in.columnNames.each { String c -> if (outVecs.containsKey(c)) Compaction.compact(in.vector(c), probeIdx, k, outVecs[c]) }
        buildColumns.each { String c -> Compaction.compact(buildVecs[c], buildIdx, k, outVecs[c]) }
        out.setRowCount(k)
    }

    private void bind(int inCapacity) {
        int cap = Math.max(8, (inCapacity + 7) & ~7)
        out = new DeviceBatch(cap)
        probeIdx = new int[cap]
        buildIdx = new int[cap]
        outFields.each { String name, Field f ->
            if (DeviceColumn.supports(f.type) || DeviceColumn.isInt64(f)) {
                def dc = out.addDevice(new DeviceColumn(allocator, f, cap))
                outVecs[name] = dc.vector
            } else {
                def v = f.createVector(allocator)
                if (v instanceof VarCharVector) ((VarCharVector) v).allocateNew(cap * 16L, cap)
                else { v.setInitialCapacity(cap); v.allocateNew() }
                outVecs[name] = out.addVector(v)
            }
        }
    }

    void close() {
        out?.close()
        buildVecs.values().each { it.close() }
        child.close()
    }
}
