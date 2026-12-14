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
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xolve.expr.Col
import xolve.expr.JoinValue
import xolve.expr.RowEvaluator
import xolve.memory.DeviceBatch

import java.nio.charset.StandardCharsets

/**
 * Adds a join's build columns that kernels can't carry (strings, BIGINTs) on the host: for each
 * selected row, the key is probed in the build table on the JVM and the value copied. The numeric
 * build columns, and the join's filter, are computed by kernels before this.
 */
@CompileStatic
class JoinColumnsOperator implements Operator {
    private final Operator child
    private final Map<String, JoinValue> values
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private final Map<String, FieldVector> outVecs = [:]
    private DeviceBatch out
    private DeviceBatch boundTo

    JoinColumnsOperator(Operator child, Map<String, JoinValue> values, BufferAllocator allocator) {
        this.child = child
        this.values = values
        this.allocator = allocator
        outFields = new LinkedHashMap<>(child.outputFields)
        values.each { String name, JoinValue v ->
            def type = v.table.column(v.column).type
            ArrowType arrow = type == 'string' ? ArrowType.Utf8.INSTANCE : type == 'long' ? new ArrowType.Int(64, true) : null
            if (arrow == null) throw new UnsupportedOperationException("join column ${v.column} has a type Xolve can't carry")
            outFields[name] = new Field(name, new FieldType(true, arrow, null), null)
        }
        stats = new Stats("JoinColumns[${values.collect { k, v -> "$k = $v" }.join(', ')}]")
    }

    Map<String, Field> getOutputFields() { outFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    DeviceBatch next() {
        def in = child.next()
        if (in == null) return null
        long start = System.nanoTime()
        if (in !== boundTo) bind(in)
        if (copy(in)) {
            out.selection = in.selection
            out.rowCount = in.rowCount
            stats.batches++
            stats.rowsOut += in.selectedCount()
            stats.nanos += System.nanoTime() - start
            return out
        }
        def row = { String c ->
            def o = in.vector(c).getObject(currentRow)
            o instanceof org.apache.arrow.vector.util.Text ? o.toString() : o
        } as RowEvaluator.Row
        outVecs.values().each { it.reset() }
        int selected = 0
        for (int r = 0; r < in.rowCount; r++) {
            if (!in.isSelected(r)) continue
            selected++
            currentRow = r
            values.each { String name, JoinValue v ->
                def x = RowEvaluator.eval(v, row)
                def vec = outVecs[name]
                if (x == null) vec.setNull(r)
                else if (vec instanceof VarCharVector) ((VarCharVector) vec).setSafe(r, x.toString().getBytes(StandardCharsets.UTF_8))
                else ((BigIntVector) vec).setSafe(r, ((Number) x).longValue())
            }
        }
        out.selection = in.selection
        out.rowCount = in.rowCount
        stats.batches++
        stats.rowsOut += selected
        stats.nanos += System.nanoTime() - start
        out
    }

    /**
     * The usual case, every column looked up by one INT column (a key, or a mapped key's id): the build
     * row of each row first, then a typed loop per column. False if a key is something else.
     */
    private boolean copy(DeviceBatch in) {
        for (JoinValue v : values.values()) if (!(v.key instanceof Col) || !(in.vector(((Col) v.key).name) instanceof IntVector)) return false
        int n = in.rowCount
        if (rows.length < n) rows = new int[Math.max(n, in.capacity)]
        JoinTable table = null
        String key = null
        for (Map.Entry<String, JoinValue> e : values.entrySet()) {
            def v = e.value
            if (!v.table.is(table) || ((Col) v.key).name != key) {
                table = v.table
                key = ((Col) v.key).name
                find(table, (IntVector) in.vector(key), in, n)
            }
            def vec = outVecs.get(e.key)
            def column = table.column(v.column)
            vec.reset()
            if (vec instanceof VarCharVector) strings((VarCharVector) vec, column.utf8Values, n)
            else longs((BigIntVector) vec, column, n)
        }
        true
    }

    /** by row: its build row, or -1 */
    private int[] rows = new int[0]

    private void find(JoinTable table, IntVector keys, DeviceBatch in, int n) {
        boolean all = in.selection == null, nulls = keys.nullCount > 0
        int[] rows = this.rows
        for (int r = 0; r < n; r++) rows[r] = (all || in.isSelected(r)) && !(nulls && keys.isNull(r)) ? table.rowOfInt(keys.get(r)) : -1
    }

    private void longs(BigIntVector to, JoinTable.Column from, int n) {
        long[] values = from.longValues
        List<Object> host = from.host
        int[] rows = this.rows
        for (int r = 0; r < n; r++) {
            int b = rows[r]
            if (b < 0 || host.get(b) == null) to.setNull(r) else to.setSafe(r, values[b])
        }
    }

    private void strings(VarCharVector to, byte[][] from, int n) {
        int[] rows = this.rows
        for (int r = 0; r < n; r++) {
            byte[] b = rows[r] < 0 ? (byte[]) null : from[rows[r]]
            if (b == null) to.setNull(r) else to.setSafe(r, b)
        }
    }

    private int currentRow

    private void bind(DeviceBatch in) {
        if (out != null) { out.selection = null; out.close() }
        out = new DeviceBatch(in.capacity)
        in.columnNames.each { String c -> in.device(c) ? out.addDevice(in.device(c), false) : out.addVector(in.vector(c), false) }
        outVecs.clear()
        values.keySet().each { String name ->
            def vec = outFields[name].createVector(allocator)
            vec.setInitialCapacity(in.capacity)
            vec.allocateNew()
            outVecs[name] = vec
            out.addVector(vec)
        }
        boundTo = in
    }

    void close() {
        if (out != null) { out.selection = null; out.close() }
        child.close()
    }
}
