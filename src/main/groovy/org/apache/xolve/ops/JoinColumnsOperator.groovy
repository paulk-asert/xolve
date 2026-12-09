package org.apache.xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.xolve.expr.JoinValue
import org.apache.xolve.expr.RowEvaluator
import org.apache.xolve.memory.DeviceBatch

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
