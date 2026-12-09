package org.apache.xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.Field
import org.apache.xolve.memory.DeviceBatch
import org.apache.xolve.memory.DeviceColumn

/**
 * Rows from memory (maps), in batches: for tests, and the shape of an adapter that receives
 * rows from a host engine. Fixed-width numeric columns go into device columns.
 */
@CompileStatic
class ValuesScan implements Operator {
    private final Map<String, Field> fields
    private final Iterator<Map<String, Object>> rows
    private final BufferAllocator allocator
    private final int batchSize
    private final Stats stats = new Stats('ValuesScan')
    private DeviceBatch batch

    ValuesScan(List<Field> fields, Iterator<Map<String, Object>> rows, BufferAllocator allocator, int batchSize = 1024) {
        this.fields = fields.collectEntries { [it.name, it] }
        this.rows = rows
        this.allocator = allocator
        this.batchSize = batchSize
    }

    Map<String, Field> getOutputFields() { fields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [] }

    DeviceBatch next() {
        if (!rows.hasNext()) return null
        if (batch == null) {
            batch = new DeviceBatch(batchSize)
            fields.values().each { Field f ->
                if (DeviceColumn.supports(f.type)) batch.addDevice(new DeviceColumn(allocator, f, batchSize))
                else {
                    def v = (VarCharVector) f.createVector(allocator)
                    v.allocateNew(batchSize)
                    batch.addVector(v)
                }
            }
        }
        batch.columnNames.each { String c -> if (!batch.device(c)) ((VarCharVector) batch.vector(c)).reset() }
        int n = 0
        while (n < batchSize && rows.hasNext()) {
            def row = rows.next()
            fields.keySet().each { String c ->
                def v = row[c]
                def dc = batch.device(c)
                if (dc != null) {
                    if (v == null) dc.setNull(n)
                    else if (dc.float) dc.setFloat(n, ((Number) v).floatValue())
                    else if (dc.double) dc.setDouble(n, ((Number) v).doubleValue())
                    else dc.setInt(n, ((Number) v).intValue())
                } else {
                    def vv = (VarCharVector) batch.vector(c)
                    if (v == null) vv.setNull(n) else vv.setSafe(n, v.toString().getBytes('UTF-8'))
                }
            }
            n++
        }
        batch.rowCount = n
        stats.batches++
        stats.rowsOut += n
        batch
    }

    void close() { batch?.close() }
}
