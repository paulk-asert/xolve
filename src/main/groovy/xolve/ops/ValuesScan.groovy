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
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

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
                    dc.setNumber(n, (Number) v)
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
