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
package xolve.jitsql

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.DateDayVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.Field
import xolve.memory.DeviceBatch
import xolve.ops.HashAggregate
import xolve.ops.Operator

import java.util.function.Supplier

/** rows worked out elsewhere, when they are first asked for, as one batch */
@CompileStatic
class ResultScan implements Operator {
    private final Map<String, Field> fields
    private final BufferAllocator allocator
    private final Supplier<List<Object[]>> work
    private final Stats stats
    private DeviceBatch batch

    ResultScan(String name, Map<String, Field> fields, BufferAllocator allocator, Supplier<List<Object[]>> work) {
        this.fields = fields
        this.allocator = allocator
        this.work = work
        this.stats = new Stats(name)
    }

    Map<String, Field> getOutputFields() { fields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [] }

    DeviceBatch next() {
        if (batch != null) return null
        long start = System.nanoTime()
        List<Object[]> rows = work.get()
        batch = HashAggregate.resultBatch(fields, rows.size(), allocator)
        int c = 0
        for (String name : fields.keySet()) fill(batch.vector(name), rows, c++)
        batch.rowCount = rows.size()
        stats.nanos = System.nanoTime() - start
        stats.batches = 1
        stats.rowsOut = rows.size()
        batch
    }

    private static void fill(FieldVector v, List<Object[]> rows, int c) {
        int r = 0
        for (Object[] row : rows) {
            Object x = row[c]
            if (x == null) v.setNull(r)
            else if (v instanceof VarCharVector) ((VarCharVector) v).setSafe(r, x.toString().getBytes('UTF-8'))
            else if (v instanceof BigIntVector) ((BigIntVector) v).setSafe(r, ((Number) x).longValue())
            else if (v instanceof Float8Vector) ((Float8Vector) v).setSafe(r, ((Number) x).doubleValue())
            else if (v instanceof IntVector) ((IntVector) v).setSafe(r, Math.toIntExact(((Number) x).longValue()))
            else if (v instanceof DateDayVector) ((DateDayVector) v).setSafe(r, Math.toIntExact(((Number) x).longValue()))
            else throw new IllegalStateException("a vector of ${v.field}")
            r++
        }
    }

    void close() { batch?.close() }
}
