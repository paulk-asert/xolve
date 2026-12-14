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
import org.apache.arrow.vector.DateDayVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

/** Adds a string column: an INT, BIGINT or DATE column written out ({@link NumberText}), on the host, for the selected rows. */
@CompileStatic
class NumberTextOperator implements Operator {
    private final Operator child
    private final String input, output
    private final NumberText text
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private VarCharVector outVec
    private DeviceBatch out, boundTo

    NumberTextOperator(Operator child, String output, String input, NumberText text, BufferAllocator allocator) {
        this.child = child
        this.input = input
        this.output = output
        this.text = text
        this.allocator = allocator
        def f = child.outputFields[input]
        if (f == null) throw new IllegalArgumentException("Unknown column '$input', have ${child.outputFields.keySet()}")
        if (!(DeviceColumn.isInt32(f.type) || DeviceColumn.isDate32(f.type) || xolve.expr.WholeNumbers.isBigint(f))) throw new UnsupportedOperationException("'$input' is ${f.type}: whole numbers and dates are written as strings")
        outFields = new LinkedHashMap<>(child.outputFields)
        outFields[output] = new Field(output, new FieldType(true, ArrowType.Utf8.INSTANCE, null), null)
        stats = new Stats("NumberText[$output = $input]")
    }

    Map<String, Field> getOutputFields() { outFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    DeviceBatch next() {
        def in = child.next()
        if (in == null) return null
        long start = System.nanoTime()
        if (in !== boundTo) bind(in)
        int n = in.rowCount
        FieldVector v = in.vector(input)
        def selection = in.selection
        outVec.reset()
        // neighbouring rows are often the same: a sorted date, a year
        long last = 0
        byte[] written = null
        boolean any = false
        for (int r = 0; r < n; r++) {
            if (v.isNull(r) || (selection != null && !selection.get(r))) { outVec.setNull(r); continue }
            long x = v instanceof IntVector ? (long) ((IntVector) v).get(r) : v instanceof BigIntVector ? ((BigIntVector) v).get(r) : (long) ((DateDayVector) v).get(r)
            if (!any || x != last) { written = text.bytes(x); last = x; any = true }
            if (written == null) outVec.setNull(r) else outVec.setSafe(r, written)
        }
        out.selection = in.selection
        out.rowCount = n
        stats.batches++
        stats.rowsOut += in.selectedCount()
        stats.nanos += System.nanoTime() - start
        out
    }

    private void bind(DeviceBatch in) {
        if (out != null) { out.selection = null; out.close() }
        out = new DeviceBatch(in.capacity)
        in.columnNames.each { String c -> in.device(c) ? out.addDevice(in.device(c), false) : out.addVector(in.vector(c), false) }
        out.stringCodes.putAll(in.stringCodes)
        outVec = (VarCharVector) outFields[output].createVector(allocator)
        outVec.allocateNew(in.capacity)
        out.addVector(outVec)
        boundTo = in
    }

    void close() {
        if (out != null) { out.selection = null; out.close() }
        child.close()
    }
}
