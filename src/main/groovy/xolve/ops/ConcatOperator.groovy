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
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xolve.io.StringCodes
import xolve.memory.DeviceBatch

import java.nio.charset.StandardCharsets

/**
 * Adds a string column made of others and constants, one after the other (SQL's ||), on the host, for the
 * selected rows: NULL where any of the columns is. Over one column whose codes the scan gives, each
 * distinct string is put together once, and the new column has codes too.
 */
@CompileStatic
class ConcatOperator implements Operator {
    private final Operator child
    private final String output
    /** a column's name, or a constant's bytes */
    private final List<Object> parts
    private final List<String> inputs
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private VarCharVector outVec
    private DeviceBatch out, boundTo
    private StringCodes outCodes
    private int[] known = new int[0]
    private byte[] buffer = new byte[256]
    private long byCode, byRow

    ConcatOperator(Operator child, String output, List<Object> parts, BufferAllocator allocator) {
        this.child = child
        this.output = output
        this.parts = parts
        this.inputs = inputs(parts)
        this.allocator = allocator
        inputs.each { String c ->
            def f = child.outputFields[c]
            if (f == null) throw new IllegalArgumentException("Unknown column '$c', have ${child.outputFields.keySet()}")
            if (!(f.type instanceof ArrowType.Utf8)) throw new UnsupportedOperationException("${describe(parts)}: '$c' is ${f.type}, not a string")
        }
        outFields = new LinkedHashMap<>(child.outputFields)
        outFields[output] = new Field(output, new FieldType(true, ArrowType.Utf8.INSTANCE, null), null)
        stats = new Stats("Concat[$output = ${describe(parts)}]")
    }

    /** the columns, each once */
    static List<String> inputs(List<Object> parts) { parts.findAll { it instanceof String }.unique(false) as List<String> }

    static String describe(List<Object> parts) {
        parts.collect { it instanceof String ? it : "'${new String((byte[]) it, StandardCharsets.UTF_8).replace("'", "''")}'" }.join(' || ')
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
        outVec.reset()
        def codes = inputs.size() == 1 ? in.stringCodes[inputs[0]] : null
        if (codes != null) byCodes(codes, in, n) else byRows(in, n)
        out.selection = in.selection
        out.rowCount = n
        stats.batches++
        stats.rowsOut += in.selectedCount()
        stats.detail = String.format('%,d rows by code, %,d row by row', byCode, byRow)
        stats.nanos += System.nanoTime() - start
        out
    }

    private void byCodes(StringCodes codes, DeviceBatch in, int n) {
        int[] c = codes.codes
        if (outCodes == null) outCodes = new StringCodes(output, c.length)
        if (outCodes.codes.length < c.length) outCodes.codes = new int[c.length]
        out.stringCodes[output] = outCodes
        int[] o = outCodes.codes
        def selection = in.selection
        for (int r = 0; r < n; r++) {
            int code = c[r]
            if (code < 0 || (selection != null && !selection.get(r))) { outVec.setNull(r); o[r] = -1; continue }
            if (code >= known.length) {
                int from = known.length
                known = Arrays.copyOf(known, Math.max(code + 1, Math.max(64, from * 2)))
                Arrays.fill(known, from, known.length, -1)
            }
            int to = known[code]
            if (to < 0) {
                byte[] value = codes.values[code]
                int length = 0
                for (Object p : parts) length = append(p instanceof byte[] ? (byte[]) p : value, length)
                to = outCodes.code(Arrays.copyOf(buffer, length))
                known[code] = to
            }
            outVec.setSafe(r, outCodes.values[to])
            o[r] = to
        }
        byCode += n
    }

    private void byRows(DeviceBatch in, int n) {
        out.stringCodes.remove(output)
        int m = parts.size()
        def selection = in.selection
        VarCharVector[] columns = new VarCharVector[m]
        byte[][] constants = new byte[m][]
        for (int i = 0; i < m; i++) {
            Object p = parts[i]
            if (p instanceof byte[]) constants[i] = (byte[]) p else columns[i] = (VarCharVector) in.vector((String) p)
        }
        rows:
        for (int r = 0; r < n; r++) {
            if (selection != null && !selection.get(r)) { outVec.setNull(r); continue }
            int length = 0
            for (int i = 0; i < m; i++) {
                if (constants[i] != null) { length = append(constants[i], length); continue }
                VarCharVector v = columns[i]
                if (v.isNull(r)) { outVec.setNull(r); continue rows }
                length = append(v.get(r), length)
            }
            outVec.setSafe(r, buffer, 0, length)
        }
        byRow += n
    }

    private int append(byte[] s, int at) {
        if (at + s.length > buffer.length) buffer = Arrays.copyOf(buffer, Math.max(at + s.length, buffer.length * 2))
        System.arraycopy(s, 0, buffer, at, s.length)
        at + s.length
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
