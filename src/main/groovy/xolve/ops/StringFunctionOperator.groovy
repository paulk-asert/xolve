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
import xolve.memory.DeviceColumn

/**
 * Adds a column that is a function of a string column ({@link StringFn}: LOWER, SUBSTRING, REPLACE,
 * CHAR_LENGTH...), on the host, for the selected rows. What follows reads it as any column: predicates,
 * GROUP BY, join keys, output; a length or a position is an INT the kernels compute with. Where the scan gives the
 * input's codes (StringCodes), each distinct string is converted once, and a new string column has codes too.
 */
@CompileStatic
class StringFunctionOperator implements Operator {
    private final Operator child
    private final String input, output
    private final StringFn function
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private VarCharVector outVec
    private DeviceColumn outInts          // instead of outVec, for a length or a position
    private DeviceBatch out, boundTo
    /** the output's codes, and each input code's (or its length), -1 until it is converted */
    private StringCodes outCodes
    private int[] known = new int[0]
    private long byCode, byRow

    StringFunctionOperator(Operator child, String output, String input, StringFn function, BufferAllocator allocator) {
        this.child = child
        this.input = input
        this.output = output
        this.function = function
        this.allocator = allocator
        def f = child.outputFields[input]
        if (f == null) throw new IllegalArgumentException("Unknown column '$input', have ${child.outputFields.keySet()}")
        if (!(f.type instanceof ArrowType.Utf8)) throw new UnsupportedOperationException("${function.of(input)}: '$input' is ${f.type}, not a string")
        outFields = new LinkedHashMap<>(child.outputFields)
        outFields[output] = function.whole ? DeviceColumn.int32(output) : new Field(output, new FieldType(true, ArrowType.Utf8.INSTANCE, null), null)
        stats = new Stats("StringFunction[$output = ${function.of(input)}]")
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
        def src = (VarCharVector) in.vector(input)
        def codes = in.stringCodes[input]
        outVec?.reset()
        if (function.whole) lengths(codes, src, in, n)
        else if (codes != null) byCodes(codes, in, n)
        else byRows(src, in, n)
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
            if (code >= known.length) grow(code)
            int to = known[code]
            if (to < 0) { to = outCodes.code(function.apply(codes.values[code])); known[code] = to }
            outVec.setSafe(r, outCodes.values[to])
            o[r] = to
        }
        byCode += n
    }

    private void byRows(VarCharVector src, DeviceBatch in, int n) {
        out.stringCodes.remove(output)
        def selection = in.selection
        for (int r = 0; r < n; r++) {
            if (src.isNull(r) || (selection != null && !selection.get(r))) outVec.setNull(r)
            else outVec.setSafe(r, function.apply(src.get(r)))
        }
        byRow += n
    }

    private void grow(int code) {
        int from = known.length
        known = Arrays.copyOf(known, Math.max(code + 1, Math.max(64, from * 2)))
        Arrays.fill(known, from, known.length, -1)
    }

    private void lengths(StringCodes codes, VarCharVector src, DeviceBatch in, int n) {
        int[] c = codes?.codes
        def selection = in.selection
        for (int r = 0; r < n; r++) {
            if ((c == null ? src.isNull(r) : c[r] < 0) || (selection != null && !selection.get(r))) { outInts.setNull(r); continue }
            if (c == null) { outInts.setInt(r, function.whole(src.get(r))); continue }
            int code = c[r]
            if (code >= known.length) grow(code)
            if (known[code] < 0) known[code] = function.whole(codes.values[code])
            outInts.setInt(r, known[code])
        }
        if (c == null) byRow += n else byCode += n
    }

    private void bind(DeviceBatch in) {
        if (out != null) { out.selection = null; out.close() }
        out = new DeviceBatch(in.capacity)
        in.columnNames.each { String c -> in.device(c) ? out.addDevice(in.device(c), false) : out.addVector(in.vector(c), false) }
        out.stringCodes.putAll(in.stringCodes)
        if (function.whole) outInts = out.addDevice(new DeviceColumn(allocator, outFields[output], in.capacity))
        else {
            outVec = (VarCharVector) outFields[output].createVector(allocator)
            outVec.allocateNew(in.capacity)
            out.addVector(outVec)
        }
        boundTo = in
    }

    void close() {
        if (out != null) { out.selection = null; out.close() }
        child.close()
    }
}
