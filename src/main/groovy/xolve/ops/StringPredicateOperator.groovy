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
import xolve.expr.StrPred
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

/**
 * String predicates ({@link StrPred}), evaluated on the host for the kernel that follows: each into
 * an INT device column of the planner's own, 1 (TRUE), 0 (FALSE) or NULL, which the kernel compares
 * with 1. Where the scan gives the column's scan-wide codes (StringCodes), a predicate is evaluated
 * once per distinct string and each row looks its code's answer up; otherwise row by row, on the
 * bytes. Only selected rows are evaluated (the others are NULL). The columns are never in the output.
 */
@CompileStatic
class StringPredicateOperator implements Operator {
    private final Operator child
    private final Map<String, xolve.expr.HostStringTest> tests = new LinkedHashMap<>()
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private DeviceBatch out
    private DeviceBatch boundTo
    private final Map<String, DeviceColumn> results = [:]

    StringPredicateOperator(Operator child, Map<String, StrPred> predicates, BufferAllocator allocator) {
        this.child = child
        this.allocator = allocator
        outFields = new LinkedHashMap<>(child.outputFields)
        predicates.each { String output, StrPred p ->
            def f = child.outputFields[p.column]
            if (f == null) throw new IllegalArgumentException("Unknown column '${p.column}', have ${child.outputFields.keySet()}")
            if (!(f.type instanceof ArrowType.Utf8)) throw new UnsupportedOperationException("$p: '${p.column}' is ${f.type}, not a string")
            tests[output] = new xolve.expr.HostStringTest(p)
            outFields[output] = DeviceColumn.int32(output)
        }
        stats = new Stats("StringPredicates[${predicates.values().join(', ')}]")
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
        tests.each { String output, xolve.expr.HostStringTest t ->
            String c = t.matcher.pred.column
            t.fill((VarCharVector) in.vector(c), in.stringCodes[c], in.selection, results[output], n)
        }
        out.rowCount = n
        out.selection = in.selection
        stats.batches++
        stats.rowsOut += in.selectedCount()
        stats.detail = String.format('%,d rows by code, %,d row by row', tests.values().sum(0L) { it.byCode } as long,
                tests.values().sum(0L) { it.byRow } as long)
        stats.nanos += System.nanoTime() - start
        out
    }

    private void bind(DeviceBatch in) {
        if (out != null) { out.selection = null; out.close() }
        int capacity = Math.max(8, (in.capacity + 7) & ~7)
        out = new DeviceBatch(capacity)
        in.columnNames.each { String c -> in.device(c) ? out.addDevice(in.device(c), false) : out.addVector(in.vector(c), false) }
        out.stringCodes.putAll(in.stringCodes)
        tests.keySet().each { String output -> results[output] = out.addDevice(new DeviceColumn(allocator, outFields[output], capacity)) }
        boundTo = in
    }

    void close() {
        if (out != null) { out.selection = null; out.close() }
        child.close()
    }
}
