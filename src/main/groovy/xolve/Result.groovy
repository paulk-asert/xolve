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
package xolve

import groovy.transform.CompileDynamic
import groovy.transform.CompileStatic
import org.apache.arrow.vector.FieldVector
import xolve.memory.DeviceBatch
import xolve.ops.ComputeOperator
import xolve.ops.Operator

@CompileStatic
class Result {
    final List<Map<String, Object>> rows
    final long nanos
    final String backend
    final List<String> profile = []
    final List<String> kernels = []
    /** the columns of the result, with their types */
    final Map<String, org.apache.arrow.vector.types.pojo.Field> outputFields

    Result(List<Map<String, Object>> rows, long nanos, Operator root, String backend) {
        this.rows = rows
        this.nanos = nanos
        this.backend = backend
        this.outputFields = new LinkedHashMap<>(root.outputFields)
        collect(root, 0)
    }

    private void collect(Operator op, int depth) {
        profile << ('  ' * depth) + op.stats.toString()
        if (op instanceof ComputeOperator && ((ComputeOperator) op).kernel) kernels << ((ComputeOperator) op).kernel.source
        op.children.each { collect(it, depth + 1) }
    }

    static List<Map<String, Object>> rowsOf(DeviceBatch b, int limit) {
        List<Map<String, Object>> out = []
        List<FieldVector> vs = b.columnNames.collect { b.vector(it) }
        for (int r = 0; r < b.rowCount && out.size() < limit; r++) {
            if (!b.isSelected(r)) continue
            Map<String, Object> row = [:]
            vs.each { FieldVector v ->
                def o = v.getObject(r)
                if (o instanceof org.apache.arrow.vector.util.Text) o = o.toString()
                else if (o != null && v instanceof org.apache.arrow.vector.DateDayVector) o = java.time.LocalDate.ofEpochDay(((Integer) o).longValue())
                else if (o != null && v instanceof org.apache.arrow.vector.TimeStampMicroTZVector) o = xolve.expr.TimeFn.dateTime((Long) o).toInstant(java.time.ZoneOffset.UTC)
                row[v.name] = o
            }
            out << row
        }
        out
    }

    @CompileDynamic
    String table(List<String> sortBy = null) {
        def data = sortBy ? rows.toSorted { Map a, Map b -> sortBy.collect { (a[it] as Comparable) <=> (b[it] as Comparable) }.find { it != 0 } ?: 0 } : rows
        if (!data) return '(no rows)'
        List<String> cols = data[0].keySet().toList()
        def fmt = { Object v -> v instanceof Double || v instanceof Float ? String.format('%,.2f', v) : String.valueOf(v) }
        def widths = cols.collect { String c -> Math.max(c.size(), data.collect { Map r -> fmt(r[c]).size() }.max()) }
        def line = { List<String> vals -> vals.withIndex().collect { String v, int i -> v.padLeft(widths[i]) }.join(' | ') }
        ([line(cols), widths.collect { '-' * it }.join('-+-')] + data.collect { Map r -> line(cols.collect { fmt(r[it]) }) }).join('\n')
    }
}
