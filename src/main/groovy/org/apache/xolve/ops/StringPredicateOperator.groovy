package org.apache.xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.xolve.expr.StrPred
import org.apache.xolve.expr.StringMatcher
import org.apache.xolve.io.StringCodes
import org.apache.xolve.memory.DeviceBatch
import org.apache.xolve.memory.DeviceColumn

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
    private final Map<String, StringMatcher> matchers = new LinkedHashMap<>()
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private final Map<String, byte[]> answers = [:]   // output -> by code: 0 unknown, 1 FALSE, 2 TRUE, 3 NULL
    private DeviceBatch out
    private DeviceBatch boundTo
    private final Map<String, DeviceColumn> results = [:]
    private long byCode, byRow

    StringPredicateOperator(Operator child, Map<String, StrPred> predicates, BufferAllocator allocator) {
        this.child = child
        this.allocator = allocator
        outFields = new LinkedHashMap<>(child.outputFields)
        predicates.each { String output, StrPred p ->
            def f = child.outputFields[p.column]
            if (f == null) throw new IllegalArgumentException("Unknown column '${p.column}', have ${child.outputFields.keySet()}")
            if (!(f.type instanceof ArrowType.Utf8)) throw new UnsupportedOperationException("$p: '${p.column}' is ${f.type}, not a string")
            matchers[output] = new StringMatcher(p)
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
        matchers.each { String output, StringMatcher m ->
            def v = (VarCharVector) in.vector(m.pred.column)
            def dc = results[output]
            StringCodes sc = in.stringCodes[m.pred.column]
            if (sc != null) {
                byte[] known = answers[output]
                if (known == null || known.length < sc.size()) {
                    byte[] grown = new byte[Math.max(sc.size(), 64)]
                    if (known != null) System.arraycopy(known, 0, grown, 0, known.length)
                    answers[output] = known = grown
                }
                int[] codes = sc.codes
                for (int r = 0; r < n; r++) {
                    if (!in.isSelected(r)) { dc.setNull(r); continue }
                    int code = codes[r]
                    if (code < 0) { set(dc, r, m.test(null)); continue }
                    if (code >= known.length) {
                        byte[] grown = new byte[Math.max(code + 1, known.length * 2)]
                        System.arraycopy(known, 0, grown, 0, known.length)
                        answers[output] = known = grown
                    }
                    if (known[code] == 0) {
                        Boolean b = m.test(sc.values[code])
                        known[code] = (byte) (b == null ? 3 : b ? 2 : 1)
                    }
                    byte a = known[code]
                    if (a == 3) dc.setNull(r) else dc.setInt(r, a == 2 ? 1 : 0)
                }
                byCode += n
            } else {
                for (int r = 0; r < n; r++) {
                    if (!in.isSelected(r)) { dc.setNull(r); continue }
                    set(dc, r, m.test(v.isNull(r) ? null : v.get(r)))
                }
                byRow += n
            }
            dc.valueCount = n
        }
        out.rowCount = n
        out.selection = in.selection
        stats.batches++
        stats.rowsOut += in.selectedCount()
        stats.detail = String.format('%,d rows by code, %,d row by row', byCode, byRow)
        stats.nanos += System.nanoTime() - start
        out
    }

    private static void set(DeviceColumn dc, int r, Boolean b) {
        if (b == null) dc.setNull(r) else dc.setInt(r, b ? 1 : 0)
    }

    private void bind(DeviceBatch in) {
        if (out != null) { out.selection = null; out.close() }
        int capacity = Math.max(8, (in.capacity + 7) & ~7)
        out = new DeviceBatch(capacity)
        in.columnNames.each { String c -> in.device(c) ? out.addDevice(in.device(c), false) : out.addVector(in.vector(c), false) }
        out.stringCodes.putAll(in.stringCodes)
        matchers.keySet().each { String output -> results[output] = out.addDevice(new DeviceColumn(allocator, outFields[output], capacity)) }
        boundTo = in
    }

    void close() {
        if (out != null) { out.selection = null; out.close() }
        child.close()
    }
}
