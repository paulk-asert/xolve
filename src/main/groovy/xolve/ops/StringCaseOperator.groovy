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
 * Adds a string column that is another in lower or upper case (SQL's LOWER and UPPER), on the host,
 * for the selected rows. What follows reads it as any string column: string predicates, GROUP BY,
 * join keys, output. Where the scan gives the input's codes (StringCodes), each distinct string is
 * converted once, and the new column has codes too. The case rules are Unicode's, whatever the
 * machine's locale, as java.lang.String has them.
 */
@CompileStatic
class StringCaseOperator implements Operator {
    private final Operator child
    private final String input, output
    private final boolean upper
    private final BufferAllocator allocator
    private final Map<String, Field> outFields
    private final Stats stats
    private VarCharVector outVec
    private DeviceBatch out, boundTo
    /** the output's codes, and each input code's, -1 until it is converted */
    private StringCodes outCodes
    private int[] known = new int[0]
    private long byCode, byRow

    StringCaseOperator(Operator child, String output, String input, boolean upper, BufferAllocator allocator) {
        this.child = child
        this.input = input
        this.output = output
        this.upper = upper
        this.allocator = allocator
        def f = child.outputFields[input]
        if (f == null) throw new IllegalArgumentException("Unknown column '$input', have ${child.outputFields.keySet()}")
        if (!(f.type instanceof ArrowType.Utf8)) throw new UnsupportedOperationException("${upper ? 'UPPER' : 'LOWER'}($input): '$input' is ${f.type}, not a string")
        outFields = new LinkedHashMap<>(child.outputFields)
        outFields[output] = new Field(output, new FieldType(true, ArrowType.Utf8.INSTANCE, null), null)
        stats = new Stats("StringCase[$output = ${upper ? 'UPPER' : 'LOWER'}($input)]")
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
        outVec.reset()
        if (codes != null) byCodes(codes, in, n) else byRows(src, in, n)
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
            if (to < 0) { to = outCodes.code(convert(codes.values[code])); known[code] = to }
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
            else outVec.setSafe(r, convert(src.get(r)))
        }
        byRow += n
    }

    /** ASCII a byte at a time; anything else as java.lang.String does it */
    private byte[] convert(byte[] s) {
        int first = upper ? 97 : 65
        byte[] to = null
        for (int i = 0; i < s.length; i++) {
            int b = s[i]
            if (b < 0) {
                String t = new String(s, StandardCharsets.UTF_8)
                return (upper ? t.toUpperCase(Locale.ROOT) : t.toLowerCase(Locale.ROOT)).getBytes(StandardCharsets.UTF_8)
            }
            if (b >= first && b < first + 26) {
                if (to == null) to = s.clone()
                to[i] = (byte) (b ^ 32)
            }
        }
        to == null ? s : to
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
