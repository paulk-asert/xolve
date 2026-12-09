package org.apache.xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.xolve.Query
import org.apache.xolve.Result
import org.apache.xolve.exec.Backend
import org.apache.xolve.memory.DeviceColumn
import uk.ac.manchester.tornado.api.types.arrays.ByteArray
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray
import uk.ac.manchester.tornado.api.types.arrays.FloatArray
import uk.ac.manchester.tornado.api.types.arrays.IntArray

/**
 * The build side of a broadcast hash join: a small table (a dimension, or a query's result) keyed
 * by one INT column, laid out for kernels to probe. The probe side never becomes an operator of its
 * own: {@code JoinMatch} and {@code JoinValue} are expressions, so a join fuses into the kernels of
 * the filter, projection and aggregation around it, on the CPU and the GPU alike.
 * <p>
 * Two layouts, as Velox's hash table has: keys in a small range (at most 4 slots per row) index an
 * array directly ({@code array} mode); others go into an open-addressing table with linear probing
 * ({@code hash} mode), whose longest probe sequence is known once the table is built, so a kernel
 * probes with a loop of fixed length. Each key appears at most once (a dimension table): a build
 * side with duplicate keys is refused rather than multiplying rows.
 */
@CompileStatic
class JoinTable {
    /** build sides larger than this are refused: the table is copied to every probe and to the device */
    static int MAX_ROWS = Integer.getInteger('xolve.join.maxBuildRows', 16 * 1024 * 1024)

    /** the multiplier of the probe hash (Fibonacci hashing); kernels compute the same int arithmetic */
    static final int HASH_MUL = (int) 0x9E3779B1L

    @CompileStatic
    static class Column {
        final String name
        /** 'int', 'float', 'double' (kernels can read these) or 'string', 'long', 'other' (host only) */
        final String type
        final Object values      // IntArray, FloatArray or DoubleArray for kernel types
        final ByteArray valid    // 1 per non-null row; null when the column has no nulls
        final List<Object> host  // every value, as Result gives them (strings, longs...)

        Column(String name, String type, Object values, ByteArray valid, List<Object> host) {
            this.name = name; this.type = type; this.values = values; this.valid = valid; this.host = host
        }

        boolean isKernelType() { type in ['int', 'float', 'double'] }
    }

    final String name
    final String key
    final int rows
    /** 'array' or 'hash' */
    final String mode
    /** array mode: the smallest key, and the number of slots */
    final int minKey, range
    /** hash mode: slots - 1 (slots a power of two), and the longest probe sequence */
    final int mask, maxProbe
    /** array mode: the row of key (minKey + i), or -1; hash mode: (key, row) pairs, row -1 if empty */
    final IntArray table
    final Map<String, Column> columns
    private final int[] hostTable

    private JoinTable(String name, String key, int rows, String mode, int minKey, int range, int mask, int maxProbe,
                      int[] slots, Map<String, Column> columns) {
        this.name = name; this.key = key; this.rows = rows; this.mode = mode
        this.minKey = minKey; this.range = range; this.mask = mask; this.maxProbe = maxProbe
        this.hostTable = slots
        this.table = IntArray.fromArray(slots)
        this.columns = columns
    }

    /**
     * Runs the build query and lays out its result. {@code wanted}: output name -> build column, the
     * columns the join brings in (the key itself may be one of them).
     */
    static JoinTable build(String name, Query query, String key, Map<String, String> wanted, Backend backend) {
        Result result = query.execute(backend)
        Map<String, Field> fields = result.outputFields
        if (!fields.containsKey(key)) throw new IllegalArgumentException("join: the build side has no column '$key', it has ${fields.keySet()}")
        if (!DeviceColumn.isInt32(fields[key].type)) throw new UnsupportedOperationException("join: the key '$key' must be INT, it is ${fields[key].type}")
        wanted.values().each { String c ->
            if (!fields.containsKey(c)) throw new IllegalArgumentException("join: the build side has no column '$c', it has ${fields.keySet()}")
        }
        // rows with a NULL key never match: leave them out
        List<Map<String, Object>> data = result.rows.findAll { it[key] != null }
        if (data.size() > MAX_ROWS) {
            throw new UnsupportedOperationException("join: the build side has ${data.size()} rows, more than xolve.join.maxBuildRows (${MAX_ROWS})")
        }
        int n = data.size()
        int[] keys = new int[n]
        for (int r = 0; r < n; r++) keys[r] = ((Number) data[r][key]).intValue()
        Map<String, Column> columns = [:]
        wanted.each { String out, String c -> columns[out] = column(out, fields[c].type, data.collect { it[c] }) }
        layout(name, key, keys, columns)
    }

    private static JoinTable layout(String name, String key, int[] keys, Map<String, Column> columns) {
        int n = keys.length
        long min = Long.MAX_VALUE, max = Long.MIN_VALUE
        for (int k : keys) { min = Math.min(min, k); max = Math.max(max, k) }
        long span = n == 0 ? 0 : max - min + 1
        if (n == 0 || span <= Math.max(1024L, 4L * n)) {
            int range = (int) Math.max(1L, span)
            int[] slots = new int[range]
            Arrays.fill(slots, -1)
            int base = n == 0 ? 0 : (int) min
            for (int r = 0; r < n; r++) {
                int i = keys[r] - base
                if (slots[i] >= 0) duplicate(name, keys[r])
                slots[i] = r
            }
            return new JoinTable(name, key, n, 'array', base, range, 0, 0, slots, columns)
        }
        int capacity = Integer.highestOneBit(Math.max(2, n) * 2 - 1) * 2   // a power of two, at least twice the rows
        int mask = capacity - 1
        int[] slots = new int[capacity * 2]
        for (int s = 0; s < capacity; s++) slots[s * 2 + 1] = -1
        int longest = 1
        for (int r = 0; r < n; r++) {
            int s = slot(keys[r], mask)
            int probes = 1
            while (slots[s * 2 + 1] >= 0) {
                if (slots[s * 2] == keys[r]) duplicate(name, keys[r])
                s = (s + 1) & mask
                probes++
            }
            slots[s * 2] = keys[r]
            slots[s * 2 + 1] = r
            longest = Math.max(longest, probes)
        }
        new JoinTable(name, key, n, 'hash', 0, 0, mask, longest, slots, columns)
    }

    /** the first slot for a key: the generated kernels compute exactly this */
    static int slot(int key, int mask) {
        int h = key * HASH_MUL
        h = h ^ ((h >> 16) & 0xFFFF)
        h & mask
    }

    private static void duplicate(String name, int key) {
        throw new UnsupportedOperationException("join: the build side ($name) has key $key more than once; " +
                'only joins against unique keys (dimension tables) are supported')
    }

    private static Column column(String name, ArrowType type, List<Object> values) {
        int n = values.size()
        boolean nulls = values.any { it == null }
        ByteArray valid = null
        if (nulls) {
            valid = new ByteArray(Math.max(1, n))
            for (int r = 0; r < n; r++) valid.set(r, (byte) (values[r] == null ? 0 : 1))
        }
        if (DeviceColumn.supports(type)) {
            String kt = DeviceColumn.kernelType(type)
            Object array
            switch (kt) {
                case 'int':
                    def a = new IntArray(Math.max(1, n))
                    for (int r = 0; r < n; r++) a.set(r, values[r] == null ? 0 : ((Number) values[r]).intValue())
                    array = a
                    break
                case 'double':
                    def a = new DoubleArray(Math.max(1, n))
                    for (int r = 0; r < n; r++) a.set(r, values[r] == null ? 0d : ((Number) values[r]).doubleValue())
                    array = a
                    break
                default:
                    def a = new FloatArray(Math.max(1, n))
                    for (int r = 0; r < n; r++) a.set(r, values[r] == null ? 0f : ((Number) values[r]).floatValue())
                    array = a
            }
            return new Column(name, kt, array, valid, values)
        }
        String host = type instanceof ArrowType.Utf8 ? 'string' : type instanceof ArrowType.Int ? 'long' : 'other'
        new Column(name, host, null, null, values)
    }

    /** the build row of a key, or -1: the host-side probe, for row-at-a-time evaluation */
    int rowOf(Object key) {
        if (key == null) return -1
        int k = ((Number) key).intValue()
        if (mode == 'array') {
            long i = (long) k - minKey
            return i >= 0 && i < range ? hostTable[(int) i] : -1
        }
        int s = slot(k, mask)
        for (int p = 0; p < maxProbe; p++) {
            int r = hostTable[s * 2 + 1]
            if (r < 0) return -1
            if (hostTable[s * 2] == k) return r
            s = (s + 1) & mask
        }
        -1
    }

    /** a build column's value in a row, as the kernels see it (ints, floats, doubles) or as read (strings) */
    Object value(String column, int row) {
        def c = columns[column]
        if (c == null) throw new IllegalArgumentException("join: no build column '$column' in ${columns.keySet()}")
        row < 0 ? null : c.host[row]
    }

    Column column(String name) {
        def c = columns[name]
        if (c == null) throw new IllegalArgumentException("join: no build column '$name' in ${columns.keySet()}")
        c
    }

    /** what generated code depends on: changes the kernel class when the layout or the types change */
    String getSignature() {
        "$name:$mode:$minKey:$range:$mask:$maxProbe:" + columns.collect { k, c -> "$k=${c.type}${c.valid != null ? '?' : ''}" }.join(',')
    }

    String toString() {
        mode == 'array' ? "$name[$rows rows, array]" : "$name[$rows rows, hash, ≤$maxProbe probes]"
    }
}
