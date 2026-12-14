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
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.DateDayVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.TimeStampMicroTZVector
import org.apache.arrow.vector.TimeStampMicroVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xolve.Query
import xolve.exec.Backend
import xolve.expr.StrPred
import xolve.expr.StringMatcher
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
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
 * probes with a loop of fixed length.
 * <p>
 * A key may appear more than once (one-to-many): the build rows are then ordered by key, the table
 * maps each distinct key to its first row, and {@link #count} says how many rows follow it. Kernels
 * still probe for a match (filters, semi and anti joins); {@code JoinExpandOperator} multiplies the
 * probe rows that bring build columns in.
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
        /** 'int', 'float', 'double', 'timestamp', 'instant', 'bigint' (kernels can read these) or 'string', 'long' (a BIGINT nothing computes with), 'other' (host only) */
        final String type
        final Object values      // IntArray, FloatArray, DoubleArray or LongArray for kernel types
        final ByteArray valid    // 1 per non-null row; null when the column has no nulls
        final List<Object> host  // every value, as Result gives them (strings, longs...)

        Column(String name, String type, Object values, ByteArray valid, List<Object> host) {
            this.name = name; this.type = type; this.values = values; this.valid = valid; this.host = host
        }

        private volatile long[] longs
        private volatile byte[][] bytes

        /** a BIGINT column's values (0 for NULL), worked out once: the table is shared by its probes */
        long[] getLongValues() {
            long[] v = longs
            if (v == null) {
                v = new long[host.size()]
                for (int r = 0; r < v.length; r++) { Object x = host.get(r); v[r] = x == null ? 0L : ((Number) x).longValue() }
                longs = v
            }
            v
        }

        /** a string column's values as UTF-8 (null for NULL), worked out once */
        byte[][] getUtf8Values() {
            byte[][] v = bytes
            if (v == null) {
                v = new byte[host.size()][]
                for (int r = 0; r < v.length; r++) { Object x = host.get(r); v[r] = x == null ? (byte[]) null : x.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8) }
                bytes = v
            }
            v
        }

        /** how far from 0 a whole number in it is at most */
        double getLargest() {
            double most = 0d
            for (long v : longValues) most = Math.max(most, Math.abs((double) v))
            most
        }

        boolean isKernelType() { type in ['int', 'float', 'double', 'timestamp', 'instant', 'bigint'] }
    }

    final String name
    final String key
    /**
     * Keys other than one INT column (BIGINT, strings, several columns): each distinct build key ->
     * a dense id, the key kernels see (probe rows get theirs from {@code JoinKeyOperator}); null
     * when the table is keyed by its INT column directly.
     */
    Map<Object, Integer> ids
    /** the same for one integer key column, with no object per key */
    LongIds longIds
    /** the build key columns, when mapped */
    List<String> keyColumns
    final int rows
    /** 'array' or 'hash' */
    final String mode
    /** array mode: the smallest key, and the number of slots */
    final int minKey, range
    /** hash mode: slots - 1 (slots a power of two), and the longest probe sequence */
    final int mask, maxProbe
    /** array mode: the row of key (minKey + i), or -1; hash mode: (key, row) pairs, row -1 if empty */
    final IntArray table
    /** by name; never changed, only replaced ({@link #tested}), as the probes of several threads read it */
    private volatile Map<String, Column> columns
    /** the distinct keys */
    final int keys
    private final int[] hostTable
    /** a key's first row -> its number of rows; null when every key is unique */
    private final int[] counts

    private JoinTable(String name, String key, int rows, int keys, String mode, int minKey, int range, int mask, int maxProbe,
                      int[] slots, int[] counts, Map<String, Column> columns) {
        this.name = name; this.key = key; this.rows = rows; this.keys = keys; this.mode = mode
        this.minKey = minKey; this.range = range; this.mask = mask; this.maxProbe = maxProbe
        this.hostTable = slots
        this.table = IntArray.fromArray(slots)
        this.counts = counts
        this.columns = columns
    }

    Map<String, Column> getColumns() { columns }

    /** every key once: a probe row matches at most one build row */
    boolean isUnique() { counts == null }

    /** the rows with the key whose first row is {@code row} (from {@link #rowOf}): rows row .. row + count - 1 */
    int count(int row) { counts == null ? 1 : counts[row] }

    /**
     * Runs the build query and lays out its result. {@code wanted}: output name -> build column, the
     * columns the join brings in (the key itself may be one of them).
     */
    static JoinTable build(String name, Query query, String key, Map<String, String> wanted, Backend backend) {
        build(name, query, [key], wanted, backend, true)
    }

    /**
     * {@code direct}: the probe side's key is one INT column too, so an INT build key can be probed
     * as it is; otherwise the keys are mapped to dense ids (see {@link #ids}).
     */
    static JoinTable build(String name, Query query, List<String> keyColumns, Map<String, String> wanted, Backend backend, boolean direct) {
        Columns side = query.byColumn(backend)
        fromColumns(name, side.rows, side.values, side.fields, keyColumns, wanted, direct)
    }

    /** a query's result by column: a number (a date's days, a time's microseconds), a String, or whatever else Arrow has for it, or null */
    @CompileStatic
    static final class Columns {
        final Map<String, Field> fields
        final Map<String, Object[]> values = new LinkedHashMap<>()
        int rows

        Columns(Map<String, Field> fields) {
            this.fields = fields
            for (String c : fields.keySet()) values.put(c, new Object[1024])
        }

        /** the selected rows of a batch */
        void add(DeviceBatch b) {
            int n = b.rowCount, kept = 0
            int[] from = new int[n]
            for (int r = 0; r < n; r++) if (b.isSelected(r)) from[kept++] = r
            for (String c : fields.keySet()) {
                Object[] to = values.get(c)
                if (rows + kept > to.length) {
                    to = Arrays.copyOf(to, Math.max(rows + kept, (int) Math.min((long) Integer.MAX_VALUE - 8L, to.length * 2L)))
                    values.put(c, to)
                }
                read(b.vector(c), from, kept, to, rows)
            }
            rows += kept
        }

        private static void read(FieldVector v, int[] from, int n, Object[] to, int at) {
            if (v instanceof IntVector) {
                IntVector i = v
                for (int k = 0; k < n; k++) if (!i.isNull(from[k])) to[at + k] = Integer.valueOf(i.get(from[k]))
            } else if (v instanceof DateDayVector) {
                DateDayVector d = v
                for (int k = 0; k < n; k++) if (!d.isNull(from[k])) to[at + k] = Integer.valueOf(d.get(from[k]))
            } else if (v instanceof BigIntVector || v instanceof TimeStampMicroVector || v instanceof TimeStampMicroTZVector) {
                def data = v.dataBuffer
                for (int k = 0; k < n; k++) if (!v.isNull(from[k])) to[at + k] = Long.valueOf(data.getLong(from[k] * 8L))
            } else if (v instanceof VarCharVector) {
                VarCharVector s = v
                for (int k = 0; k < n; k++) if (!s.isNull(from[k])) to[at + k] = new String(s.get(from[k]), java.nio.charset.StandardCharsets.UTF_8)
            } else {
                for (int k = 0; k < n; k++) to[at + k] = v.getObject(from[k])
            }
        }
    }

    /**
     * A table from rows another engine produced (Spark's broadcast side, say): {@code rows} by column
     * name, {@code fields} their Arrow types (INT, BIGINT, FLOAT, DOUBLE, strings).
     */
    static JoinTable fromRows(String name, List<Map<String, Object>> rows, Map<String, Field> fields, List<String> keyColumns,
                              Map<String, String> wanted, boolean direct) {
        Map<String, Object[]> columns = new LinkedHashMap<>()
        int n = rows.size()
        for (String c : fields.keySet()) columns.put(c, new Object[n])
        int r = 0
        for (Map<String, Object> row : rows) {
            for (Map.Entry<String, Object[]> c : columns.entrySet()) c.value[r] = row.get(c.key)
            r++
        }
        fromColumns(name, n, columns, fields, keyColumns, wanted, direct)
    }

    /**
     * The same from columns ({@code n} values each, as Java objects): no object per row, and loops
     * that stay typed, since an engine's broadcast side can have a row for every customer.
     */
    static JoinTable fromColumns(String name, int n, Map<String, Object[]> data, Map<String, Field> fields, List<String> keyColumns,
                                 Map<String, String> wanted, boolean direct) {
        for (String k : keyColumns) {
            if (!fields.containsKey(k)) throw new IllegalArgumentException("join: the build side has no column '$k', it has ${fields.keySet()}")
            def t = fields[k].type
            if (!(t instanceof ArrowType.Int || t instanceof ArrowType.Utf8)) {
                throw new UnsupportedOperationException("join: the key '$k' must be an integer or a string, it is $t")
            }
        }
        for (String c : wanted.values()) {
            if (!fields.containsKey(c)) throw new IllegalArgumentException("join: the build side has no column '$c', it has ${fields.keySet()}")
        }
        boolean mapped = !(direct && keyColumns.size() == 1 && DeviceColumn.isInt32(fields[keyColumns[0]].type))
        String key = mapped ? '#id' : keyColumns[0]
        int parts = keyColumns.size()
        Object[][] keyParts = new Object[parts][]
        for (int k = 0; k < parts; k++) keyParts[k] = data.get(keyColumns.get(k))
        // rows with a NULL in the key never match: leave them out. source[i]: the row behind row i of the table
        int[] source = new int[n]
        int kept = 0
        for (int r = 0; r < n; r++) {
            boolean all = true
            for (int k = 0; k < parts; k++) if (keyParts[k][r] == null) all = false
            if (all) source[kept++] = r
        }
        n = kept
        if (n > MAX_ROWS) {
            throw new UnsupportedOperationException("join: the build side has $n rows, more than xolve.join.maxBuildRows (${MAX_ROWS})")
        }
        LongIds longIds = mapped && parts == 1 && fields[keyColumns[0]].type instanceof ArrowType.Int ? new LongIds(n) : null
        Map<Object, Integer> ids = mapped && longIds == null ? new HashMap<Object, Integer>(Math.max(16, n * 2)) : null
        int[] keys = new int[n]
        for (int i = 0; i < n; i++) {
            int r = source[i]
            if (!mapped) { keys[i] = ((Number) keyParts[0][r]).intValue(); continue }
            if (longIds != null) { keys[i] = longIds.add(((Number) keyParts[0][r]).longValue()); continue }
            Object k
            if (parts == 1) k = keyPart(keyParts[0][r])
            else {
                List<Object> several = new ArrayList<>(parts)
                for (int j = 0; j < parts; j++) several.add(keyPart(keyParts[j][r]))
                k = several
            }
            Integer id = ids.get(k)
            if (id == null) { id = ids.size(); ids.put(k, id) }
            keys[i] = id.intValue()
        }
        // by key, then build order: shows whether keys repeat, and puts the rows of one together
        long[] order = new long[n]
        for (int i = 0; i < n; i++) order[i] = (((long) keys[i]) << 32) | (long) i
        Arrays.sort(order)
        int groups = 0
        for (int i = 0; i < n; i++) if (i == 0 || (int) (order[i] >> 32) != (int) (order[i - 1] >> 32)) groups++
        int[] firstRows, distinct, counts = null
        if (groups == n) {
            distinct = keys
            firstRows = new int[n]
            for (int r = 0; r < n; r++) firstRows[r] = r
        } else {
            // one-to-many: the rows of a key together (in build order), each key pointing at its first
            int[] together = new int[n]
            counts = new int[n]
            firstRows = new int[groups]
            distinct = new int[groups]
            int g = -1
            for (int i = 0; i < n; i++) {
                int k = (int) (order[i] >> 32)
                together[i] = source[(int) order[i]]
                if (i == 0 || k != (int) (order[i - 1] >> 32)) { g++; firstRows[g] = i; distinct[g] = k }
                counts[firstRows[g]]++
            }
            source = together
        }
        Map<String, Column> columns = [:]
        for (Map.Entry<String, String> w : wanted.entrySet()) {
            Object[] from = data.get(w.value), values = new Object[n]
            for (int i = 0; i < n; i++) values[i] = from[source[i]]
            columns.put(w.key, column(w.key, fields.get(w.value), values))
        }
        def table = layout(name, key, distinct, firstRows, n, counts, columns)
        table.ids = ids
        table.longIds = longIds
        table.keyColumns = mapped ? keyColumns : null
        table
    }

    /** distinct whole numbers -> dense ids in order of arrival: open addressing over primitive arrays */
    @CompileStatic
    static final class LongIds {
        private static final long MIX = -7046029254386353131L   // 2^64 / the golden ratio
        private final long[] keys
        private final int[] ids
        private final int shift
        private int size

        long bytes() { keys.length * 12L }

        LongIds(int most) {
            int capacity = Integer.highestOneBit(Math.max(8, most) * 2 - 1) * 2
            keys = new long[capacity]
            ids = new int[capacity]
            Arrays.fill(ids, -1)
            shift = Long.numberOfLeadingZeros((long) capacity) + 1
        }

        int add(long key) {
            int mask = ids.length - 1, s = (int) ((key * MIX) >>> shift)
            while (ids[s] >= 0) {
                if (keys[s] == key) return ids[s]
                s = (s + 1) & mask
            }
            keys[s] = key
            ids[s] = size
            size++
        }

        /** the key's id, or -1 */
        int get(long key) {
            long[] keys = this.keys
            int[] ids = this.ids
            int mask = ids.length - 1, s = (int) ((key * MIX) >>> shift)
            while (ids[s] >= 0) {
                if (keys[s] == key) return ids[s]
                s = (s + 1) & mask
            }
            -1
        }
    }

    /**
     * A key as the mapped table holds it: integers of any width as Long (an INT probe matches a
     * BIGINT build key of the same value), strings as String; several columns as a list of those.
     */
    static Object keyOf(List<Object> parts) {
        parts.size() == 1 ? keyPart(parts[0]) : parts.collect { keyPart(it) }
    }

    static Object keyPart(Object v) {
        if (v == null) return null
        if (v instanceof Integer || v instanceof Long || v instanceof Short || v instanceof Byte) return ((Number) v).longValue()
        if (v instanceof CharSequence) return v.toString()
        throw new UnsupportedOperationException("join: a key value of type ${v.getClass().simpleName}; keys are integers or strings")
    }

    boolean isMapped() { ids != null || longIds != null }

    /** a mapped key's id, or -1 (no build row has it) */
    int idOf(Object key) {
        if (longIds != null) return key instanceof Number ? longIds.get(((Number) key).longValue()) : -1
        Integer id = ids.get(key)
        id == null ? -1 : id
    }

    /** keys[i] (distinct) -> row rowOf[i] */
    private static JoinTable layout(String name, String key, int[] keys, int[] rowOf, int rows, int[] counts, Map<String, Column> columns) {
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
                slots[i] = rowOf[r]
            }
            return new JoinTable(name, key, rows, n, 'array', base, range, 0, 0, slots, counts, columns)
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
                s = (s + 1) & mask
                probes++
            }
            slots[s * 2] = keys[r]
            slots[s * 2 + 1] = rowOf[r]
            longest = Math.max(longest, probes)
        }
        new JoinTable(name, key, rows, n, 'hash', 0, 0, mask, longest, slots, counts, columns)
    }

    /** the first slot for a key: the generated kernels compute exactly this */
    static int slot(int key, int mask) {
        int h = key * HASH_MUL
        h = h ^ ((h >> 16) & 0xFFFF)
        h & mask
    }

    private static Column column(String name, Field field, Object[] values) {
        def type = field.type
        int n = values.length
        // rows give dates as dates: here they are what kernels compute with
        for (int r = 0; r < n; r++) {
            def v = values[r]
            if (v instanceof java.time.LocalDate) values[r] = (int) ((java.time.LocalDate) v).toEpochDay()
            else if (v instanceof java.time.LocalDateTime) values[r] = xolve.expr.TimeFn.micros((java.time.LocalDateTime) v)
            else if (v instanceof java.time.Instant) values[r] = xolve.expr.TimeFn.micros((java.time.Instant) v)
        }
        boolean nulls = false
        for (int r = 0; r < n && !nulls; r++) nulls = values[r] == null
        ByteArray valid = null
        if (nulls) {
            valid = new ByteArray(Math.max(1, n))
            for (int r = 0; r < n; r++) valid.set(r, (byte) (values[r] == null ? 0 : 1))
        }
        if (DeviceColumn.supports(type) || DeviceColumn.isInt64(field)) {
            String kt = DeviceColumn.kernelType(type)
            Object array
            switch (kt) {
                case 'long':
                    def a = new uk.ac.manchester.tornado.api.types.arrays.LongArray(Math.max(1, n))
                    for (int r = 0; r < n; r++) a.set(r, values[r] == null ? 0L : ((Number) values[r]).longValue())
                    array = a
                    kt = DeviceColumn.isTimestamp(type) ? 'timestamp' : DeviceColumn.isInstant(type) ? 'instant' : 'bigint'
                    break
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
            return new Column(name, kt, array, valid, Arrays.asList(values))
        }
        String host = type instanceof ArrowType.Utf8 ? 'string' : type instanceof ArrowType.Int ? 'long' : 'other'
        new Column(name, host, null, null, Arrays.asList(values))
    }

    /** the build row of a key, or -1: the host-side probe, for row-at-a-time evaluation */
    int rowOf(Object key) {
        key == null ? -1 : rowOfInt(((Number) key).intValue())
    }

    /** the same for an INT key (or a mapped key's id) */
    int rowOfInt(int k) {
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

    /**
     * The name of an INT column that answers a test of the string column it names: 1, 0 or NULL in each row. It is
     * worked out here, once for each row of the table, the first time it is asked for, and kernels then read it as they
     * do any other column. (For a key with no row it is NULL, as a column is: whoever asks IS NULL sees to that.)
     */
    synchronized String tested(StrPred test) {
        String name = test.toString()
        if (columns.containsKey(name)) return name
        def matcher = new StringMatcher(test)
        byte[][] strings = column(test.column).utf8Values
        Object[] answers = new Object[strings.length]
        for (int r = 0; r < answers.length; r++) {
            Boolean b = matcher.test(strings[r])
            if (b != null) answers[r] = b.booleanValue() ? 1 : 0
        }
        Map<String, Column> more = new LinkedHashMap<>(columns)
        more.put(name, column(name, DeviceColumn.int32(name), answers))
        columns = more
        estimated = -1L
        name
    }

    /**
     * About how much memory the table holds, for the query's memory budget: the slots (on the
     * device side and the host's copy), each kernel column's array and validity, and every value as
     * the host keeps it (a boxed number, or a string's characters).
     */
    long estimatedBytes() {
        if (estimated < 0) estimated = estimate()
        estimated
    }

    private volatile long estimated = -1L

    private long estimate() {
        long bytes = hostTable.length * 8L                        // IntArray and int[]
        if (ids != null) bytes += ids.size() * 64L                // the key map: entries, boxed keys
        if (counts != null) bytes += counts.length * 4L
        if (longIds != null) bytes += longIds.bytes()
        for (Column c : columns.values()) {
            if (c.kernelType) bytes += rows * (c.type in ['double', 'timestamp', 'instant', 'bigint'] ? 8L : 4L)
            if (c.valid != null) bytes += rows
            for (Object v : c.host) bytes += v instanceof CharSequence ? 40L + 2L * ((CharSequence) v).length() : 16L
            bytes += rows * 8L                                    // the list's references
        }
        bytes
    }

    /** what generated code depends on: changes the kernel class when the layout or the types change */
    String getSignature() {
        "$name:$mode:$minKey:$range:$mask:$maxProbe:${unique ? 1 : 'n'}:" + columns.collect { k, c -> "$k=${c.type}${c.valid != null ? '?' : ''}" }.join(',')
    }

    /** it stands for a table that isn't built yet, in a plan being explained */
    boolean planned

    String toString() {
        if (planned) return name
        String size = unique ? "$rows rows" : "$rows rows, $keys keys"
        if (mapped) return "$name[$size, by ${keyColumns.join(', ')}]"
        mode == 'array' ? "$name[$size, array]" : "$name[$size, hash, ≤$maxProbe probes]"
    }
}
