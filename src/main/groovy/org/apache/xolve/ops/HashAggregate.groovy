package org.apache.xolve.ops

import groovy.transform.CompileStatic
import groovy.transform.TupleConstructor
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.xolve.memory.DeviceBatch
import org.apache.xolve.memory.DeviceColumn

/**
 * Grouped aggregation on the CPU, reading Arrow vectors in place and honouring the selection
 * bitmap. Sums accumulate in double, as Spark does for sum(float).
 * <p>
 * A GPU variant for small dense integer keys (atomic adds into per-group slots) is the obvious
 * next step; high-cardinality GPU hash tables are a bigger project.
 */
@CompileStatic
class HashAggregate implements Operator {
    enum Fn { SUM, COUNT, COUNT_STAR, AVG, MIN, MAX }

    @CompileStatic
    @TupleConstructor
    static class Agg {
        Fn fn
        String column   // null for COUNT_STAR
        String alias
    }

    static Agg sum(String c, String as = null) { new Agg(Fn.SUM, c, as ?: "sum_$c".toString()) }
    static Agg avg(String c, String as = null) { new Agg(Fn.AVG, c, as ?: "avg_$c".toString()) }
    static Agg min(String c, String as = null) { new Agg(Fn.MIN, c, as ?: "min_$c".toString()) }
    static Agg max(String c, String as = null) { new Agg(Fn.MAX, c, as ?: "max_$c".toString()) }
    static Agg count(String c = null, String as = null) {
        c == null ? new Agg(Fn.COUNT_STAR, null, as ?: 'count') : new Agg(Fn.COUNT, c, as ?: "count_$c".toString())
    }

    private final Operator child
    private final List<String> keys
    private final List<Agg> aggs
    private final BufferAllocator allocator
    private final Map<String, Field> outFields = [:]
    private final Stats stats
    private boolean done

    HashAggregate(Operator child, List<String> keys, List<Agg> aggs, BufferAllocator allocator) {
        this.child = child
        this.keys = keys
        this.aggs = aggs
        this.allocator = allocator
        keys.each { outFields[it] = child.outputFields[it] }
        aggs.each { Agg a ->
            def type = a.fn in [Fn.COUNT, Fn.COUNT_STAR] ? new ArrowType.Int(64, true) : new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)
            outFields[a.alias] = new Field(a.alias, new FieldType(true, type, null), null)
        }
        stats = new Stats("HashAggregate[by ${keys}: ${aggs*.alias}]")
    }

    Map<String, Field> getOutputFields() { outFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    private DeviceBatch result

    // group state: slot -> key, and per aggregate a value and a count per slot
    private final List<Object> groupKeys = []
    private final IntSlotMap intSlots = new IntSlotMap()
    private final Map<Object, Integer> objSlots = new HashMap<>()
    private double[][] values
    private long[][] counts

    DeviceBatch next() {
        if (done) return null
        done = true
        values = new double[aggs.size()][1024]
        counts = new long[aggs.size()][1024]
        DeviceBatch batch
        int[] slots = new int[0]
        while ((batch = child.next()) != null) {
            long start = System.nanoTime()
            int n = batch.rowCount
            if (slots.length < n) slots = new int[n]
            assignSlots(batch, slots)
            for (int a = 0; a < aggs.size(); a++) accumulate(a, batch, slots, n)
            stats.nanos += System.nanoTime() - start
        }
        // SQL: an aggregate without GROUP BY has exactly one row, even over no input (COUNT 0, SUM NULL)
        if (keys.isEmpty() && groupKeys.isEmpty()) objectSlot([])
        long start = System.nanoTime()
        result = build()
        stats.nanos += System.nanoTime() - start
        stats.batches = 1
        stats.rowsOut = result.rowCount
        result
    }

    /** pass 1: the group slot of every row, -1 for rows the selection excludes */
    private void assignSlots(DeviceBatch batch, int[] slots) {
        int n = batch.rowCount
        def sel = batch.selection
        if (keys.size() == 1 && batch.vector(keys[0]) instanceof IntVector) {
            def kv = (IntVector) batch.vector(keys[0])
            for (int row = 0; row < n; row++) {
                if (sel != null && !sel.get(row)) { slots[row] = -1; continue }
                if (kv.isNull(row)) { slots[row] = objectSlot(null); continue }
                int key = kv.get(row)
                int slot = intSlots.get(key)
                if (slot < 0) { slot = newSlot(key); intSlots.put(key, slot) }
                slots[row] = slot
            }
        } else {
            List<FieldVector> keyVecs = keys.collect { batch.vector(it) }
            for (int row = 0; row < n; row++) {
                if (sel != null && !sel.get(row)) { slots[row] = -1; continue }
                Object key = keyVecs.size() == 1 ? keyOf(keyVecs[0], row) : keyVecs.collect { keyOf(it, row) }
                slots[row] = objectSlot(key)
            }
        }
    }

    private int objectSlot(Object key) {
        Integer slot = objSlots.get(key)
        if (slot == null) { slot = newSlot(key); objSlots.put(key, slot) }
        slot
    }

    private int newSlot(Object key) {
        int slot = groupKeys.size()
        groupKeys << key
        if (aggs && slot >= values[0].length) {      // no aggregates: GROUP BY alone (DISTINCT)
            for (int a = 0; a < aggs.size(); a++) {
                values[a] = Arrays.copyOf(values[a], slot * 2)
                counts[a] = Arrays.copyOf(counts[a], slot * 2)
            }
        }
        for (int a = 0; a < aggs.size(); a++) {
            if (aggs[a].fn == Fn.MIN) values[a][slot] = Double.POSITIVE_INFINITY
            if (aggs[a].fn == Fn.MAX) values[a][slot] = Double.NEGATIVE_INFINITY
        }
        slot
    }

    /** pass 2: one tight loop per aggregate and column type */
    private void accumulate(int a, DeviceBatch batch, int[] slots, int n) {
        def fn = aggs[a].fn
        double[] vals = values[a]
        long[] cnt = counts[a]
        if (fn == Fn.COUNT_STAR) {
            for (int row = 0; row < n; row++) { int s = slots[row]; if (s >= 0) cnt[s]++ }
            return
        }
        def v = batch.vector(aggs[a].column)
        if (v instanceof Float4Vector) {
            def f = (Float4Vector) v
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || f.isNull(row)) continue
                cnt[s]++
                update(fn, vals, s, f.get(row))
            }
        } else {
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || v.isNull(row)) continue
                cnt[s]++
                if (fn != Fn.COUNT) update(fn, vals, s, numberAt(v, row))
            }
        }
    }

    private static void update(Fn fn, double[] vals, int s, double x) {
        switch (fn) {
            case Fn.SUM:
            case Fn.AVG: vals[s] += x; break
            case Fn.MIN: if (x < vals[s]) vals[s] = x; break
            case Fn.MAX: if (x > vals[s]) vals[s] = x; break
            default: break
        }
    }

    /** open-addressing int -> slot map, so integer group keys are never boxed */
    @CompileStatic
    static class IntSlotMap {
        private int[] keys = new int[64]
        private int[] slots = new int[64]
        private boolean[] used = new boolean[64]
        private int size

        int get(int key) {
            int mask = keys.length - 1
            int i = mix(key) & mask
            while (used[i]) {
                if (keys[i] == key) return slots[i]
                i = (i + 1) & mask
            }
            -1
        }

        void put(int key, int slot) {
            if (size * 2 >= keys.length) grow()
            int mask = keys.length - 1
            int i = mix(key) & mask
            while (used[i]) i = (i + 1) & mask
            used[i] = true; keys[i] = key; slots[i] = slot; size++
        }

        private void grow() {
            int[] k = keys, s = slots
            boolean[] u = used
            keys = new int[k.length * 2]; slots = new int[k.length * 2]; used = new boolean[k.length * 2]; size = 0
            for (int i = 0; i < k.length; i++) if (u[i]) put(k[i], s[i])
        }

        private static int mix(int x) { int h = x * -1640531527; h ^ (h >>> 16) }   // Fibonacci hashing
    }

    private static Object keyOf(FieldVector v, int row) {
        if (v.isNull(row)) return null
        if (v instanceof IntVector) return ((IntVector) v).get(row)
        if (v instanceof VarCharVector) return new String(((VarCharVector) v).get(row), 'UTF-8')
        v.getObject(row)
    }

    private static double numberAt(FieldVector v, int row) {
        if (v instanceof Float4Vector) return ((Float4Vector) v).get(row)
        if (v instanceof IntVector) return ((IntVector) v).get(row)
        if (v instanceof Float8Vector) return ((Float8Vector) v).get(row)
        ((Number) v.getObject(row)).doubleValue()
    }

    /**
     * A batch for an aggregate's n result rows: INT and floating point columns as device columns,
     * so kernels can compute over the results (a projection or filter after the aggregate, or a
     * join's build side); BIGINT counts and strings as plain vectors.
     */
    static DeviceBatch resultBatch(Map<String, Field> fields, int n, BufferAllocator allocator) {
        int capacity = Math.max(8, (n + 7) & ~7)
        def out = new DeviceBatch(capacity)
        fields.values().each { Field f ->
            if (DeviceColumn.supports(f.type)) {
                out.addDevice(new DeviceColumn(allocator, f, capacity))
            } else {
                def v = f.createVector(allocator)
                v.setInitialCapacity(capacity)
                v.allocateNew()
                out.addVector(v)
            }
        }
        out
    }

    private DeviceBatch build() {
        int n = groupKeys.size()
        def out = HashAggregate.resultBatch(outFields, n, allocator)
        List<FieldVector> vecs = outFields.keySet().collect { String name -> out.vector(name) }
        for (int row = 0; row < n; row++) {
            List keyList = keys.size() == 1 ? [groupKeys[row]] : (List) groupKeys[row]
            for (int i = 0; i < keys.size(); i++) {
                def v = vecs[i]
                def kv = keyList[i]
                if (kv == null) v.setNull(row)
                else if (v instanceof IntVector) ((IntVector) v).setSafe(row, (int) kv)
                else ((VarCharVector) v).setSafe(row, kv.toString().getBytes('UTF-8'))
            }
            for (int a = 0; a < aggs.size(); a++) {
                def v = vecs[keys.size() + a]
                def fn = aggs[a].fn
                long count = counts[a][row]
                if (fn in [Fn.COUNT, Fn.COUNT_STAR]) ((BigIntVector) v).setSafe(row, count)
                else if (count == 0) v.setNull(row)
                else ((Float8Vector) v).setSafe(row, fn == Fn.AVG ? values[a][row] / count : values[a][row])
            }
        }
        out.rowCount = n
        out
    }

    void close() {
        result?.close()
        child.close()
    }
}
