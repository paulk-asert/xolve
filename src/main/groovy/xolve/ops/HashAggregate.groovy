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
import groovy.transform.TupleConstructor
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarBinaryVector
import org.apache.arrow.vector.TimeStampVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import org.apache.datasketches.cpc.CpcSketch
import org.apache.datasketches.hll.HllSketch
import org.apache.datasketches.hll.TgtHllType
import org.apache.datasketches.kll.KllDoublesSketch
import org.apache.datasketches.quantilescommon.QuantileSearchCriteria

/**
 * Grouped aggregation on the CPU, reading Arrow vectors in place and honouring the selection
 * bitmap. Sums accumulate in double, as Spark does for sum(float).
 * <p>
 * A GPU variant for small dense integer keys (atomic adds into per-group slots) is the obvious
 * next step; high-cardinality GPU hash tables are a bigger project.
 * <p>
 * Approximate aggregates, asked for by name, keep an Apache DataSketches sketch per group:
 * {@link #approxCountDistinct} (HLL), {@link #approxQuantile} (KLL) and {@link #hllSketch} (the HLL
 * sketch itself, serialised as Spark's {@code hll_sketch_agg} does, for Spark, Druid or Pinot to
 * merge), and {@link #cpcSketch} and {@link #kllSketch} (serialised CPC and KLL sketches, which Apache
 * Pinot merges at query time from BYTES columns). Values go in as Spark feeds them: integers as longs, strings as their UTF-8 bytes (empty
 * strings skipped); floats and doubles as doubles, which Spark's sketch functions don't take. They
 * never run in a fused kernel.
 */
@CompileStatic
class HashAggregate implements Operator {
    enum Fn { SUM, COUNT, COUNT_STAR, AVG, MIN, MAX, VAR_SAMP, VAR_POP, STDDEV_SAMP, STDDEV_POP, APPROX_COUNT_DISTINCT, APPROX_QUANTILE, HLL_SKETCH, CPC_SKETCH, KLL_SKETCH }

    /** the aggregates that keep a sketch per group (host only, never fused) */
    static final Set<Fn> SKETCHES = EnumSet.of(Fn.APPROX_COUNT_DISTINCT, Fn.APPROX_QUANTILE, Fn.HLL_SKETCH, Fn.CPC_SKETCH, Fn.KLL_SKETCH)

    /** variances and standard deviations: Welford's running mean and sum of squared differences, per group */
    static final Set<Fn> SPREADS = EnumSet.of(Fn.VAR_SAMP, Fn.VAR_POP, Fn.STDDEV_SAMP, Fn.STDDEV_POP)

    /** whether a total over parts of the rows can be had from the aggregate of each part (an AVG's from a SUM and a COUNT) */
    static boolean mergeable(Fn fn) { !(fn in SPREADS) && !(fn in SKETCHES) }

    @CompileStatic
    @TupleConstructor
    static class Agg {
        Fn fn
        String column   // null for COUNT_STAR
        String alias
        /** HLL: log2 of the number of buckets (Spark's lgConfigK, default 12); quantile: the fraction */
        double param
    }

    static Agg sum(String c, String as = null) { new Agg(Fn.SUM, c, as ?: "sum_$c".toString()) }
    static Agg avg(String c, String as = null) { new Agg(Fn.AVG, c, as ?: "avg_$c".toString()) }
    static Agg min(String c, String as = null) { new Agg(Fn.MIN, c, as ?: "min_$c".toString()) }
    static Agg max(String c, String as = null) { new Agg(Fn.MAX, c, as ?: "max_$c".toString()) }

    /** the sample variance of the non-null values (divided by n - 1; NULL for fewer than two), as DOUBLE */
    static Agg variance(String c, String as = null) { new Agg(Fn.VAR_SAMP, c, as ?: "variance_$c".toString()) }
    /** the variance of a whole population (divided by n) */
    static Agg variancePop(String c, String as = null) { new Agg(Fn.VAR_POP, c, as ?: "variance_pop_$c".toString()) }
    /** the sample standard deviation: the square root of {@link #variance} */
    static Agg stddev(String c, String as = null) { new Agg(Fn.STDDEV_SAMP, c, as ?: "stddev_$c".toString()) }
    /** the standard deviation of a whole population */
    static Agg stddevPop(String c, String as = null) { new Agg(Fn.STDDEV_POP, c, as ?: "stddev_pop_$c".toString()) }

    static Agg count(String c = null, String as = null) {
        c == null ? new Agg(Fn.COUNT_STAR, null, as ?: 'count') : new Agg(Fn.COUNT, c, as ?: "count_$c".toString())
    }

    /** an estimate of the distinct non-null values (HLL; about 1.6% relative error at lgK 12), as BIGINT */
    static Agg approxCountDistinct(String c, String as = null, int lgK = HllSketch.DEFAULT_LG_K) {
        new Agg(Fn.APPROX_COUNT_DISTINCT, c, as ?: "approx_distinct_$c".toString(), lgK)
    }

    /** the value at a fraction of the way through the non-null values (KLL, k = 200: about 1.65% rank error), as DOUBLE */
    static Agg approxQuantile(String c, double fraction, String as = null) {
        if (!(fraction >= 0d && fraction <= 1d)) throw new IllegalArgumentException("approxQuantile: a fraction from 0 to 1, not $fraction")
        new Agg(Fn.APPROX_QUANTILE, c, as ?: "q${Math.round(fraction * 100)}_$c".toString(), fraction)
    }

    /**
     * the CPC sketch of the non-null values (lgK 11, DataSketches' default), serialised: what Apache
     * Pinot's DISTINCTCOUNTCPCSKETCH merges from a BYTES column (Pinot reads no DataSketches HLL)
     */
    static Agg cpcSketch(String c, String as = null, int lgK = 11) {
        new Agg(Fn.CPC_SKETCH, c, as ?: "cpc_$c".toString(), lgK)
    }

    /** the KLL sketch (k = 200) of the non-null values, serialised: what Pinot's PERCENTILEKLL merges */
    static Agg kllSketch(String c, String as = null) {
        new Agg(Fn.KLL_SKETCH, c, as ?: "kll_$c".toString())
    }

    /** the HLL sketch of the non-null values, serialised as Spark's hll_sketch_agg (HLL_8, updatable form) */
    static Agg hllSketch(String c, String as = null, int lgK = HllSketch.DEFAULT_LG_K) {
        new Agg(Fn.HLL_SKETCH, c, as ?: "hll_$c".toString(), lgK)
    }

    /** why it isn't a kernel fused with the filter and projection before it, if the planner knows */
    String notFused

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
            if (a.fn in [Fn.APPROX_QUANTILE, Fn.KLL_SKETCH] && !(child.outputFields[a.column]?.type instanceof ArrowType.FloatingPoint
                    || child.outputFields[a.column]?.type instanceof ArrowType.Int)) {
                throw new IllegalArgumentException("approxQuantile of ${a.column}: a numeric column, not ${child.outputFields[a.column]?.type}")
            }
            boolean time = a.column != null && DeviceColumn.isTime(child.outputFields[a.column]?.type)
            if (a.fn in SPREADS && (time || !(child.outputFields[a.column]?.type instanceof ArrowType.FloatingPoint || child.outputFields[a.column]?.type instanceof ArrowType.Int))) {
                throw new IllegalArgumentException("${a.fn} of ${a.column}: a numeric column, not ${child.outputFields[a.column]?.type}")
            }
            if (time && a.fn in [Fn.SUM, Fn.AVG]) throw new IllegalArgumentException("${a.fn} of ${a.column}: a TIMESTAMP has no sum; MIN, MAX and COUNT take one")
            if (time && a.fn in [Fn.MIN, Fn.MAX]) {
                outFields[a.alias] = DeviceColumn.isInstant(child.outputFields[a.column].type) ? DeviceColumn.instant(a.alias) : DeviceColumn.timestamp(a.alias)
                return
            }
            if (a.fn in [Fn.MIN, Fn.MAX] && child.outputFields[a.column] != null && xolve.expr.WholeNumbers.isBigint(child.outputFields[a.column])) {
                outFields[a.alias] = new Field(a.alias, new FieldType(true, new ArrowType.Int(64, true), null), null)
                return
            }
            def type = a.fn in [Fn.COUNT, Fn.COUNT_STAR, Fn.APPROX_COUNT_DISTINCT] ? new ArrowType.Int(64, true)
                    : a.fn in [Fn.HLL_SKETCH, Fn.CPC_SKETCH, Fn.KLL_SKETCH] ? (ArrowType) ArrowType.Binary.INSTANCE
                    : new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)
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
    private final LongSlotMap longSlots = new LongSlotMap()
    private final Map<Object, Integer> objSlots = new HashMap<>()
    private double[][] values
    /** a variance's sum of squared differences from the mean, which is in values (null for the other aggregates) */
    private double[][] squares
    /** and its group's first value, which the others are measured from */
    private double[][] firsts
    private long[][] counts
    /** a TIMESTAMP's or BIGINT's smallest or largest per slot: 64 bits, which a double can't hold (null for the other aggregates) */
    private long[][] longs
    /** a BIGINT's SUM or AVG per slot, in 128 bits: a double would round it past 2^53 (null for the other aggregates) */
    private long[][] lows, highs
    /**
     * per sketch aggregate, its sketch per group slot (null for the others): typed arrays, since a
     * cast per row would be an invokedynamic (DESIGN.md §4)
     */
    private HllSketch[][] hlls
    private KllDoublesSketch[][] klls
    private CpcSketch[][] cpcs

    DeviceBatch next() {
        if (done) return null
        done = true
        values = new double[aggs.size()][1024]
        counts = new long[aggs.size()][1024]
        longs = new long[aggs.size()][]
        lows = new long[aggs.size()][]
        highs = new long[aggs.size()][]
        squares = new double[aggs.size()][]
        firsts = new double[aggs.size()][]
        hlls = new HllSketch[aggs.size()][]
        klls = new KllDoublesSketch[aggs.size()][]
        cpcs = new CpcSketch[aggs.size()][]
        for (int a = 0; a < aggs.size(); a++) {
            if (aggs[a].fn in [Fn.MIN, Fn.MAX] && !(outFields[aggs[a].alias].type instanceof ArrowType.FloatingPoint)) longs[a] = new long[1024]
            if (aggs[a].fn in [Fn.SUM, Fn.AVG] && xolve.expr.WholeNumbers.isBigint(child.outputFields[aggs[a].column])) { lows[a] = new long[1024]; highs[a] = new long[1024] }
            if (aggs[a].fn in SPREADS) { squares[a] = new double[1024]; firsts[a] = new double[1024] }
            if (aggs[a].fn in [Fn.APPROX_QUANTILE, Fn.KLL_SKETCH]) klls[a] = new KllDoublesSketch[1024]
            else if (aggs[a].fn == Fn.CPC_SKETCH) cpcs[a] = new CpcSketch[1024]
            else if (aggs[a].fn in SKETCHES) hlls[a] = new HllSketch[1024]
        }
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
        if (keys.isEmpty()) {
            int all = objectSlot([])
            for (int row = 0; row < n; row++) slots[row] = sel == null || sel.get(row) ? all : -1
        } else if (keys.size() == 1 && batch.vector(keys[0]) instanceof IntVector) {
            def kv = (IntVector) batch.vector(keys[0])
            for (int row = 0; row < n; row++) {
                if (sel != null && !sel.get(row)) { slots[row] = -1; continue }
                if (kv.isNull(row)) { slots[row] = objectSlot(null); continue }
                int key = kv.get(row)
                int slot = intSlots.get(key)
                if (slot < 0) { slot = newSlot(key); intSlots.put(key, slot) }
                slots[row] = slot
            }
        } else if (keys.size() == 1 && (batch.vector(keys[0]) instanceof BigIntVector || batch.vector(keys[0]) instanceof TimeStampVector)) {
            def kv = batch.vector(keys[0])
            def data = kv.dataBuffer
            for (int row = 0; row < n; row++) {
                if (sel != null && !sel.get(row)) { slots[row] = -1; continue }
                if (kv.isNull(row)) { slots[row] = objectSlot(null); continue }
                long key = data.getLong((long) row * 8)
                int slot = longSlots.get(key)
                if (slot < 0) { slot = newSlot(key); longSlots.put(key, slot) }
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
                if (longs[a] != null) longs[a] = Arrays.copyOf(longs[a], slot * 2)
                if (lows[a] != null) { lows[a] = Arrays.copyOf(lows[a], slot * 2); highs[a] = Arrays.copyOf(highs[a], slot * 2) }
                if (squares[a] != null) { squares[a] = Arrays.copyOf(squares[a], slot * 2); firsts[a] = Arrays.copyOf(firsts[a], slot * 2) }
                if (hlls[a] != null) hlls[a] = Arrays.copyOf(hlls[a], slot * 2)
                if (klls[a] != null) klls[a] = Arrays.copyOf(klls[a], slot * 2)
                if (cpcs[a] != null) cpcs[a] = Arrays.copyOf(cpcs[a], slot * 2)
            }
        }
        for (int a = 0; a < aggs.size(); a++) {
            if (aggs[a].fn == Fn.MIN) values[a][slot] = Double.POSITIVE_INFINITY
            if (aggs[a].fn == Fn.MAX) values[a][slot] = Double.NEGATIVE_INFINITY
            if (klls[a] != null) klls[a][slot] = KllDoublesSketch.newHeapInstance()
            if (hlls[a] != null) hlls[a][slot] = new HllSketch((int) aggs[a].param, TgtHllType.HLL_8)
            if (cpcs[a] != null) cpcs[a][slot] = new CpcSketch((int) aggs[a].param)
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
        if (fn in SKETCHES) { sketch(a, v, slots, n); return }
        if (fn in SPREADS) { spread(a, v, slots, n); return }
        if (longs[a] != null) {
            long[] best = longs[a]
            boolean least = fn == Fn.MIN
            def data = v.dataBuffer
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || v.isNull(row)) continue
                long x = data.getLong((long) row * 8)
                if (cnt[s]++ == 0L || (least ? x < best[s] : x > best[s])) best[s] = x
            }
        } else if (lows[a] != null) {
            long[] low = lows[a], high = highs[a]
            def data = v.dataBuffer
            boolean nulls = v.nullCount > 0
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || (nulls && v.isNull(row))) continue
                cnt[s]++
                long x = data.getLong((long) row * 8), was = low[s], now = was + x
                low[s] = now
                // past one end of 64 bits: two of the same sign whose sum has the other
                if (((was ^ now) & (x ^ now)) < 0L) high[s] += x < 0L ? -1L : 1L
            }
        } else if (v instanceof Float4Vector) {
            def f = (Float4Vector) v
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || f.isNull(row)) continue
                cnt[s]++
                update(fn, vals, s, f.get(row))
            }
        } else if (v instanceof Float8Vector) {
            def f = (Float8Vector) v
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

    /**
     * Welford's method: the mean so far, and the sum of squared differences from it. The sum of squares less
     * the square of the sum would be quicker, and all rounding error for values far from 0 and close together.
     * Values are taken from the group's first, which keeps the mean small too.
     */
    private void spread(int a, FieldVector v, int[] slots, int n) {
        double[] mean = values[a], sq = squares[a], first = firsts[a]
        long[] cnt = counts[a]
        if (v instanceof Float4Vector) {
            Float4Vector f = v
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || f.isNull(row)) continue
                long c = ++cnt[s]
                double x = f.get(row)
                if (c == 1L) { first[s] = x; x = x - x } else x -= first[s]      // x - x: 0, or NaN for an infinity
                double d = x - mean[s]
                mean[s] += d / c
                sq[s] += d * (x - mean[s])
            }
        } else {
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || v.isNull(row)) continue
                long c = ++cnt[s]
                double x = numberAt(v, row)
                if (c == 1L) { first[s] = x; x = x - x } else x -= first[s]
                double d = x - mean[s]
                mean[s] += d / c
                sq[s] += d * (x - mean[s])
            }
        }
    }

    /** each selected, non-null value into its group's sketch; one loop per column type */
    private void sketch(int a, FieldVector v, int[] slots, int n) {
        long[] cnt = counts[a]
        if (aggs[a].fn == Fn.CPC_SKETCH) { cpc(a, v, slots, n); return }
        if (aggs[a].fn in [Fn.APPROX_QUANTILE, Fn.KLL_SKETCH]) {
            KllDoublesSketch[] kl = klls[a]
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || v.isNull(row)) continue
                cnt[s]++
                kl[s].update(numberAt(v, row))
            }
            return
        }
        HllSketch[] sk = hlls[a]
        if (v instanceof IntVector) {
            IntVector iv = v
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || iv.isNull(row)) continue
                cnt[s]++
                sk[s].update((long) iv.get(row))
            }
        } else if (v instanceof BigIntVector || v instanceof TimeStampVector) {
            def data = v.dataBuffer
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || v.isNull(row)) continue
                cnt[s]++
                sk[s].update(data.getLong((long) row * 8))
            }
        } else if (v instanceof VarCharVector) {
            VarCharVector sv = v
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || sv.isNull(row)) continue
                byte[] b = sv.get(row)
                if (b.length == 0) continue                    // as Spark: an empty string isn't counted
                cnt[s]++
                sk[s].update(b)
            }
        } else {
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || v.isNull(row)) continue
                cnt[s]++
                sk[s].update(numberAt(v, row))
            }
        }
    }

    /** as the HLL loops: integers as longs, strings as UTF-8 bytes (empty ones skipped), others as doubles */
    private void cpc(int a, FieldVector v, int[] slots, int n) {
        long[] cnt = counts[a]
        CpcSketch[] sk = cpcs[a]
        if (v instanceof IntVector) {
            IntVector iv = v
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || iv.isNull(row)) continue
                cnt[s]++
                sk[s].update((long) iv.get(row))
            }
        } else if (v instanceof BigIntVector || v instanceof TimeStampVector) {
            def data = v.dataBuffer
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || v.isNull(row)) continue
                cnt[s]++
                sk[s].update(data.getLong((long) row * 8))
            }
        } else if (v instanceof VarCharVector) {
            VarCharVector sv = v
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || sv.isNull(row)) continue
                byte[] b = sv.get(row)
                if (b.length == 0) continue
                cnt[s]++
                sk[s].update(b)
            }
        } else {
            for (int row = 0; row < n; row++) {
                int s = slots[row]
                if (s < 0 || v.isNull(row)) continue
                cnt[s]++
                sk[s].update(numberAt(v, row))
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

    /** the same for 64-bit keys: BIGINTs and TIMESTAMPs */
    @CompileStatic
    static class LongSlotMap {
        private long[] keys = new long[64]
        private int[] slots = new int[64]
        private boolean[] used = new boolean[64]
        private int size

        int get(long key) {
            int mask = keys.length - 1
            int i = mix(key) & mask
            while (used[i]) {
                if (keys[i] == key) return slots[i]
                i = (i + 1) & mask
            }
            -1
        }

        void put(long key, int slot) {
            if (size * 2 >= keys.length) grow()
            int mask = keys.length - 1
            int i = mix(key) & mask
            while (used[i]) i = (i + 1) & mask
            used[i] = true; keys[i] = key; slots[i] = slot; size++
        }

        private void grow() {
            long[] k = keys
            int[] s = slots
            boolean[] u = used
            keys = new long[k.length * 2]; slots = new int[k.length * 2]; used = new boolean[k.length * 2]; size = 0
            for (int i = 0; i < k.length; i++) if (u[i]) put(k[i], s[i])
        }

        private static int mix(long x) { long h = x * -7046029254386353131L; (int) (h ^ (h >>> 32)) }   // Fibonacci hashing
    }

    private static Object keyOf(FieldVector v, int row) {
        if (v.isNull(row)) return null
        if (v instanceof IntVector) return ((IntVector) v).get(row)
        if (v instanceof VarCharVector) return new String(((VarCharVector) v).get(row), 'UTF-8')
        if (v instanceof TimeStampVector) return ((TimeStampVector) v).get(row)
        v.getObject(row)
    }

    private static double numberAt(FieldVector v, int row) {
        if (v instanceof Float4Vector) return ((Float4Vector) v).get(row)
        if (v instanceof IntVector) return ((IntVector) v).get(row)
        if (v instanceof Float8Vector) return ((Float8Vector) v).get(row)
        if (v instanceof TimeStampVector) return ((TimeStampVector) v).get(row)
        if (v instanceof BigIntVector) return ((BigIntVector) v).get(row)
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
            if (DeviceColumn.supports(f.type) || DeviceColumn.isInt64(f)) {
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
                else if (v instanceof org.apache.arrow.vector.DateDayVector) ((org.apache.arrow.vector.DateDayVector) v).setSafe(row, ((Number) kv).intValue())
                // a key computed by a projection comes as FLOAT (kernels widen computed INTs), or BIGINT or DOUBLE
                else if (v instanceof Float4Vector) ((Float4Vector) v).setSafe(row, ((Number) kv).floatValue())
                else if (v instanceof Float8Vector) ((Float8Vector) v).setSafe(row, ((Number) kv).doubleValue())
                else if (v instanceof BigIntVector) ((BigIntVector) v).setSafe(row, ((Number) kv).longValue())
                else if (v instanceof TimeStampVector) ((TimeStampVector) v).setSafe(row, ((Number) kv).longValue())
                else ((VarCharVector) v).setSafe(row, kv.toString().getBytes('UTF-8'))
            }
            for (int a = 0; a < aggs.size(); a++) {
                def v = vecs[keys.size() + a]
                def fn = aggs[a].fn
                long count = counts[a][row]
                if (fn == Fn.APPROX_COUNT_DISTINCT) ((BigIntVector) v).setSafe(row, Math.round(hlls[a][row].estimate))
                else if (fn == Fn.HLL_SKETCH) ((VarBinaryVector) v).setSafe(row, hlls[a][row].toUpdatableByteArray())
                else if (fn == Fn.CPC_SKETCH) ((VarBinaryVector) v).setSafe(row, cpcs[a][row].toByteArray())
                else if (fn == Fn.KLL_SKETCH) ((VarBinaryVector) v).setSafe(row, klls[a][row].toByteArray())
                else if (fn == Fn.APPROX_QUANTILE) {
                    if (count == 0) v.setNull(row)
                    else ((Float8Vector) v).setSafe(row, klls[a][row].getQuantile(aggs[a].param, QuantileSearchCriteria.INCLUSIVE))
                }
                else if (fn in [Fn.COUNT, Fn.COUNT_STAR]) ((BigIntVector) v).setSafe(row, count)
                else if (count == 0) v.setNull(row)
                else if (squares[a] != null) {
                    boolean sample = fn in [Fn.VAR_SAMP, Fn.STDDEV_SAMP]
                    double variance = squares[a][row] / (sample ? count - 1 : count)
                    if (sample && count == 1) v.setNull(row)          // one value says nothing about the spread of the rest
                    else ((Float8Vector) v).setSafe(row, fn in [Fn.STDDEV_SAMP, Fn.STDDEV_POP] ? Math.sqrt(variance) : variance)
                }
                else if (longs[a] != null) { if (v instanceof BigIntVector) v.setSafe(row, longs[a][row]) else ((TimeStampVector) v).setSafe(row, longs[a][row]) }
                else {
                    double total = lows[a] == null ? values[a][row] : total(highs[a][row], lows[a][row])
                    ((Float8Vector) v).setSafe(row, fn == Fn.AVG ? total / count : total)
                }
            }
        }
        out.rowCount = n
        out
    }

    /** a 128-bit sum, as the nearest DOUBLE */
    private static double total(long high, long low) {
        high == 0L ? (double) low : BigInteger.valueOf(high).shiftLeft(64).add(BigInteger.valueOf(low)).doubleValue()
    }

    void close() {
        result?.close()
        child.close()
    }
}
