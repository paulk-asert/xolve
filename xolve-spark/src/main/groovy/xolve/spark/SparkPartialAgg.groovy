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
package xolve.spark

import groovy.transform.CompileStatic
import groovy.transform.EqualsAndHashCode
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Alias
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateFunction
import org.apache.spark.sql.catalyst.expressions.aggregate.Average
import org.apache.spark.sql.catalyst.expressions.aggregate.Count
import org.apache.spark.sql.catalyst.expressions.aggregate.Max
import org.apache.spark.sql.catalyst.expressions.aggregate.Min
import org.apache.spark.sql.catalyst.expressions.aggregate.Partial$
import org.apache.spark.sql.catalyst.expressions.aggregate.Sum
import org.apache.spark.sql.types.BooleanType$
import org.apache.spark.sql.types.DataType
import org.apache.spark.sql.types.DateType
import org.apache.spark.sql.types.Decimal
import org.apache.spark.sql.types.DecimalType
import org.apache.spark.sql.types.DoubleType
import org.apache.spark.sql.types.DoubleType$
import org.apache.spark.sql.types.FloatType
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.types.LongType$
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.types.TimestampNTZType
import org.apache.spark.sql.types.TimestampType
import org.apache.spark.sql.vectorized.ColumnVector
import org.apache.spark.unsafe.types.UTF8String
import xolve.io.StringCodes
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout
import scala.jdk.javaapi.CollectionConverters

/**
 * Spark's partial aggregate (the HashAggregateExec below the shuffle), done inside Xolve's node: the
 * kernel's results are read in place, nothing is compacted or turned into rows, and only one row per
 * group leaves the task. The results are Spark's to the bit: each buffer is what Spark's own update
 * expressions compute, with the values added in the same (row) order, in double for floating point.
 * <ul>
 *   <li>keys: INT, DATE, BIGINT and STRING columns (floating-point keys need Spark's NaN and -0.0
 *   normalization, so they are refused)</li>
 *   <li>SUM of FLOAT/DOUBLE (a DOUBLE buffer, NULL until a value arrives) and of INT/BIGINT (a BIGINT
 *   buffer; overflow fails in ANSI mode and wraps outside it, as Spark's does)</li>
 *   <li>COUNT(*) and COUNT(columns); AVG of FLOAT/DOUBLE/INT/BIGINT (a DOUBLE sum and a BIGINT count);
 *   MIN and MAX of FLOAT/DOUBLE/INT/BIGINT (NaN greatest, the first of equal values kept)</li>
 * </ul>
 * DECIMAL keys of up to 18 digits, and SUM, AVG, MIN and MAX of any DECIMAL: kept in 128 bits, as
 * unscaled values. Spark's running sum turns NULL, for good, when it passes its type's digits; so does this.
 * <p>
 * Anything else, or a buffer laid out differently from what this expects, keeps Spark's operator.
 */
@CompileStatic
@EqualsAndHashCode
class SparkPartialAgg implements Serializable {
    enum Kind { SUM_DOUBLE, SUM_LONG, COUNT, AVG, MIN, MAX, SUM_DECIMAL, AVG_DECIMAL, MIN_DECIMAL, MAX_DECIMAL }

    @CompileStatic
    @EqualsAndHashCode
    static class Agg implements Serializable {
        Kind kind
        /** the value column (child output position), or for COUNT the columns that must be non-null */
        int[] cols
        DataType input

        boolean isDecimal() { input instanceof DecimalType && kind != Kind.COUNT }

        /** the type of a DECIMAL SUM or AVG's running sum */
        DecimalType sumType() { new DecimalType(Math.min(38, ((DecimalType) input).precision() + 10), ((DecimalType) input).scale()) }

        String toString() { "$kind(${cols.join(',')})" }
    }

    final int[] keys
    final DataType[] keyTypes
    final List<Agg> aggs
    final boolean ansi
    final StructType outputSchema

    SparkPartialAgg(int[] keys, DataType[] keyTypes, List<Agg> aggs, boolean ansi, StructType outputSchema) {
        this.keys = keys; this.keyTypes = keyTypes; this.aggs = aggs; this.ansi = ansi; this.outputSchema = outputSchema
    }

    String toString() { "keys ${keys.toList()} ${aggs}" }

    static class Refused extends RuntimeException {
        Refused(String m) { super(m) }
    }

    /**
     * The spec for one partial HashAggregateExec, or null (logged) to keep Spark's. {@code inputs} are
     * what the Xolve node under it computes, by position: the keys and the aggregates' inputs.
     */
    static SparkPartialAgg decide(List<Expression> grouping, List<AggregateExpression> aggregates,
                                  List<Attribute> output, List<Expression> inputs, boolean ansi) {
        try {
            build(grouping, aggregates, output, inputs, ansi)
        } catch (Refused r) {
            XolvePlanning.record("keep Spark's partial aggregate: ${r.message}")
            null
        }
    }

    private static SparkPartialAgg build(List<Expression> grouping, List<AggregateExpression> aggregates,
                                         List<Attribute> output, List<Expression> childOutput, boolean ansi) {
        if (aggregates.empty) throw new Refused('no aggregate functions')
        int[] keys = new int[grouping.size()]
        DataType[] keyTypes = new DataType[grouping.size()]
        List<DataType> expected = []
        grouping.eachWithIndex { Expression g, int i ->
            keys[i] = column(g, childOutput)
            keyTypes[i] = g.dataType()
            if (!isKeyType(keyTypes[i])) throw new Refused("group key ${g.sql()} is ${keyTypes[i].simpleString()}")
            expected << keyTypes[i]
        }
        List<Agg> aggs = []
        for (AggregateExpression ae : aggregates) {
            if (ae.mode() != Partial$.MODULE$) throw new Refused("${ae.sql()} is not a partial aggregate")
            if (ae.isDistinct()) throw new Refused("${ae.sql()} is DISTINCT")
            if (ae.filter().isDefined()) throw new Refused("${ae.sql()} has a FILTER")
            AggregateFunction f = ae.aggregateFunction()
            Agg a = agg(f, childOutput, ansi)
            List<DataType> buffers = buffers(a)
            List<DataType> actual = CollectionConverters.asJava(f.aggBufferAttributes()).collect { Attribute at -> at.dataType() }
            if (actual != buffers) throw new Refused("${f.sql()} keeps ${actual*.simpleString()}, not ${buffers*.simpleString()}")
            aggs << a
            expected.addAll(buffers)
        }
        def outTypes = output.collect { it.dataType() }
        if (outTypes != expected) throw new Refused("output ${outTypes*.simpleString()} is not keys then buffers ${expected*.simpleString()}")
        def schema = new StructType()
        output.eachWithIndex { Attribute at, int i -> schema = schema.add("c$i".toString(), at.dataType(), true) }
        new SparkPartialAgg(keys, keyTypes, aggs, ansi, schema)
    }

    private static boolean isKeyType(DataType t) {
        t instanceof IntegerType || t instanceof DateType || isLong(t) || t instanceof StringType ||
                t instanceof DecimalType && ((DecimalType) t).precision() <= Decimal.MAX_LONG_DIGITS()
    }

    private static boolean isNumber(DataType t) {
        t instanceof FloatType || t instanceof DoubleType || t instanceof IntegerType || t instanceof LongType
    }

    /** a whole number in 64 bits: a timestamp is one */
    private static boolean isLong(DataType t) { t instanceof LongType || t instanceof TimestampType || t instanceof TimestampNTZType }

    private static boolean isFloating(DataType t) { t instanceof FloatType || t instanceof DoubleType }

    private static Agg agg(AggregateFunction f, List<Expression> childOutput, boolean ansi) {
        if (f instanceof Count) {
            List<Integer> cols = []
            for (Expression e : CollectionConverters.asJava(((Count) f).children())) {
                if (e instanceof Literal && ((Literal) e).value() != null) continue   // COUNT(*) is COUNT(1)
                cols << column(e, childOutput)
            }
            return new Agg(kind: Kind.COUNT, cols: cols as int[], input: LongType$.MODULE$)
        }
        Expression child = f.children().head()
        int c = column(child, childOutput)
        DataType t = child.dataType()
        if (t instanceof DecimalType) {
            Kind decimal = f instanceof Sum ? Kind.SUM_DECIMAL : f instanceof Average ? Kind.AVG_DECIMAL : f instanceof Min ? Kind.MIN_DECIMAL : f instanceof Max ? Kind.MAX_DECIMAL : null
            if (decimal == null) throw new Refused("${f.prettyName()} is not one Xolve aggregates")
            return new Agg(kind: decimal, cols: [c] as int[], input: t)
        }
        boolean time = t instanceof DateType || isLong(t) && !(t instanceof LongType)
        if (!isNumber(t) && !(time && (f instanceof Min || f instanceof Max))) throw new Refused("${f.sql()} over ${t.simpleString()}")
        Kind kind
        if (f instanceof Sum) kind = isFloating(t) ? Kind.SUM_DOUBLE : Kind.SUM_LONG
        else if (f instanceof Average) kind = Kind.AVG
        else if (f instanceof Min) kind = Kind.MIN
        else if (f instanceof Max) kind = Kind.MAX
        else throw new Refused("${f.prettyName()} is not one Xolve aggregates")
        new Agg(kind: kind, cols: [c] as int[], input: t)
    }

    private static List<DataType> buffers(Agg a) {
        switch (a.kind) {
            case Kind.SUM_DOUBLE: return [(DataType) DoubleType$.MODULE$]
            case Kind.SUM_LONG: return [(DataType) LongType$.MODULE$]
            case Kind.COUNT: return [(DataType) LongType$.MODULE$]
            case Kind.AVG: return [(DataType) DoubleType$.MODULE$, (DataType) LongType$.MODULE$]
            case Kind.SUM_DECIMAL: return [(DataType) a.sumType(), (DataType) BooleanType$.MODULE$]
            case Kind.AVG_DECIMAL: return [(DataType) a.sumType(), (DataType) LongType$.MODULE$]
            default: return [a.input]
        }
    }

    private static int column(Expression e, List<Expression> inputs) {
        Expression x = e instanceof Alias ? ((Alias) e).child() : e
        int i = inputs.findIndexOf { Expression in -> in.semanticEquals(x) }
        if (i < 0) throw new Refused("${e.sql()} is not among the aggregate's inputs")
        i
    }

    State newState() { new State(this) }

    /**
     * Whether Spark's own partial aggregate is slow here: a SUM or AVG it keeps as a DECIMAL object of more
     * than 18 digits. (It sums shorter ones as BIGINT, which is fast.) Then it is worth taking even where
     * the arithmetic is too cheap for the GPU: {@code sparkDecimalBench} has the measurements.
     */
    boolean isSlowInSpark() {
        aggs.any { it.kind in [Kind.SUM_DECIMAL, Kind.AVG_DECIMAL] && it.sumType().precision() > Decimal.MAX_LONG_DIGITS() }
    }

    /**
     * One task's groups and buffers. Rows arrive a batch at a time; each batch's group ids are found
     * first, then each aggregate runs over the batch in one typed loop, so every group still sees its
     * values in row order.
     */
    @CompileStatic
    static class State {
        final SparkPartialAgg spec
        final Map<Object, Integer> groups = new HashMap<>()
        final List<Object> keyOf = []
        int size, capacity = 64
        long rowsIn
        private long keyBytes, counted

        /** what the groups took at the last count */
        long getBytes() { counted }

        /** about how many bytes the groups have come to take since the last call */
        long grown() {
            long b = keyBytes
            for (int a = 0; a < d.length; a++) b += capacity * (lo[a] == null ? 17L : 34L)
            b += slots.length * 20L   // the table: ids, whole keys and references to the others
            long more = b - counted
            counted = b
            more
        }
        double[][] d
        long[][] l
        boolean[][] has
        /** DECIMAL aggregates' 128-bit values: the low 64 bits, and the high; and a sum that has passed its type */
        long[][] lo, hi
        boolean[][] over
        int[] gid = new int[0]

        State(SparkPartialAgg spec) {
            this.spec = spec
            int m = spec.aggs.size()
            d = new double[m][capacity]; l = new long[m][capacity]; has = new boolean[m][capacity]
            lo = new long[m][]; hi = new long[m][]; over = new boolean[m][]
            for (int a = 0; a < m; a++) if (spec.aggs[a].decimal) { lo[a] = new long[capacity]; hi[a] = new long[capacity]; over[a] = new boolean[capacity] }
            if (spec.keys.length == 0) group(null)   // a global aggregate has its one row even with no input
        }

        private int group(Object key) {
            Integer g = groups.get(key)
            if (g != null) return g
            if (size == capacity) {
                capacity *= 2
                for (int a = 0; a < d.length; a++) {
                    d[a] = Arrays.copyOf(d[a], capacity); l[a] = Arrays.copyOf(l[a], capacity); has[a] = Arrays.copyOf(has[a], capacity)
                    if (lo[a] != null) { lo[a] = Arrays.copyOf(lo[a], capacity); hi[a] = Arrays.copyOf(hi[a], capacity); over[a] = Arrays.copyOf(over[a], capacity) }
                }
            }
            groups.put(key, size)
            keyOf << key
            keyBytes += bytes(key)
            size++
        }

        /** a key in the map and the list: the object, its entry and references, and a string's two copies */
        private static long bytes(Object key) {
            if (key instanceof UTF8String) return 160L + 2L * ((UTF8String) key).numBytes()
            if (!(key instanceof List)) return 96L
            long b = 120L
            for (Object k : (List<Object>) key) b += bytes(k)
            b
        }

        private static Object key(ColumnVector cv, DataType t, int r) {
            if (cv.isNullAt(r)) return null
            if (t instanceof StringType) return cv.getUTF8String(r)
            if (isLong(t)) return cv.getLong(r)
            if (t instanceof DecimalType) return Decimal.createUnsafe(XolveBatchIterator.unscaled(cv, r, (DecimalType) t), ((DecimalType) t).precision(), ((DecimalType) t).scale())
            cv.getInt(r)
        }

        /**
         * The batch's selected rows ({@code sel}, or the first n when null). Columns are by child output
         * position; {@code arrow} has the Arrow vector behind each where there is one (read on raw memory),
         * null where only Spark's vector is (read through it).
         */
        void add(ColumnVector[] cols, FieldVector[] arrow, StringCodes codes, int[] sel, int n) {
            rowsIn += n
            if (gid.length < n) { gid = new int[n]; dv = new double[n]; lv = new long[n]; nv = new boolean[n] }
            if (codes != null) codedGroupIds(codes, sel, n)
            else {
                if (byCode) throw new IllegalStateException('a batch without codes after batches with them')
                groupIds(cols, arrow, sel, n)
            }
            int staged = -1
            for (int a = 0; a < spec.aggs.size(); a++) {
                Agg agg = spec.aggs[a]
                if (agg.kind == Kind.COUNT) { count(a, agg, cols, sel, n); continue }
                int c = agg.cols[0]
                if (c != staged) { stage(cols[c], arrow == null ? null : arrow[c], agg.input, sel, n); staged = c }
                update(a, agg, n)
            }
        }

        /** a column's selected values, once per batch: as double (FLOAT, DOUBLE) or long (INT, BIGINT), and its nulls */
        private double[] dv
        private long[] lv
        /** a DECIMAL's high 64 bits ({@code lv} the low), when some value in the batch needs them; else null */
        private long[] hv
        private boolean[] nv
        private boolean anyNull

        private void stage(ColumnVector cv, FieldVector v, DataType t, int[] sel, int n) {
            boolean[] nv = this.nv
            if (v != null && v.nullCount == 0 || v == null && !cv.hasNull()) { anyNull = false }
            else {
                anyNull = true
                if (v != null) {
                    def vb = seg(v.validityBuffer.memoryAddress(), (v.valueCount + 7) >> 3)
                    for (int i = 0; i < n; i++) { int r = sel == null ? i : sel[i]; nv[i] = ((vb.get(ValueLayout.JAVA_BYTE, r >> 3) >> (r & 7)) & 1) == 0 }
                } else {
                    for (int i = 0; i < n; i++) nv[i] = cv.isNullAt(sel == null ? i : sel[i])
                }
            }
            double[] dv = this.dv
            long[] lv = this.lv
            if (t instanceof DecimalType) { stageDecimal(cv, v, (DecimalType) t, sel, n); return }
            if (v instanceof Float4Vector) {
                def s = seg(v.dataBuffer.memoryAddress(), v.valueCount * 4L)
                for (int i = 0; i < n; i++) dv[i] = (double) s.getAtIndex(ValueLayout.JAVA_FLOAT, sel == null ? i : sel[i])
            } else if (v instanceof Float8Vector) {
                def s = seg(v.dataBuffer.memoryAddress(), v.valueCount * 8L)
                for (int i = 0; i < n; i++) dv[i] = s.getAtIndex(ValueLayout.JAVA_DOUBLE, sel == null ? i : sel[i])
            } else if (v instanceof IntVector) {
                def s = seg(v.dataBuffer.memoryAddress(), v.valueCount * 4L)
                for (int i = 0; i < n; i++) lv[i] = (long) s.getAtIndex(ValueLayout.JAVA_INT, sel == null ? i : sel[i])
            } else if (v instanceof BigIntVector) {
                def s = seg(v.dataBuffer.memoryAddress(), v.valueCount * 8L)
                for (int i = 0; i < n; i++) lv[i] = s.getAtIndex(ValueLayout.JAVA_LONG, sel == null ? i : sel[i])
            } else if (t instanceof FloatType) {
                for (int i = 0; i < n; i++) { int r = sel == null ? i : sel[i]; dv[i] = anyNull && nv[i] ? 0d : (double) cv.getFloat(r) }
            } else if (t instanceof DoubleType) {
                for (int i = 0; i < n; i++) { int r = sel == null ? i : sel[i]; dv[i] = anyNull && nv[i] ? 0d : cv.getDouble(r) }
            } else if (isLong(t)) {
                for (int i = 0; i < n; i++) { int r = sel == null ? i : sel[i]; lv[i] = anyNull && nv[i] ? 0L : cv.getLong(r) }
            } else {
                for (int i = 0; i < n; i++) { int r = sel == null ? i : sel[i]; lv[i] = anyNull && nv[i] ? 0L : (long) cv.getInt(r) }
            }
            // a staged integer column feeds AVG, MIN and MAX of doubles as well
            if (!(t instanceof FloatType || t instanceof DoubleType)) for (int i = 0; i < n; i++) dv[i] = (double) lv[i]
        }

        private void stageDecimal(ColumnVector cv, FieldVector v, DecimalType t, int[] sel, int n) {
            long[] lv = this.lv
            boolean nulls = anyNull
            hv = null
            if (v instanceof BigIntVector) {
                def s = seg(v.dataBuffer.memoryAddress(), v.valueCount * 8L)
                for (int i = 0; i < n; i++) lv[i] = s.getAtIndex(ValueLayout.JAVA_LONG, sel == null ? i : sel[i])
            } else if (t.precision() <= Decimal.MAX_LONG_DIGITS()) {
                for (int i = 0; i < n; i++) if (!(nulls && nv[i])) lv[i] = XolveBatchIterator.unscaled(cv, sel == null ? i : sel[i], t)
            } else {
                long[] high = new long[n]
                for (int i = 0; i < n; i++) {
                    if (nulls && nv[i]) continue
                    BigInteger b = cv.getDecimal(sel == null ? i : sel[i], t.precision(), t.scale()).toJavaBigDecimal().unscaledValue()
                    lv[i] = b.longValue()
                    high[i] = b.shiftRight(64).longValue()
                }
                hv = high
            }
        }

        private static MemorySegment seg(long address, long bytes) {
            MemorySegment.ofAddress(address).reinterpret(Math.max(1L, bytes))
        }

        private void count(int a, Agg agg, ColumnVector[] cols, int[] sel, int n) {
            long[] l = this.l[a]
            int[] gid = this.gid
            int[] cs = agg.cols
            if (cs.length == 0) { for (int i = 0; i < n; i++) l[gid[i]]++; return }
            for (int i = 0; i < n; i++) {
                int r = sel == null ? i : sel[i]
                boolean all = true
                for (int c : cs) if (cols[c].isNullAt(r)) { all = false; break }
                if (all) l[gid[i]]++
            }
        }

        /** by digits: the first 128-bit magnitude past a DECIMAL of so many, as (high, low) */
        private static final long[][] TOO_MANY = (0..38).collect { int p -> def b = BigInteger.TEN.pow(p); [b.shiftRight(64).longValue(), b.longValue()] as long[] } as long[][]

        private void updateDecimal(int a, Agg agg, int n) {
            long[] lo = this.lo[a], hi = this.hi[a], lv = this.lv, hv = this.hv
            boolean[] has = this.has[a], nv = this.nv, over = this.over[a]
            boolean nulls = anyNull
            int[] gid = this.gid
            if (agg.kind == Kind.MIN_DECIMAL || agg.kind == Kind.MAX_DECIMAL) {
                boolean max = agg.kind == Kind.MAX_DECIMAL
                for (int i = 0; i < n; i++) {
                    if (nulls && nv[i]) continue
                    int g = gid[i]
                    long l = lv[i], h = hv == null ? l >> 63 : hv[i]
                    int c = !has[g] ? 0 : h != hi[g] ? Long.compare(h, hi[g]) : Long.compareUnsigned(l, lo[g])
                    if (!has[g] || (max ? c > 0 : c < 0)) { lo[g] = l; hi[g] = h; has[g] = true }
                }
                return
            }
            long[] counts = this.l[a]
            if (hv == null && !wide) {
                // 64-bit values alone: it would take billions of them to pass any type's digits
                for (int i = 0; i < n; i++) {
                    if (nulls && nv[i]) continue
                    int g = gid[i]
                    long l = lv[i], sum = lo[g] + l
                    hi[g] = hi[g] + (l >> 63) + (Long.compareUnsigned(sum, l) < 0 ? 1L : 0L)
                    lo[g] = sum
                    has[g] = true
                    counts[g]++
                }
                return
            }
            wide = true
            int digits = agg.sumType().precision()
            for (int i = 0; i < n; i++) {
                if (nulls && nv[i]) continue
                int g = gid[i]
                counts[g]++
                has[g] = true
                if (over[g]) continue
                long l = lv[i], x = hv == null ? l >> 63 : hv[i], sum = lo[g] + l, h = hi[g] + x + (Long.compareUnsigned(sum, l) < 0 ? 1L : 0L)
                // two values of the same sign and a result of the other: past 127 bits, so past 38 digits too
                over[g] = ((hi[g] ^ h) & (x ^ h)) < 0 || passed(h, sum, digits)
                hi[g] = h
                lo[g] = sum
            }
        }

        /** some batch had values of more than 64 bits */
        private boolean wide

        private static boolean passed(long high, long low, int digits) {
            if (high < 0) {   // the magnitude
                low = -low
                high = low == 0L ? -high : ~high
            }
            long[] most = TOO_MANY[digits]
            high != most[0] ? Long.compareUnsigned(high, most[0]) > 0 : Long.compareUnsigned(low, most[1]) >= 0
        }

        private static Decimal decimal(long high, long low, DecimalType t) {
            if (high == low >> 63 && t.precision() <= Decimal.MAX_LONG_DIGITS()) return Decimal.createUnsafe(low, t.precision(), t.scale())
            def b = BigInteger.valueOf(high).shiftLeft(64).or(new BigInteger(Long.toUnsignedString(low)))
            Decimal.apply(new BigDecimal(b, t.scale()), t.precision(), t.scale())
        }

        private void update(int a, Agg agg, int n) {
            if (agg.decimal) { updateDecimal(a, agg, n); return }
            double[] d = this.d[a], dv = this.dv
            long[] l = this.l[a], lv = this.lv
            boolean[] has = this.has[a], nv = this.nv
            boolean nulls = anyNull
            int[] gid = this.gid
            switch (agg.kind) {
                case Kind.SUM_DOUBLE:
                    // Spark: coalesce(sum, 0.0) + CAST(x AS DOUBLE), NULL input skipped
                    for (int i = 0; i < n; i++) {
                        if (nulls && nv[i]) continue
                        int g = gid[i]
                        d[g] = d[g] + dv[i]
                        has[g] = true
                    }
                    break
                case Kind.SUM_LONG:
                    boolean ansi = spec.ansi
                    for (int i = 0; i < n; i++) {
                        if (nulls && nv[i]) continue
                        int g = gid[i]
                        l[g] = ansi ? Math.addExact(l[g], lv[i]) : l[g] + lv[i]
                        has[g] = true
                    }
                    break
                case Kind.AVG:
                    // Spark: sum + coalesce(CAST(x AS DOUBLE), 0.0); count + (x IS NULL ? 0 : 1)
                    for (int i = 0; i < n; i++) {
                        int g = gid[i]
                        if (nulls && nv[i]) { d[g] = d[g] + 0.0d; continue }
                        d[g] = d[g] + dv[i]
                        l[g]++
                    }
                    break
                default:
                    boolean max = agg.kind == Kind.MAX
                    boolean floating = agg.input instanceof FloatType || agg.input instanceof DoubleType
                    for (int i = 0; i < n; i++) {
                        if (nulls && nv[i]) continue
                        int g = gid[i]
                        if (floating) {
                            if (!has[g] || replaces(dv[i], d[g], max)) { d[g] = dv[i]; has[g] = true }
                        } else {
                            long v = lv[i]
                            if (!has[g] || (max ? v > l[g] : v < l[g])) { l[g] = v; has[g] = true }
                        }
                    }
            }
        }

        // ---- group ids from the scan's codes: an array lookup per row ----
        private boolean byCode
        private int[] codeToGroup = new int[0]

        private void codedGroupIds(StringCodes codes, int[] sel, int n) {
            if (!byCode && size > (spec.keys.length == 0 ? 1 : 0)) throw new IllegalStateException('codes after batches without them')
            byCode = true
            if (codeToGroup.length < codes.size()) {
                int old = codeToGroup.length
                codeToGroup = Arrays.copyOf(codeToGroup, Math.max(codes.size(), old * 2))
                Arrays.fill(codeToGroup, old, codeToGroup.length, -1)
            }
            int[] c = codes.codes, map = codeToGroup, gid = this.gid
            for (int i = 0; i < n; i++) {
                int code = c[sel == null ? i : sel[i]]
                if (code < 0) { gid[i] = nullGroupId(); continue }
                int g = map[code]
                if (g < 0) { g = newGroup(UTF8String.fromBytes(codes.values[code])); map[code] = g }
                gid[i] = g
            }
        }

        // ---- group ids: open addressing, no boxing; a NULL key is its own group ----
        /** the golden-ratio multiplier, as an int (the hex literal would be a long in Groovy) */
        private static final int GOLDEN = -1640531527
        private int nullGroup = -1
        private int[] slots = filled(64)
        private long[] longKeys = new long[64]
        private byte[][] byteKeys = new byte[64][]

        private static int[] filled(int n) { int[] a = new int[n]; Arrays.fill(a, -1); a }

        private void groupIds(ColumnVector[] cols, FieldVector[] arrow, int[] sel, int n) {
            int[] keys = spec.keys
            int[] gid = this.gid
            if (keys.length == 0) { Arrays.fill(gid, 0, n, 0); return }
            if (keys.length > 1) {
                for (int i = 0; i < n; i++) {
                    int r = sel == null ? i : sel[i]
                    List<Object> k = new ArrayList<>(keys.length)
                    for (int j = 0; j < keys.length; j++) {
                        Object v = key(cols[keys[j]], spec.keyTypes[j], r)
                        k << (v instanceof UTF8String ? ((UTF8String) v).copy() : v)
                    }
                    gid[i] = group(k)
                }
                return
            }
            ColumnVector kc = cols[keys[0]]
            FieldVector kv = arrow == null ? null : arrow[keys[0]]
            DataType kt = spec.keyTypes[0]
            if (kt instanceof StringType) {
                if (kv instanceof VarCharVector) {
                    int vc = kv.valueCount
                    def off = seg(kv.offsetBuffer.memoryAddress(), (vc + 1) * 4L)
                    // the whole buffer, so a short key can be read as one 8-byte word (masked to its length)
                    def data = seg(kv.dataBuffer.memoryAddress(), Math.max(kv.dataBuffer.capacity(), (long) off.getAtIndex(ValueLayout.JAVA_INT, vc)))
                    def vb = seg(kv.validityBuffer.memoryAddress(), (vc + 7) >> 3)
                    for (int i = 0; i < n; i++) {
                        int r = sel == null ? i : sel[i]
                        if (((vb.get(ValueLayout.JAVA_BYTE, r >> 3) >> (r & 7)) & 1) == 0) { gid[i] = nullGroupId(); continue }
                        int s = off.getAtIndex(ValueLayout.JAVA_INT, r), e = off.getAtIndex(ValueLayout.JAVA_INT, r + 1)
                        gid[i] = bytesGroup(data, s, e - s)
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        int r = sel == null ? i : sel[i]
                        if (kc.isNullAt(r)) { gid[i] = nullGroupId(); continue }
                        byte[] b = kc.getUTF8String(r).getBytes()
                        gid[i] = bytesGroup(MemorySegment.ofArray(b), 0, b.length)
                    }
                }
            } else {
                boolean lg = isLong(kt)
                if (kt instanceof DecimalType) {
                    for (int i = 0; i < n; i++) {
                        int r = sel == null ? i : sel[i]
                        gid[i] = kc.isNullAt(r) ? nullGroupId() : longGroup(XolveBatchIterator.unscaled(kc, r, (DecimalType) kt), true)
                    }
                    return
                }
                for (int i = 0; i < n; i++) {
                    int r = sel == null ? i : sel[i]
                    if (kc.isNullAt(r)) { gid[i] = nullGroupId(); continue }
                    gid[i] = longGroup(lg ? kc.getLong(r) : (long) kc.getInt(r), lg)
                }
            }
        }

        private int nullGroupId() {
            if (nullGroup < 0) nullGroup = newGroup(null)
            nullGroup
        }

        private int longGroup(long k, boolean lg) {
            int mask = slots.length - 1
            int h = (int) (k ^ (k >>> 32)) * GOLDEN
            for (int p = h & mask; ; p = (p + 1) & mask) {
                int g = slots[p]
                if (g < 0) { g = newGroup(lg ? (Object) k : (Object) (int) k); slots[p] = g; longKeys[g] = k; maybeGrow(); return g }
                if (longKeys[g] == k && keyOf[g] != null) return g
            }
        }

        private int bytesGroup(MemorySegment data, int start, int len) {
            boolean small = len <= 8 && start + 8L <= data.byteSize()
            long w = small ? word(data, start, len) : 0L
            int h = small ? shortHash(w, len) : longHash(data, start, len)
            int mask = slots.length - 1
            for (int p = h & mask; ; p = (p + 1) & mask) {
                int g = slots[p]
                if (g < 0) {
                    byte[] b = new byte[len]
                    MemorySegment.copy(data, ValueLayout.JAVA_BYTE, start, b, 0, len)
                    g = newGroup(UTF8String.fromBytes(b)); slots[p] = g; byteKeys[g] = b
                    longKeys[g] = len <= 8 ? word(MemorySegment.ofArray(Arrays.copyOf(b, 8)), 0, len) : 0L
                    maybeGrow(); return g
                }
                byte[] b = byteKeys[g]
                if (b == null || b.length != len) continue
                if (small ? longKeys[g] == w : same(data, start, b)) return g
            }
        }

        /** a key of up to 8 bytes as one little-endian word, the bytes past its length cleared */
        private static final ValueLayout.OfLong LE_LONG = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(java.nio.ByteOrder.LITTLE_ENDIAN)

        private static long word(MemorySegment data, long start, int len) {
            long w = data.get(LE_LONG, start)
            len == 8 ? w : w & ((1L << (len * 8)) - 1)
        }

        private static int shortHash(long w, int len) {
            long x = (w + len) * -7046029254386353131L
            (int) (x ^ (x >>> 32))
        }

        private static int longHash(MemorySegment data, int start, int len) {
            int h = 1
            for (int i = 0; i < len; i++) h = 31 * h + data.get(ValueLayout.JAVA_BYTE, start + i)
            h * GOLDEN
        }

        private static boolean same(MemorySegment data, int start, byte[] b) {
            for (int i = 0; i < b.length; i++) if (data.get(ValueLayout.JAVA_BYTE, start + i) != b[i]) return false
            true
        }

        /** keep the table at most half full; slots hold group ids, rehashed from the stored keys */
        private void maybeGrow() {
            if (size * 2 <= slots.length) return
            int[] old = slots
            slots = filled(old.length * 2)
            if (longKeys.length < slots.length) { longKeys = Arrays.copyOf(longKeys, slots.length); byteKeys = Arrays.copyOf(byteKeys, slots.length) }
            int mask = slots.length - 1
            for (int g : old) {
                if (g < 0) continue
                int h
                byte[] b = byteKeys[g]
                if (b != null) h = b.length <= 8 ? shortHash(longKeys[g], b.length) : longHash(MemorySegment.ofArray(b), 0, b.length)
                else { long k = longKeys[g]; h = (int) (k ^ (k >>> 32)) * GOLDEN }
                int p = h & mask
                while (slots[p] >= 0) p = (p + 1) & mask
                slots[p] = g
            }
        }

        private int newGroup(Object key) { group(key) }

        /** Spark's double ordering: NaN greatest, equal values (0.0 and -0.0 too) keep the first */
        private static boolean replaces(double v, double cur, boolean max) {
            if (v == cur) return false
            int c = Double.compare(v, cur)
            if (c == 0) return false
            max ? c > 0 : c < 0
        }

        /** one UnsafeRow per group: the keys, then each aggregate's buffers */
        Iterator<InternalRow> rows() {
            def project = UnsafeProjection.create(spec.outputSchema)
            int nk = spec.keys.length
            int width = spec.outputSchema.length()
            int g = 0
            new Iterator<InternalRow>() {
                boolean hasNext() { g < size }

                InternalRow next() {
                    Object[] v = new Object[width]
                    Object key = keyOf[g]
                    if (nk == 1) v[0] = key instanceof Long && spec.keyTypes[0] instanceof DecimalType ?
                            Decimal.createUnsafe((long) (Long) key, ((DecimalType) spec.keyTypes[0]).precision(), ((DecimalType) spec.keyTypes[0]).scale()) : key
                    else if (nk > 1) { List<Object> ks = (List<Object>) key; for (int j = 0; j < nk; j++) v[j] = ks[j] }
                    int p = nk
                    for (int a = 0; a < spec.aggs.size(); a++) {
                        Agg agg = spec.aggs[a]
                        boolean h = has[a][g]
                        switch (agg.kind) {
                            case Kind.SUM_DOUBLE: v[p++] = h ? (Object) d[a][g] : null; break
                            case Kind.SUM_LONG: v[p++] = h ? (Object) l[a][g] : null; break
                            case Kind.COUNT: v[p++] = l[a][g]; break
                            case Kind.AVG: v[p++] = d[a][g]; v[p++] = l[a][g]; break
                            case Kind.SUM_DECIMAL: v[p++] = over[a][g] ? null : decimal(hi[a][g], lo[a][g], agg.sumType()); v[p++] = !h; break
                            case Kind.AVG_DECIMAL: v[p++] = over[a][g] ? null : decimal(hi[a][g], lo[a][g], agg.sumType()); v[p++] = l[a][g]; break
                            case Kind.MIN_DECIMAL:
                            case Kind.MAX_DECIMAL: v[p++] = h ? decimal(hi[a][g], lo[a][g], (DecimalType) agg.input) : null; break
                            default:
                                if (!h) v[p++] = null
                                else if (agg.input instanceof FloatType) v[p++] = (float) d[a][g]
                                else if (agg.input instanceof DoubleType) v[p++] = d[a][g]
                                else if (isLong(agg.input)) v[p++] = l[a][g]
                                else v[p++] = (int) l[a][g]
                        }
                    }
                    g++
                    project.apply(new GenericInternalRow(v)).copy()
                }
            }
        }
    }
}
