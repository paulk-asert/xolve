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
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.expressions.Descending$
import org.apache.spark.sql.catalyst.expressions.NullsFirst$
import org.apache.spark.sql.catalyst.expressions.SortOrder
import org.apache.spark.sql.types.*
import org.apache.spark.sql.vectorized.ColumnVector

import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout

/**
 * Spark's ORDER BY ... LIMIT k over a Xolve node: which rows can still be among the best k. Spark's
 * TakeOrderedAndProject stays and gives the answer; this only keeps rows from it that can't matter,
 * which Spark would otherwise turn into rows of its own, copy and compare, every one.
 * <p>
 * Each partition keeps the k best values of the first sort key it has seen, and a row passes if its
 * value is at least as good as the worst of them. So a row is dropped only where k rows are strictly
 * better: ties pass, for the other sort keys (and Spark) to settle, and OFFSET is part of Spark's k.
 * Nothing is held back: a batch raises the bar, then its rows that reach it pass. In random order
 * that is about k log(rows / k) rows; in the worst order (each better than the last) about k a batch.
 * <p>
 * Values are compared as a long, larger being better, in Spark's order: NaN above everything, -0.0
 * equal to 0.0, NULLs first or last. NULL shares its long with the most extreme value, which makes
 * them ties, and ties pass.
 */
@CompileStatic
@EqualsAndHashCode
class SparkTopK implements Serializable {
    /** above this many rows the bar hardly helps, and Spark's own node is left alone */
    static final int MAX_LIMIT = 100_000

    final int column
    final String name
    final DataType type
    final boolean descending, nullsFirst
    final int limit

    private SparkTopK(int column, String name, DataType type, boolean descending, boolean nullsFirst, int limit) {
        this.column = column; this.name = name; this.type = type
        this.descending = descending; this.nullsFirst = nullsFirst; this.limit = limit
    }

    /** the node to put under Spark's, or null with the reason logged */
    static SparkTopK decide(List<SortOrder> order, int limit, List<Attribute> output) {
        String problem = null
        SparkTopK spec = null
        def first = order ? order[0] : null
        def unsupported = output.find { Attribute a -> !SparkTranslator.compactable(a.dataType()) }
        if (first == null || limit <= 0) problem = 'no sort key or no rows asked for'
        else if (limit > MAX_LIMIT) problem = "LIMIT $limit is above $MAX_LIMIT"
        else if (!(first.child() instanceof AttributeReference)) problem = "the first sort key is not a column: ${first.child().sql()}"
        else if (unsupported) problem = "column ${unsupported.name()} of type ${unsupported.dataType().simpleString()} can't be compacted"
        else {
            def key = (AttributeReference) first.child()
            int i = output.findIndexOf { Attribute a -> a.exprId() == key.exprId() }
            if (i < 0) problem = "unbound sort key ${key.name()}"
            else if (!ranked(key.dataType())) problem = "the first sort key ${key.name()} is ${key.dataType().simpleString()}"
            else spec = new SparkTopK(i, key.name(), key.dataType(), first.direction() instanceof Descending$, first.nullOrdering() instanceof NullsFirst$, limit)
        }
        XolvePlanning.record(spec ? "top k in Xolve: $spec" : "every row goes to Spark's top k: $problem")
        spec
    }

    private static boolean ranked(DataType t) {
        t instanceof FloatType || t instanceof DoubleType || t instanceof IntegerType || t instanceof LongType || t instanceof ShortType ||
                t instanceof ByteType || t instanceof DateType || t instanceof TimestampType || t instanceof TimestampNTZType
    }

    String toString() { "best $limit by $name ${descending ? 'DESC' : 'ASC'} NULLS ${nullsFirst ? 'FIRST' : 'LAST'}" }

    Bar newBar() { new Bar(this) }

    /** one partition's bar: the k best ranks so far, as a min-heap whose root is the bar */
    @CompileStatic
    static class Bar {
        private final SparkTopK spec
        private final long nullRank
        private long[] heap
        private int size
        private long[] ranks = new long[0]

        Bar(SparkTopK spec) {
            this.spec = spec
            this.heap = new long[Math.min(spec.limit, 1024)]
            this.nullRank = spec.nullsFirst ? Long.MAX_VALUE : Long.MIN_VALUE
        }

        /** keeps in sel (n row numbers) the rows that can still be among the best k, in order; returns how many */
        int keep(ColumnVector values, FieldVector arrow, int[] sel, int n) {
            if (ranks.length < n) ranks = new long[Math.max(n, 4096)]
            rank(values, arrow, sel, n)
            for (int i = 0; i < n; i++) offer(ranks[i])
            if (size < spec.limit) return n
            long bar = heap[0]
            int k = 0
            for (int i = 0; i < n; i++) if (ranks[i] >= bar) sel[k++] = sel[i]
            k
        }

        private void rank(ColumnVector values, FieldVector arrow, int[] sel, int n) {
            boolean desc = spec.descending
            boolean nulls = values.hasNull()
            DataType t = spec.type
            if (t instanceof FloatType && arrow instanceof Float4Vector) {
                def s = segment(arrow, 4)
                for (int i = 0; i < n; i++) ranks[i] = directed(ofDouble((double) s.getAtIndex(ValueLayout.JAVA_FLOAT, sel[i])), desc)
            } else if (t instanceof DoubleType && arrow instanceof Float8Vector) {
                def s = segment(arrow, 8)
                for (int i = 0; i < n; i++) ranks[i] = directed(ofDouble(s.getAtIndex(ValueLayout.JAVA_DOUBLE, sel[i])), desc)
            } else if (t instanceof IntegerType && arrow instanceof IntVector) {
                def s = segment(arrow, 4)
                for (int i = 0; i < n; i++) ranks[i] = directed((long) s.getAtIndex(ValueLayout.JAVA_INT, sel[i]), desc)
            } else if (t instanceof LongType && arrow instanceof BigIntVector) {
                def s = segment(arrow, 8)
                for (int i = 0; i < n; i++) ranks[i] = directed(s.getAtIndex(ValueLayout.JAVA_LONG, sel[i]), desc)
            } else {
                for (int i = 0; i < n; i++) {
                    int r = sel[i]
                    ranks[i] = nulls && values.isNullAt(r) ? nullRank : directed(value(values, r), desc)
                }
                return
            }
            if (nulls) for (int i = 0; i < n; i++) if (values.isNullAt(sel[i])) ranks[i] = nullRank
        }

        private static MemorySegment segment(FieldVector v, int width) {
            MemorySegment.ofAddress(v.dataBuffer.memoryAddress()).reinterpret(v.valueCount * (long) width)
        }

        private long value(ColumnVector v, int r) {
            DataType t = spec.type
            if (t instanceof FloatType) return ofDouble((double) v.getFloat(r))
            if (t instanceof DoubleType) return ofDouble(v.getDouble(r))
            if (t instanceof IntegerType || t instanceof DateType) return (long) v.getInt(r)
            if (t instanceof ShortType) return (long) v.getShort(r)
            if (t instanceof ByteType) return (long) v.getByte(r)
            v.getLong(r)
        }

        /** a double as a long in Spark's order: NaN (made one value) the largest, -0.0 as 0.0 */
        static long ofDouble(double d) {
            long bits = Double.doubleToLongBits(d == 0d ? 0d : d)
            bits ^ ((bits >> 63) & Long.MAX_VALUE)
        }

        /** larger is better: ascending order reversed (~x, which unlike -x has no overflow) */
        private static long directed(long x, boolean descending) { descending ? x : ~x }

        private void offer(long rank) {
            if (size == spec.limit) {
                if (rank <= heap[0]) return
                heap[0] = rank
                int i = 0
                while (true) {
                    int c = 2 * i + 1
                    if (c >= size) break
                    if (c + 1 < size && heap[c + 1] < heap[c]) c++
                    if (heap[i] <= heap[c]) break
                    swap(i, c)
                    i = c
                }
                return
            }
            if (size == heap.length) heap = Arrays.copyOf(heap, Math.min(spec.limit, size * 2))
            heap[size] = rank
            int i = size++
            while (i > 0) {
                int p = (i - 1) >> 1
                if (heap[p] <= heap[i]) break
                swap(i, p)
                i = p
            }
        }

        private void swap(int a, int b) { long x = heap[a]; heap[a] = heap[b]; heap[b] = x }
    }
}
