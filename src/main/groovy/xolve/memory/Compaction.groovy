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
package xolve.memory

import groovy.transform.CompileStatic
import org.apache.arrow.vector.BaseFixedWidthVector
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.complex.FixedSizeListVector

import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout

/**
 * Selected rows of an Arrow vector into another, dense, on raw memory: for engines whose batches
 * have no selection vector (Spark, Flink), where a filter's output must be compacted. Values move
 * as 4- or 8-byte words (bit patterns preserved), validity a byte of output at a time, strings by
 * offset arithmetic and one copy each.
 */
@CompileStatic
class Compaction {
    /**
     * The rows to keep of {@code count} rows that start at row {@code from} of a file, as runs
     * [start, length, start, length, ...] counted from {@code from}; null when none of them is deleted.
     */
    static int[] liveRuns(BitSet deleted, long from, int count) {
        if (from > Integer.MAX_VALUE) return null
        int start = (int) from, at = start, end = (int) Math.min(Integer.MAX_VALUE, from + count)
        int next = deleted.nextSetBit(at)
        if (next < 0 || next >= end) return null
        int[] runs = new int[16]
        int n = 0
        while (at < end) {
            int live = deleted.nextClearBit(at)
            if (live >= end) break
            int stop = deleted.nextSetBit(live)
            if (stop < 0 || stop > end) stop = end
            if (n == runs.length) runs = Arrays.copyOf(runs, n * 2)
            runs[n++] = live - start
            runs[n++] = stop - live
            at = stop
        }
        Arrays.copyOf(runs, n)
    }

    static int rows(int[] runs) {
        int n = 0
        for (int i = 1; i < runs.length; i += 2) n += runs[i]
        n
    }

    /**
     * Closes the gaps between runs of rows, in place: a column's rows {@code offset + start} of each
     * run move down to follow the run before, from row {@code offset} on. Rows after the last one kept
     * are left as they were, to be written over. {@code codes}: a string column's codes, moved with it.
     */
    static void keep(FieldVector v, int[] codes, int offset, int count, int[] runs) {
        if (v instanceof VarCharVector) keepStrings((VarCharVector) v, offset, count, runs)
        else {
            boolean list = v instanceof FixedSizeListVector
            def data = list ? ((FixedSizeListVector) v).dataVector.dataBuffer : v.dataBuffer
            long width = list ? ((FixedSizeListVector) v).listSize * 4L : (long) ((BaseFixedWidthVector) v).typeWidth
            def d = seg(data.memoryAddress(), (offset + count) * width)
            int to = offset
            for (int i = 0; i < runs.length; i += 2) {
                int from = offset + runs[i], n = runs[i + 1]
                if (from != to) move(d, from, to, n, width)
                to += n
            }
        }
        keepValidity(seg(v.validityBuffer.memoryAddress(), (offset + count + 7) >> 3), offset, count, runs)
        if (codes != null) {
            int to = offset
            for (int i = 0; i < runs.length; i += 2) {
                System.arraycopy(codes, offset + runs[i], codes, to, runs[i + 1])
                to += runs[i + 1]
            }
        }
    }

    private static final int SHORT_RUN = 64

    /** n rows down, overlapping or not (MemorySegment.copy allows it); short runs are moved one by one, without its fixed cost */
    private static void move(MemorySegment d, int from, int to, int n, long width) {
        if (n <= SHORT_RUN && width == 4) for (int i = 0; i < n; i++) d.setAtIndex(ValueLayout.JAVA_INT, to + i, d.getAtIndex(ValueLayout.JAVA_INT, from + i))
        else if (n <= SHORT_RUN && width == 8) for (int i = 0; i < n; i++) d.setAtIndex(ValueLayout.JAVA_LONG, to + i, d.getAtIndex(ValueLayout.JAVA_LONG, from + i))
        else MemorySegment.copy(d, from * width, d, to * width, n * width)
    }

    private static void keepValidity(MemorySegment bits, int offset, int count, int[] runs) {
        // no NULLs: the bits stay as they are, all set
        boolean all = true
        for (int r = offset; r < offset + count && all;) {
            if ((r & 7) == 0 && r + 8 <= offset + count) { all = bits.get(ValueLayout.JAVA_BYTE, r >> 3) == (byte) -1; r += 8 }
            else { all = ((bits.get(ValueLayout.JAVA_BYTE, r >> 3) >> (r & 7)) & 1) != 0; r++ }
        }
        if (all) return
        // written a byte at a time: by the time one is written, every bit of it has been read
        int to = offset
        int acc = (offset & 7) == 0 ? 0 : bits.get(ValueLayout.JAVA_BYTE, offset >> 3) & ((1 << (offset & 7)) - 1)
        for (int i = 0; i < runs.length; i += 2) {
            int r = offset + runs[i], stop = r + runs[i + 1]
            for (; r < stop; r++) {
                acc |= ((bits.get(ValueLayout.JAVA_BYTE, r >> 3) >> (r & 7)) & 1) << (to & 7)
                if ((to & 7) == 7) { bits.set(ValueLayout.JAVA_BYTE, to >> 3, (byte) acc); acc = 0 }
                to++
            }
        }
        if ((to & 7) != 0) bits.set(ValueLayout.JAVA_BYTE, to >> 3, (byte) acc)
    }

    private static void keepStrings(VarCharVector v, int offset, int count, int[] runs) {
        int end = offset + count
        def o = seg(v.offsetBuffer.memoryAddress(), (end + 1) * 4L)
        // Arrow leaves the offsets of NULLs after the last row set unset: they are its end
        int last = v.lastSet
        int bytes = last < 0 ? 0 : o.getAtIndex(ValueLayout.JAVA_INT, last + 1)
        for (int r = last + 1; r <= end; r++) o.setAtIndex(ValueLayout.JAVA_INT, r, bytes)
        def d = seg(v.dataBuffer.memoryAddress(), Math.max(1L, (long) bytes))
        int to = offset, pos = o.getAtIndex(ValueLayout.JAVA_INT, offset)
        for (int i = 0; i < runs.length; i += 2) {
            int from = offset + runs[i], n = runs[i + 1]
            int start = o.getAtIndex(ValueLayout.JAVA_INT, from), len = o.getAtIndex(ValueLayout.JAVA_INT, from + n) - start
            if (from != to) {
                if (len > 0) MemorySegment.copy(d, start, d, pos, len)
                int shift = pos - start
                // the offsets read here are at or after the ones written, so none is written before it is read
                for (int k = 1; k <= n; k++) o.setAtIndex(ValueLayout.JAVA_INT, to + k, o.getAtIndex(ValueLayout.JAVA_INT, from + k) + shift)
            }
            to += n
            pos += len
        }
        v.lastSet = to - 1
    }

    static boolean supports(FieldVector v) {
        v instanceof Float4Vector || v instanceof Float8Vector || v instanceof IntVector || v instanceof BigIntVector ||
                v instanceof org.apache.arrow.vector.DateDayVector || v instanceof org.apache.arrow.vector.TimeStampVector || v instanceof VarCharVector
    }

    /** an empty vector for compacting {@code src} into; {@code asBoolean}: an int 0/1 column becomes a BitVector */
    static FieldVector target(FieldVector src, boolean asBoolean, int capacity) {
        def allocator = src.allocator
        FieldVector v = asBoolean ? new BitVector(src.name, allocator) : src.field.createVector(allocator)
        if (v instanceof VarCharVector) ((VarCharVector) v).allocateNew(capacity * 16L, capacity)
        else ((BaseFixedWidthVector) v).allocateNew(capacity)
        v
    }

    /** rows sel[0..k) of src into rows 0..k of dst */
    static void compact(FieldVector src, int[] sel, int k, FieldVector dst) {
        // Arrow may size a vector below the capacity asked for: grow it to hold k rows first
        while (dst.valueCapacity < k) dst.reAlloc()
        if (dst instanceof BitVector) booleans((IntVector) src, sel, k, (BitVector) dst)
        else if (src instanceof VarCharVector) strings((VarCharVector) src, sel, k, (VarCharVector) dst)
        else fixed(src, sel, k, dst, ((BaseFixedWidthVector) src).typeWidth)   // 4 or 8 bytes (FLOAT, INT; DOUBLE, BIGINT)
        validity(src, sel, k, dst)
        dst.valueCount = k
    }

    private static MemorySegment seg(long address, long bytes) {
        MemorySegment.ofAddress(address).reinterpret(bytes)
    }

    private static void fixed(FieldVector src, int[] sel, int k, FieldVector dst, int width) {
        def s = seg(src.dataBuffer.memoryAddress(), src.valueCount * (long) width)
        def d = seg(dst.dataBuffer.memoryAddress(), dst.dataBuffer.capacity())
        if (width == 4) {
            for (int i = 0; i < k; i++) d.setAtIndex(ValueLayout.JAVA_INT, i, s.getAtIndex(ValueLayout.JAVA_INT, sel[i]))
        } else {
            for (int i = 0; i < k; i++) d.setAtIndex(ValueLayout.JAVA_LONG, i, s.getAtIndex(ValueLayout.JAVA_LONG, sel[i]))
        }
    }

    private static void strings(VarCharVector src, int[] sel, int k, VarCharVector dst) {
        int n = src.valueCount
        def so = seg(src.offsetBuffer.memoryAddress(), (n + 1) * 4L)
        long total = 0
        for (int i = 0; i < k; i++) {
            int r = sel[i]
            total += so.getAtIndex(ValueLayout.JAVA_INT, r + 1) - so.getAtIndex(ValueLayout.JAVA_INT, r)
        }
        while (dst.dataBuffer.capacity() < total) dst.reallocDataBuffer()
        def sd = seg(src.dataBuffer.memoryAddress(), Math.max(1L, so.getAtIndex(ValueLayout.JAVA_INT, n) as long))
        def dd = seg(dst.dataBuffer.memoryAddress(), Math.max(1L, dst.dataBuffer.capacity()))
        def dof = seg(dst.offsetBuffer.memoryAddress(), (k + 1) * 4L)
        int pos = 0
        dof.setAtIndex(ValueLayout.JAVA_INT, 0, 0)
        for (int i = 0; i < k; i++) {
            int r = sel[i]
            int start = so.getAtIndex(ValueLayout.JAVA_INT, r)
            int len = so.getAtIndex(ValueLayout.JAVA_INT, r + 1) - start
            if (len > 0) MemorySegment.copy(sd, start, dd, pos, len)
            pos += len
            dof.setAtIndex(ValueLayout.JAVA_INT, i + 1, pos)
        }
        dst.lastSet = k - 1     // or setValueCount would "fill holes" over the offsets just written
    }

    /** the kernel keeps booleans as int 0/1 */
    private static void booleans(IntVector src, int[] sel, int k, BitVector dst) {
        def s = seg(src.dataBuffer.memoryAddress(), src.valueCount * 4L)
        def d = seg(dst.dataBuffer.memoryAddress(), dst.dataBuffer.capacity())
        int acc = 0
        for (int i = 0; i < k; i++) {
            if (s.getAtIndex(ValueLayout.JAVA_INT, sel[i]) != 0) acc |= 1 << (i & 7)
            if ((i & 7) == 7) { d.set(ValueLayout.JAVA_BYTE, i >> 3, (byte) acc); acc = 0 }
        }
        if ((k & 7) != 0) d.set(ValueLayout.JAVA_BYTE, k >> 3, (byte) acc)
    }

    private static void validity(FieldVector src, int[] sel, int k, FieldVector dst) {
        def d = seg(dst.validityBuffer.memoryAddress(), dst.validityBuffer.capacity())
        if (k == 0) return
        if (src.nullCount == 0) {
            d.asSlice(0, (k + 7) >> 3).fill((byte) 0xFF)
            return
        }
        def s = seg(src.validityBuffer.memoryAddress(), (src.valueCount + 7) >> 3)
        int acc = 0
        for (int i = 0; i < k; i++) {
            int r = sel[i]
            acc |= ((s.get(ValueLayout.JAVA_BYTE, r >> 3) >> (r & 7)) & 1) << (i & 7)
            if ((i & 7) == 7) { d.set(ValueLayout.JAVA_BYTE, i >> 3, (byte) acc); acc = 0 }
        }
        if ((k & 7) != 0) d.set(ValueLayout.JAVA_BYTE, k >> 3, (byte) acc)
    }
}
