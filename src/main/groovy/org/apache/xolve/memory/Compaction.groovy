package org.apache.xolve.memory

import groovy.transform.CompileStatic
import org.apache.arrow.vector.BaseFixedWidthVector
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector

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
    static boolean supports(FieldVector v) {
        v instanceof Float4Vector || v instanceof Float8Vector || v instanceof IntVector || v instanceof BigIntVector ||
                v instanceof org.apache.arrow.vector.DateDayVector || v instanceof VarCharVector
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
