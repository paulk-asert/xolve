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
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.DateDayVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.TimeStampVector
import org.apache.arrow.vector.VarCharVector

/**
 * The groups of a GROUP BY: each distinct key gets the next slot (0, 1, 2...), in order of arrival, and no
 * row makes an object. A key is one 64-bit word per column, and a bit for each column that is NULL:
 * <ul>
 * <li>a whole number, date or timestamp is its value, and a BOOLEAN 1 or 0;
 * <li>a FLOAT or DOUBLE is its bits, with one NaN, and 0.0 and -0.0 apart (as {@code Double.equals} has them);
 * <li>a string of up to 7 bytes is its bytes and their number, so it needs no look-up; a longer one is its
 *     place among the column's distinct longer strings.
 * </ul>
 */
@CompileStatic
final class GroupKeys {
    /** the top byte of a word for a longer string; a short one has its length there, 0 to 7 */
    private static final long LONGER = 0xFFL << 56
    private static final long MIX = -7046029254386353131L   // 2^64 / the golden ratio

    private final int width
    private final Strings[] strings
    private final boolean[] isFloat, isDouble, isString
    /** by slot: its key's words, one per column, then a word of NULL bits */
    private long[] keys
    /** the hash table: slots, -1 for none */
    private int[] table = new int[128]
    /** this batch's words by row, per column, and NULL bits */
    private long[][] words
    private long[] nulls = new long[0]
    int size

    GroupKeys(List<FieldVector> columns) {
        width = columns.size()
        if (width > 63) throw new UnsupportedOperationException("GROUP BY of $width columns: at most 63")
        columns.each { FieldVector v ->
            if (!(v instanceof IntVector || v instanceof DateDayVector || v instanceof BigIntVector || v instanceof TimeStampVector || v instanceof BitVector ||
                    v instanceof Float4Vector || v instanceof Float8Vector || v instanceof VarCharVector)) {
                throw new UnsupportedOperationException("GROUP BY ${v.name}: a key can't be of type ${v.field.type}")
            }
        }
        strings = new Strings[width]
        isFloat = new boolean[width]; isDouble = new boolean[width]; isString = new boolean[width]
        for (int c = 0; c < width; c++) {
            isFloat[c] = columns[c] instanceof Float4Vector
            isDouble[c] = columns[c] instanceof Float8Vector
            isString[c] = columns[c] instanceof VarCharVector
            if (isString[c]) strings[c] = new Strings()
        }
        keys = new long[64 * (width + 1)]
        words = new long[width][0]
        Arrays.fill(table, -1)
    }

    /** gives each row its group's slot, where {@code slots} isn't already -1 (a row the query leaves out) */
    void assign(List<FieldVector> columns, int[] slots, int n) {
        if (nulls.length < n) {
            nulls = new long[n]
            for (int c = 0; c < width; c++) words[c] = new long[n]
        }
        Arrays.fill(nulls, 0, n, 0L)
        for (int c = 0; c < width; c++) encode(c, columns[c], slots, n)
        if (width == 1) one(words[0], slots, n) else several(slots, n)
    }

    private void encode(int c, FieldVector v, int[] slots, int n) {
        long[] w = words[c]
        long[] nul = nulls
        if (v.nullCount > 0) {
            long bit = 1L << c
            for (int row = 0; row < n; row++) if (slots[row] >= 0 && v.isNull(row)) nul[row] |= bit
        }
        ArrowBuf data = v.dataBuffer
        if (isString[c]) {
            ArrowBuf offsets = v.offsetBuffer
            Strings longer = strings[c]
            long bit = 1L << c
            for (int row = 0; row < n; row++) {
                if (slots[row] < 0 || (nul[row] & bit) != 0L) { w[row] = 0L; continue }
                int from = offsets.getInt(row * 4L), length = offsets.getInt(row * 4L + 4L) - from
                if (length <= 7) {
                    long x = ((long) length) << 56
                    for (int b = 0; b < length; b++) x |= (data.getByte((long) from + b) & 0xFFL) << (b * 8)
                    w[row] = x
                } else w[row] = LONGER | longer.id(data, from, length)
            }
        } else if (isFloat[c]) {
            for (int row = 0; row < n; row++) w[row] = Float.floatToIntBits(data.getFloat(row * 4L))
        } else if (isDouble[c]) {
            for (int row = 0; row < n; row++) w[row] = Double.doubleToLongBits(data.getDouble(row * 8L))
        } else if (v instanceof BitVector) {
            for (int row = 0; row < n; row++) w[row] = (data.getByte((long) (row >> 3)) >> (row & 7)) & 1
        } else if (v instanceof IntVector || v instanceof DateDayVector) {
            for (int row = 0; row < n; row++) w[row] = data.getInt(row * 4L)
        } else {
            for (int row = 0; row < n; row++) w[row] = data.getLong(row * 8L)
        }
        // what is under a NULL can be anything
        if (!isString[c] && v.nullCount > 0) for (int row = 0; row < n; row++) if ((nul[row] & (1L << c)) != 0L) w[row] = 0L
    }

    private void one(long[] w, int[] slots, int n) {
        long[] nul = nulls
        for (int row = 0; row < n; row++) {
            if (slots[row] < 0) continue
            long word = w[row], none = nul[row]
            int[] t = table
            long[] k = keys
            int mask = t.length - 1, at = spread(word * MIX) & mask, slot
            while ((slot = t[at]) >= 0 && !(k[slot * 2] == word && k[slot * 2 + 1] == none)) at = (at + 1) & mask
            slots[row] = slot >= 0 ? slot : add(row, at)
        }
    }

    private void several(int[] slots, int n) {
        int wide = width, stride = width + 1
        long[][] w = words
        long[] nul = nulls
        for (int row = 0; row < n; row++) {
            if (slots[row] < 0) continue
            long h = nul[row]
            for (int c = 0; c < wide; c++) h = (h ^ w[c][row]) * MIX + (h >>> 29)
            int[] t = table
            long[] k = keys
            int mask = t.length - 1, at = spread(h) & mask, slot
            while ((slot = t[at]) >= 0) {
                int base = slot * stride
                boolean same = k[base + wide] == nul[row]
                for (int c = 0; same && c < wide; c++) same = k[base + c] == w[c][row]
                if (same) break
                at = (at + 1) & mask
            }
            slots[row] = slot >= 0 ? slot : add(row, at)
        }
    }

    private static int spread(long h) { (int) (h ^ (h >>> 32)) }

    /** the row's key as a new group, whose place in the table is {@code at} */
    private int add(int row, int at) {
        int slot = size++, stride = width + 1
        if ((long) size * stride > keys.length) keys = Arrays.copyOf(keys, Math.multiplyExact(keys.length, 2))
        for (int c = 0; c < width; c++) keys[slot * stride + c] = words[c][row]
        keys[slot * stride + width] = nulls[row]
        table[at] = slot
        if (size * 2 > table.length) grow()
        slot
    }

    private void grow() {
        int[] t = new int[Math.multiplyExact(table.length, 2)]
        Arrays.fill(t, -1)
        int mask = t.length - 1, stride = width + 1
        for (int slot = 0; slot < size; slot++) {
            long none = keys[slot * stride + width], h
            if (width == 1) h = keys[slot * 2] * MIX
            else {
                h = none
                for (int c = 0; c < width; c++) h = (h ^ keys[slot * stride + c]) * MIX + (h >>> 29)
            }
            int at = spread(h) & mask
            while (t[at] >= 0) at = (at + 1) & mask
            t[at] = slot
        }
        table = t
    }

    /**
     * Key column {@code c} of every group, in slot order. The vector may be of another type than the key was
     * (a computed INTEGER comes out of a kernel as a FLOAT): a number is then converted.
     */
    void write(int c, FieldVector out) {
        int stride = width + 1
        boolean real = isFloat[c] || isDouble[c]
        byte[] small = new byte[7]
        for (int slot = 0; slot < size; slot++) {
            long x = keys[slot * stride + c]
            if ((keys[slot * stride + width] & (1L << c)) != 0L) { out.setNull(slot); continue }
            if (isString[c]) {
                int length = (int) (x >>> 56)
                if (length == 0xFF) ((VarCharVector) out).setSafe(slot, strings[c].values[(int) x])
                else {
                    for (int b = 0; b < length; b++) small[b] = (byte) (x >>> (b * 8))
                    ((VarCharVector) out).setSafe(slot, small, 0, length)
                }
                continue
            }
            double d = isFloat[c] ? (double) Float.intBitsToFloat((int) x) : isDouble[c] ? Double.longBitsToDouble(x) : (double) x
            if (out instanceof BitVector) ((BitVector) out).setSafe(slot, (int) x)
            else if (out instanceof IntVector) ((IntVector) out).setSafe(slot, real ? (int) d : (int) x)
            else if (out instanceof DateDayVector) ((DateDayVector) out).setSafe(slot, real ? (int) d : (int) x)
            else if (out instanceof BigIntVector) ((BigIntVector) out).setSafe(slot, real ? (long) d : x)
            else if (out instanceof TimeStampVector) ((TimeStampVector) out).setSafe(slot, real ? (long) d : x)
            else if (out instanceof Float4Vector) ((Float4Vector) out).setSafe(slot, (float) d)
            else ((Float8Vector) out).setSafe(slot, d)
        }
    }

    /** one column's distinct strings of 8 bytes or more, each with the next number */
    @CompileStatic
    private static final class Strings {
        byte[][] values = new byte[64][]
        private int[] hashes = new int[64], table = new int[128]
        private int size

        Strings() { Arrays.fill(table, -1) }

        long id(ArrowBuf data, int from, int length) {
            long h = length
            int whole = length & ~7
            for (int b = 0; b < whole; b += 8) h = (h ^ data.getLong((long) from + b)) * MIX + (h >>> 29)
            for (int b = whole; b < length; b++) h = (h ^ data.getByte((long) from + b)) * MIX + (h >>> 29)
            int hash = spread(h), mask = table.length - 1, at = hash & mask, id
            while ((id = table[at]) >= 0) {
                if (hashes[id] == hash && same(values[id], data, from, length)) return id
                at = (at + 1) & mask
            }
            id = size++
            if (id == values.length) { values = Arrays.copyOf(values, id * 2); hashes = Arrays.copyOf(hashes, id * 2) }
            byte[] bytes = new byte[length]
            data.getBytes((long) from, bytes)
            values[id] = bytes
            hashes[id] = hash
            table[at] = id
            if (size * 2 > table.length) grow()
            id
        }

        private static boolean same(byte[] value, ArrowBuf data, int from, int length) {
            if (value.length != length) return false
            for (int b = 0; b < length; b++) if (value[b] != data.getByte((long) from + b)) return false
            true
        }

        private void grow() {
            int[] t = new int[Math.multiplyExact(table.length, 2)]
            Arrays.fill(t, -1)
            int mask = t.length - 1
            for (int id = 0; id < size; id++) {
                int at = hashes[id] & mask
                while (t[at] >= 0) at = (at + 1) & mask
                t[at] = id
            }
            table = t
        }
    }
}
