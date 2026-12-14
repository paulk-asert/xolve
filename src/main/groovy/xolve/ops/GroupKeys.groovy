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

import java.util.stream.IntStream

/**
 * The groups of a GROUP BY: each distinct key gets the next slot (0, 1, 2...), in order of arrival, and no
 * row makes an object. A key is one 64-bit word per column, and a bit for each column that is NULL:
 * <ul>
 * <li>a whole number, date or timestamp is its value, and a BOOLEAN 1 or 0;
 * <li>a FLOAT or DOUBLE is its bits, with one NaN, and 0.0 and -0.0 apart (as {@code Double.equals} has them);
 * <li>a string of up to 7 bytes is its bytes and their number, so it needs no look-up; a longer one is its
 *     place among the column's distinct longer strings.
 * </ul>
 * A batch's rows are first looked up among the groups there are, on several threads; then one thread adds the
 * keys that weren't found, in the rows' order. So the slots are the same as if one thread had done it all.
 */
@CompileStatic
final class GroupKeys {
    /** the top byte of a word for a longer string; a short one has its length there, 0 to 7 */
    private static final long LONGER = 0xFFL << 56
    /** a longer string that the column hasn't had yet: no group's word */
    private static final long NEW = LONGER | 0xFFFFFFFFL
    /** the slot of a row whose key wasn't found */
    private static final int NONE = -2
    /** rows one thread looks up at a time */
    private static final int AT_ONCE = 8192
    private static final long MIX = -7046029254386353131L   // 2^64 / the golden ratio

    private final int width
    private final Strings[] strings
    private final boolean[] isFloat, isDouble, isString
    /** by slot: its key's words, one per column, then a word of NULL bits */
    private long[] keys
    /** the hash table: slots, -1 for none */
    private int[] table = new int[128]
    /** this batch's keys by row, as those by slot are: one array, as an element of an array of arrays is a dynamic cast */
    private long[] words = new long[0]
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
        Arrays.fill(table, -1)
    }

    /** gives each row its group's slot, where {@code slots} isn't already -1 (a row the query leaves out) */
    void assign(List<FieldVector> columns, int[] slots, int n) {
        int stride = width + 1
        if (words.length < (long) n * stride) words = new long[Math.multiplyExact(n, stride)]
        int parts = (n + AT_ONCE - 1).intdiv(AT_ONCE) as int
        boolean[] missed = new boolean[parts]
        def range = IntStream.range(0, parts)
        (parts > 1 ? range.parallel() : range).forEach { int p ->
            int from = p * AT_ONCE, to = Math.min(n, from + AT_ONCE)
            Arrays.fill(words, from * stride, to * stride, 0L)
            for (int c = 0; c < width; c++) encode(c, columns.get(c), slots, from, to)
            missed[p] = width == 1 ? one(slots, from, to) : several(slots, from, to)
        }
        for (int p = 0; p < parts; p++) if (missed[p]) addMissed(columns, slots, p * AT_ONCE, Math.min(n, (p + 1) * AT_ONCE))
    }

    private void encode(int c, FieldVector v, int[] slots, int start, int end) {
        long[] w = words
        int stride = width + 1, first = start * stride + c
        boolean nulls = v.nullCount > 0
        ArrowBuf data = v.dataBuffer
        if (isString[c]) {
            ArrowBuf offsets = v.offsetBuffer
            Strings longer = strings[c]
            for (int row = start, i = first; row < end; row++, i += stride) {
                if (slots[row] < 0 || (nulls && v.isNull(row))) continue
                int from = offsets.getInt(row * 4L), length = offsets.getInt(row * 4L + 4L) - from
                if (length <= 7) {
                    long x = ((long) length) << 56
                    for (int b = 0; b < length; b++) x |= (data.getByte((long) from + b) & 0xFFL) << (b * 8)
                    w[i] = x
                } else {
                    int id = longer.find(data, from, length)
                    w[i] = id < 0 ? NEW : LONGER | id
                }
            }
        } else if (isFloat[c]) {
            for (int row = start, i = first; row < end; row++, i += stride) w[i] = Float.floatToIntBits(data.getFloat(row * 4L))
        } else if (isDouble[c]) {
            for (int row = start, i = first; row < end; row++, i += stride) w[i] = Double.doubleToLongBits(data.getDouble(row * 8L))
        } else if (v instanceof BitVector) {
            for (int row = start, i = first; row < end; row++, i += stride) w[i] = (data.getByte((long) (row >> 3)) >> (row & 7)) & 1
        } else if (v instanceof IntVector || v instanceof DateDayVector) {
            for (int row = start, i = first; row < end; row++, i += stride) w[i] = data.getInt(row * 4L)
        } else {
            for (int row = start, i = first; row < end; row++, i += stride) w[i] = data.getLong(row * 8L)
        }
        if (!nulls) return
        long bit = 1L << c
        for (int row = start, i = first; row < end; row++, i += stride) {
            if (slots[row] < 0 || !v.isNull(row)) continue
            w[i] = 0L                                               // what is under a NULL can be anything
            w[i - c + width] |= bit
        }
    }

    /** looks rows up by their one key column; whether any weren't found */
    private boolean one(int[] slots, int start, int end) {
        long[] w = words, k = keys
        int[] t = table
        int mask = t.length - 1
        boolean missed = false
        for (int row = start; row < end; row++) {
            if (slots[row] < 0) continue
            long word = w[row * 2], none = w[row * 2 + 1]
            int at = spread(word * MIX) & mask, slot
            while ((slot = t[at]) >= 0 && !(k[slot * 2] == word && k[slot * 2 + 1] == none)) at = (at + 1) & mask
            if (slot < 0) { slot = NONE; missed = true }
            slots[row] = slot
        }
        missed
    }

    private boolean several(int[] slots, int start, int end) {
        int[] t = table
        boolean missed = false
        for (int row = start; row < end; row++) {
            if (slots[row] < 0) continue
            int slot = t[place(row)]
            if (slot < 0) { slot = NONE; missed = true }
            slots[row] = slot
        }
        missed
    }

    /** where the row's group is in the table, or the empty place it would have */
    private int place(int row) {
        int stride = width + 1, from = row * stride
        long[] w = words, k = keys
        int[] t = table
        int mask = t.length - 1, at = spread(hash(w, from)) & mask, slot
        while ((slot = t[at]) >= 0) {
            int base = slot * stride
            boolean same = true
            for (int c = 0; same && c < stride; c++) same = k[base + c] == w[from + c]
            if (same) break
            at = (at + 1) & mask
        }
        at
    }

    /** of the key whose words start at {@code from} (a lone column's without its NULL bit, as {@link #one} has it) */
    private long hash(long[] w, int from) {
        int wide = width
        if (wide == 1) return w[from] * MIX
        long h = w[from + wide]
        for (int c = 0; c < wide; c++) h = (h ^ w[from + c]) * MIX + (h >>> 29)
        h
    }

    /** the rows whose keys weren't found: each is a new group, unless a row before it has made it one */
    private void addMissed(List<FieldVector> columns, int[] slots, int start, int end) {
        for (int c = 0; c < width; c++) {
            if (!isString[c]) continue
            long[] w = words
            int stride = width + 1
            Strings longer = strings[c]
            ArrowBuf data = columns.get(c).dataBuffer, offsets = columns.get(c).offsetBuffer
            for (int row = start; row < end; row++) {
                if (slots[row] != NONE || w[row * stride + c] != NEW) continue
                int from = offsets.getInt(row * 4L)
                w[row * stride + c] = LONGER | longer.id(data, from, offsets.getInt(row * 4L + 4L) - from)
            }
        }
        int before = -1                                             // the row last added: data in the key's order has several alike in a row
        for (int row = start; row < end; row++) {
            if (slots[row] != NONE) continue
            if (before >= 0 && same(before, row)) { slots[row] = slots[before]; continue }
            int at = place(row), slot = table[at]
            slots[row] = slot >= 0 ? slot : add(row, at)
            before = row
        }
    }

    private boolean same(int a, int b) {
        long[] w = words
        int stride = width + 1, i = a * stride, j = b * stride
        for (int c = 0; c < stride; c++) if (w[i + c] != w[j + c]) return false
        true
    }

    private static int spread(long h) { (int) (h ^ (h >>> 32)) }

    /** the row's key as a new group, whose place in the table is {@code at} */
    private int add(int row, int at) {
        int slot = size++, stride = width + 1
        if ((long) size * stride > keys.length) keys = Arrays.copyOf(keys, Math.multiplyExact(keys.length, 2))
        for (int c = 0; c < stride; c++) keys[slot * stride + c] = words[row * stride + c]
        table[at] = slot
        if (size * 2 > table.length) grow()
        slot
    }

    private void grow() {
        int[] t = new int[Math.multiplyExact(table.length, 2)]
        Arrays.fill(t, -1)
        int mask = t.length - 1, stride = width + 1
        for (int slot = 0; slot < size; slot++) {
            int at = spread(hash(keys, slot * stride)) & mask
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
                if (length == 0xFF) ((VarCharVector) out).setSafe(slot, strings[c].bytes((int) x))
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
        private Text[] values = new Text[64]
        private int[] hashes = new int[64], table = new int[128]
        private int size

        Strings() { Arrays.fill(table, -1) }

        /** the string's number, or -1 if it has none */
        int find(ArrowBuf data, int from, int length) { table[place(data, from, length, hash(data, from, length))] }

        /** the string's number, the next one if it has none */
        int id(ArrowBuf data, int from, int length) {
            int hash = hash(data, from, length), at = place(data, from, length, hash), id = table[at]
            if (id >= 0) return id
            id = size++
            if (id == values.length) { values = Arrays.copyOf(values, id * 2); hashes = Arrays.copyOf(hashes, id * 2) }
            byte[] bytes = new byte[length]
            data.getBytes((long) from, bytes)
            values[id] = new Text(bytes)
            hashes[id] = hash
            table[at] = id
            if (size * 2 > table.length) grow()
            id
        }

        private static int hash(ArrowBuf data, int from, int length) {
            long h = length
            int whole = length & ~7
            for (int b = 0; b < whole; b += 8) h = (h ^ data.getLong((long) from + b)) * MIX + (h >>> 29)
            for (int b = whole; b < length; b++) h = (h ^ data.getByte((long) from + b)) * MIX + (h >>> 29)
            spread(h)
        }

        /** where the string is in the table, or the empty place it would have */
        private int place(ArrowBuf data, int from, int length, int hash) {
            int mask = table.length - 1, at = hash & mask, id
            while ((id = table[at]) >= 0) {
                if (hashes[id] == hash && values[id].same(data, from, length)) break
                at = (at + 1) & mask
            }
            at
        }

        byte[] bytes(int id) { values[id].bytes }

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

    /** a string's bytes: an object, as taking one array from an array of them is a dynamic cast, where threads wait for each other */
    @CompileStatic
    private static final class Text {
        final byte[] bytes

        Text(byte[] bytes) { this.bytes = bytes }

        boolean same(ArrowBuf data, int from, int length) {
            byte[] value = bytes
            if (value.length != length) return false
            for (int b = 0; b < length; b++) if (value[b] != data.getByte((long) from + b)) return false
            true
        }
    }
}
