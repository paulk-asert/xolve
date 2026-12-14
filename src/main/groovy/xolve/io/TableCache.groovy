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
package xolve.io

import groovy.transform.CompileStatic
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.vector.BaseFixedWidthVector
import org.apache.arrow.vector.BitVectorHelper
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.complex.FixedSizeListVector
import xolve.memory.DeviceColumn

import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path

/**
 * Decoded Parquet column chunks kept in memory, so repeated queries over the same files (an agent's,
 * a dashboard's) skip reading and decoding them: Spark's Arrow cache idea (SPARK-56978), for Xolve's
 * own scan. A chunk is one column of one row group of one file, keyed by the file's path, size and
 * last-modified time (a rewritten file misses), the row group and the column. The footers are kept too.
 * <p>
 * Opt-in, with a byte budget: {@code TableCache.enable('2GB')} or {@code -Dxolve.cache=2GB}. Least
 * recently used chunks go first. ParquetScan serves a row group from here only when every column the
 * query reads is here (then the file isn't opened at all); otherwise it decodes the row group as usual
 * and keeps what it decoded. Values are copied out into the scan's own batch buffers, which kernels
 * and GPU transfers already use; strings keep a per-chunk dictionary, so a string predicate or GROUP BY
 * still tests or groups by code.
 */
@CompileStatic
final class TableCache {
    private static volatile TableCache shared = fromProperty()

    /** the process's cache, or null when caching is off */
    static TableCache shared() { shared }

    static TableCache enable(Object budget) {
        shared = new TableCache(xolve.memory.MemoryBudget.parse(budget))
    }

    static void disable() { shared = null }

    private static TableCache fromProperty() {
        String p = System.getProperty('xolve.cache')
        p ? new TableCache(xolve.memory.MemoryBudget.parse(p)) : null
    }

    final long maxBytes
    private long bytes
    long hits, misses, evictions, served, decoded
    private final LinkedHashMap<String, Chunk> chunks = new LinkedHashMap<>(256, 0.75f, true)
    /** footers by file key: ParquetMetadata, held as Object so modules without parquet-hadoop can use the cache */
    private final Map<String, Object> footers = new HashMap<>()

    TableCache(long maxBytes) { this.maxBytes = maxBytes }

    /** a file's identity: path, size and last-modified time; null when they can't be had (no caching) */
    static String fileKey(Path file) {
        try {
            "${file.toUri()}|${Files.size(file)}|${Files.getLastModifiedTime(file).toMillis()}".toString()
        } catch (Exception ignored) {
            null
        }
    }

    synchronized Object footer(String fileKey) { footers[fileKey] }

    synchronized void footer(String fileKey, Object footer) { footers[fileKey] = footer }

    /** every one of these columns of a row group, or null (a miss) */
    synchronized Map<String, Chunk> row(String fileKey, int group, List<String> columns) {
        Map<String, Chunk> found = [:]
        for (String c : columns) {
            def chunk = chunks.get(key(fileKey, group, c))
            if (chunk == null) { misses++; return null }
            found[c] = chunk
        }
        hits++
        found
    }

    synchronized void put(String fileKey, int group, String column, Chunk chunk) {
        if (chunk.bytes > maxBytes) return
        def k = key(fileKey, group, column)
        def old = chunks.remove(k)
        if (old != null) bytes -= old.bytes
        while (bytes + chunk.bytes > maxBytes && !chunks.isEmpty()) {
            def eldest = chunks.entrySet().iterator().next()
            bytes -= eldest.value.bytes
            chunks.remove(eldest.key)
            evictions++
        }
        chunks.put(k, chunk)
        bytes += chunk.bytes
    }

    synchronized void served(long n) { served += n }

    synchronized void decoded(long n) { decoded += n }

    synchronized long getBytes() { bytes }

    synchronized int size() { chunks.size() }

    synchronized void clear() { chunks.clear(); footers.clear(); bytes = 0 }

    synchronized String describe() {
        String.format('%,d chunks, %,d of %,d MB, %d row-group hits, %d misses, %d evictions; %,d rows served, %,d decoded',
                chunks.size(), bytes >> 20, maxBytes >> 20, hits, misses, evictions, served, decoded)
    }

    private static String key(String fileKey, int group, String column) { "$fileKey#$group#$column".toString() }

    // ---- chunks

    /** a decoded column chunk: copied into a batch's column, from a row of the chunk on */
    static abstract class Chunk {
        final int rows
        Chunk(int rows) { this.rows = rows }
        abstract long getBytes()
        /** rows [from, from + count) of the chunk into the batch's column at {@code at} (codes: the scan's, if it codes the column) */
        abstract void copyTo(FieldVector target, DeviceColumn device, int from, int at, int count, StringCodes codes)
    }

    /** fixed-width values (INT, FLOAT, DOUBLE, DATE, BIGINT, a float vector per row) and their validity */
    static final class FixedChunk extends Chunk {
        final int width
        final byte[] data
        final long[] valid   // bit per row
        final boolean anyNull

        FixedChunk(int rows, int width, byte[] data, long[] valid, boolean anyNull) {
            super(rows)
            this.width = width; this.data = data; this.valid = valid; this.anyNull = anyNull
        }

        long getBytes() { data.length + valid.length * 8L + 64 }

        void copyTo(FieldVector target, DeviceColumn device, int from, int at, int count, StringCodes codes) {
            dataBuffer(target).setBytes((long) at * width, data, from * width, count * width)
            def validity = target.validityBuffer
            for (int i = 0; i < count; i++) {
                int r = from + i
                boolean ok = !anyNull || (valid[r >>> 6] & (1L << (r & 63))) != 0
                BitVectorHelper.setValidityBit(validity, at + i, ok ? 1 : 0)
            }
        }

        /** rows [at, at + count) of a decoded column, appended at {@code into} */
        static void capture(FieldVector source, int at, int count, byte[] data, long[] valid, int into, int width) {
            dataBuffer(source).getBytes((long) at * width, data, into * width, count * width)
            for (int i = 0; i < count; i++) {
                if (!source.isNull(at + i)) valid[(into + i) >>> 6] |= 1L << ((into + i) & 63)
            }
        }

        static ArrowBuf dataBuffer(FieldVector v) {
            v instanceof FixedSizeListVector ? ((FixedSizeListVector) v).dataVector.dataBuffer : v.dataBuffer
        }

        static int width(FieldVector v) {
            if (v instanceof FixedSizeListVector) return ((FixedSizeListVector) v).listSize * 4
            v instanceof BaseFixedWidthVector ? ((BaseFixedWidthVector) v).typeWidth : -1
        }
    }

    /**
     * strings: their bytes, offsets and validity; a per-chunk dictionary (an id per row) is built the
     * first time a scan wants the column's codes, if the chunk has few enough distinct values
     */
    static final class StringChunk extends Chunk {
        final int[] offsets       // rows + 1; a NULL is an empty run with valid unset
        final byte[] bytes
        final long[] valid
        private volatile int[] ids           // the dictionary's id per row (-1 NULL); null until built, or if too many values
        private volatile byte[][] dictionary
        private volatile boolean dictionaryTried
        static final int MAX_DICTIONARY = 1 << 15

        StringChunk(int rows, int[] offsets, byte[] bytes, long[] valid) {
            super(rows)
            this.offsets = offsets; this.bytes = bytes; this.valid = valid
        }

        long getBytes() { bytes.length + offsets.length * 4L + valid.length * 8L + rows * 4L + 64 }

        private synchronized void buildDictionary() {
            if (dictionaryTried) return
            Map<ByteBuffer, Integer> index = new HashMap<>()
            List<byte[]> dict = []
            int[] id = new int[rows]
            for (int r = 0; r < rows; r++) {
                if ((valid[r >>> 6] & (1L << (r & 63))) == 0) { id[r] = -1; continue }
                def k = ByteBuffer.wrap(bytes, offsets[r], offsets[r + 1] - offsets[r])
                Integer i = index.get(k)
                if (i == null) {
                    if (dict.size() >= MAX_DICTIONARY) { dictionaryTried = true; return }
                    i = dict.size()
                    dict << Arrays.copyOfRange(bytes, offsets[r], offsets[r + 1])
                    index.put(k, i)
                }
                id[r] = i
            }
            dictionary = dict as byte[][]
            ids = id
            dictionaryTried = true
        }

        /** the scan's codes for this chunk's dictionary, made once per scan and chunk */
        private final Map<StringCodes, int[]> remapped = new java.util.WeakHashMap<>()

        void copyTo(FieldVector target, DeviceColumn device, int from, int at, int count, StringCodes codes) {
            def v = (VarCharVector) target
            int[] map = null
            int[] id = null
            if (codes != null) {
                if (!dictionaryTried) buildDictionary()
                id = ids
                if (id != null) {
                    synchronized (remapped) {
                        map = remapped.get(codes)
                        if (map == null) remapped.put(codes, map = codes.remap(dictionary))
                    }
                }
            }
            // the bytes in one copy, the offsets shifted, the validity bit by bit. Rows are appended in
            // order, so this run's bytes start where the last row set ends; Arrow leaves the offsets of
            // NULLs after that row unset, so they are filled in here
            int last = v.lastSet
            int start = last < 0 ? 0 : v.offsetBuffer.getInt((long) (last + 1) * 4)
            int len = offsets[from + count] - offsets[from]
            while (v.dataBuffer.capacity() < (long) start + len) v.reallocDataBuffer()
            while (v.offsetBuffer.capacity() < (long) (at + count + 1) * 4 || v.validityBuffer.capacity() * 8 < at + count) v.reallocValidityAndOffsetBuffers()
            v.dataBuffer.setBytes(start, bytes, offsets[from], len)
            def ob = v.offsetBuffer
            for (int i = last + 1; i < at; i++) ob.setInt((long) i * 4, start)
            int shift = start - offsets[from]
            for (int i = 0; i <= count; i++) ob.setInt((long) (at + i) * 4, offsets[from + i] + shift)
            def vb = v.validityBuffer
            for (int i = 0; i < count; i++) {
                int r = from + i
                boolean ok = (valid[r >>> 6] & (1L << (r & 63))) != 0
                BitVectorHelper.setValidityBit(vb, at + i, ok ? 1 : 0)
                if (codes != null) codes.codes[at + i] = !ok ? -1 : map != null ? map[id[r]] : codes.code(Arrays.copyOfRange(bytes, offsets[r], offsets[r + 1]))
            }
            v.lastSet = at + count - 1
        }
    }

    /** a string chunk being captured, row group by row group: the bytes copied a run at a time */
    static final class StringBuilder2 {
        final int rows
        final int[] offsets
        final long[] valid
        private byte[] buf = new byte[1 << 16]
        private int used

        StringBuilder2(int rows) {
            this.rows = rows
            offsets = new int[rows + 1]
            valid = new long[(rows + 63) >>> 6]
        }

        /**
         * rows [at, at + count) of a decoded string column, appended at row {@code into}. A NULL's
         * offsets are only filled in when a later row is set, so the bytes are the span from the first
         * non-NULL row to the last (NULLs between them are empty), copied in one go
         */
        void append(VarCharVector v, int at, int count, int into) {
            int first = -1, last = -1
            for (int i = 0; i < count; i++) if (!v.isNull(at + i)) { if (first < 0) first = i; last = i }
            int base = used
            if (first >= 0) {
                int start = v.offsetBuffer.getInt((long) (at + first) * 4), end = v.offsetBuffer.getInt((long) (at + last + 1) * 4)
                int len = end - start
                if (used + len > buf.length) buf = Arrays.copyOf(buf, Math.max(buf.length * 2, used + len))
                v.dataBuffer.getBytes(start, buf, used, len)
                used += len
                base -= start
            }
            offsets[into] = into == 0 ? 0 : offsets[into]
            for (int i = 0; i < count; i++) {
                int r = into + i
                if (v.isNull(at + i)) { offsets[r + 1] = offsets[r]; continue }
                offsets[r + 1] = v.offsetBuffer.getInt((long) (at + i + 1) * 4) + base
                valid[r >>> 6] |= 1L << (r & 63)
            }
        }

        StringChunk build() { new StringChunk(rows, offsets, Arrays.copyOf(buf, used), valid) }
    }

}
