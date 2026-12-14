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
import org.apache.arrow.vector.VarCharVector
import org.apache.parquet.bytes.BytesUtils
import org.apache.parquet.column.ColumnDescriptor
import org.apache.parquet.column.Encoding
import org.apache.parquet.column.page.DataPage
import org.apache.parquet.column.page.DataPageV1
import org.apache.parquet.column.page.DataPageV2
import org.apache.parquet.column.page.DictionaryPage
import org.apache.parquet.column.page.PageReader
import org.apache.parquet.column.Dictionary
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import xolve.memory.DeviceColumn
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray
import uk.ac.manchester.tornado.api.types.arrays.FloatArray
import uk.ac.manchester.tornado.api.types.arrays.IntArray
import uk.ac.manchester.tornado.api.types.arrays.LongArray

import java.lang.foreign.MemorySegment
import java.nio.ByteBuffer
import java.nio.ByteOrder

/**
 * Decodes one column chunk of a flat column page by page, straight into a device column's buffers
 * (or a VarCharVector), skipping parquet-column's record assembly:
 * <ul>
 *   <li>PLAIN pages with no nulls in the range: one {@code MemorySegment.copy} of the page bytes into
 *   the shared Arrow/TornadoVM buffer (Parquet and Arrow are both little-endian)</li>
 *   <li>dictionary pages: ids decoded a run at a time, then a gather from a primitive array</li>
 *   <li>definition levels: decoded in bulk; all-valid ranges set the validity bitmap a byte at a time</li>
 * </ul>
 * Data page v1 and v2, any compression (the page reader decompresses). Chunks with other encodings
 * (DELTA_*, BYTE_STREAM_SPLIT) or nesting are left to parquet-column's ColumnReader: see {@link #canDecode}.
 */
@CompileStatic
final class ColumnChunkDecoder {
    static final Set<Encoding> SUPPORTED = EnumSet.of(Encoding.PLAIN, Encoding.PLAIN_DICTIONARY,
            Encoding.RLE_DICTIONARY, Encoding.RLE, Encoding.BIT_PACKED)

    private final ColumnDescriptor descriptor
    private final PageReader pages
    private final PrimitiveTypeName type
    private final int maxDef
    private final int width

    private float[] dictFloats
    private double[] dictDoubles
    private int[] dictInts
    private long[] dictLongs
    private byte[][] dictBinary

    // the current page
    private int pageLeft
    private HybridDecoder defs
    private HybridDecoder ids
    private ByteBuffer data
    private MemorySegment dataSegment
    private int dataPos

    private int[] defBuf = new int[0]
    private int[] idBuf = new int[0]
    /** this chunk's dictionary id -> the scan-wide code (StringCodes), made on first use */
    private int[] remap

    /** a TIMESTAMP column's unit in this file; null for the other types, BIGINT too */
    private final TimeUnits unit
    /** how the file keeps a DECIMAL's units, or an INT96's; null for the other types */
    private final Units units

    /** flat column, encodings this decoder handles, and a type it can write (64-bit integers into device memory only: TIMESTAMPs, and BIGINTs that kernels read) */
    static boolean canDecode(ColumnDescriptor d, ColumnChunkMetaData meta, boolean bigint = false) {
        if (DecimalUnits.isDecimal(d.primitiveType)) {
            def units = bigint ? DecimalUnits.of(d.primitiveType) : null
            return units != null && units.width > 0 && d.maxRepetitionLevel == 0 && d.maxDefinitionLevel <= 1 && SUPPORTED.containsAll(meta.encodings)
        }
        d.maxRepetitionLevel == 0 && d.maxDefinitionLevel <= 1 &&
                d.primitiveType.primitiveTypeName in [PrimitiveTypeName.FLOAT, PrimitiveTypeName.DOUBLE,
                                                      PrimitiveTypeName.INT32, PrimitiveTypeName.BINARY] + (bigint || TimeUnits.of(d.primitiveType) != null ? [PrimitiveTypeName.INT64] : []) + (Int96.isOne(d.primitiveType) ? [PrimitiveTypeName.INT96] : []) &&
                SUPPORTED.containsAll(meta.encodings)
    }

    ColumnChunkDecoder(ColumnDescriptor descriptor, PageReader pages) {
        this.descriptor = descriptor
        this.pages = pages
        this.type = descriptor.primitiveType.primitiveTypeName
        this.maxDef = descriptor.maxDefinitionLevel
        this.units = Int96.isOne(descriptor.primitiveType) ? (Units) Int96.INSTANCE : DecimalUnits.of(descriptor.primitiveType)
        this.width = units != null ? units.width : type == PrimitiveTypeName.DOUBLE || type == PrimitiveTypeName.INT64 ? 8 : 4
        this.unit = TimeUnits.of(descriptor.primitiveType)
        DictionaryPage dp = pages.readDictionaryPage()
        if (dp != null) loadDictionary(dp.encoding.initDictionary(descriptor, dp))
    }

    private void loadDictionary(Dictionary d) {
        int n = d.maxId + 1
        if (units != null && type != PrimitiveTypeName.INT64) {
            dictLongs = new long[n]
            for (int i = 0; i < n; i++) dictLongs[i] = type == PrimitiveTypeName.INT32 ? (long) d.decodeToInt(i) : units.of(d.decodeToBinary(i))
            return
        }
        switch (type) {
            case PrimitiveTypeName.FLOAT: dictFloats = new float[n]; for (int i = 0; i < n; i++) dictFloats[i] = d.decodeToFloat(i); break
            case PrimitiveTypeName.DOUBLE: dictDoubles = new double[n]; for (int i = 0; i < n; i++) dictDoubles[i] = d.decodeToDouble(i); break
            case PrimitiveTypeName.INT64: dictLongs = new long[n]; for (int i = 0; i < n; i++) dictLongs[i] = micros(d.decodeToLong(i)); break
            case PrimitiveTypeName.INT32: dictInts = new int[n]; for (int i = 0; i < n; i++) dictInts[i] = d.decodeToInt(i); break
            default: dictBinary = new byte[n][]; for (int i = 0; i < n; i++) dictBinary[i] = d.decodeToBinary(i).bytes
        }
    }

    private long micros(long v) { unit == null ? v : unit.micros(v) }

    private void nextPage() {
        DataPage page = pages.readPage()
        if (page == null) throw new IllegalStateException("column ${descriptor} has no more pages")
        pageLeft = page.valueCount
        Encoding valueEncoding
        ByteBuffer values
        int bitWidth = BytesUtils.getWidthFromMaxInt(maxDef)
        if (page instanceof DataPageV1) {
            def p = (DataPageV1) page
            ByteBuffer buf = p.bytes.toByteBuffer().slice().order(ByteOrder.LITTLE_ENDIAN)
            int pos = 0
            if (maxDef > 0) {
                if (p.dlEncoding != Encoding.RLE) throw new UnsupportedOperationException("definition levels in ${p.dlEncoding}")
                int len = buf.getInt(0)
                defs = new HybridDecoder(buf, 4, 4 + len, bitWidth)
                pos = 4 + len
            }
            values = buf.slice(pos, buf.limit() - pos).order(ByteOrder.LITTLE_ENDIAN)
            valueEncoding = p.valueEncoding
        } else {
            def p = (DataPageV2) page
            if (maxDef > 0) {
                ByteBuffer d = p.definitionLevels.toByteBuffer().slice().order(ByteOrder.LITTLE_ENDIAN)
                defs = new HybridDecoder(d, 0, d.limit(), bitWidth)
            }
            values = p.data.toByteBuffer().slice().order(ByteOrder.LITTLE_ENDIAN)
            valueEncoding = p.dataEncoding
        }
        if (valueEncoding.usesDictionary()) {
            if (dictFloats == null && dictDoubles == null && dictInts == null && dictLongs == null && dictBinary == null) {
                throw new IllegalStateException("dictionary page missing for ${descriptor}")
            }
            ids = new HybridDecoder(values, 1, values.limit(), values.get(0) & 0xFF)
            data = null
        } else if (valueEncoding == Encoding.PLAIN) {
            ids = null
            data = values
            dataSegment = MemorySegment.ofBuffer(values)
            dataPos = 0
        } else {
            throw new UnsupportedOperationException("value encoding $valueEncoding")
        }
    }

    /** decodes the next {@code count} values into rows [offset, offset+count) of a device column */
    void read(DeviceColumn dc, int offset, int count) {
        while (count > 0) {
            if (pageLeft == 0) nextPage()
            int take = Math.min(count, pageLeft)
            int valid = levels(take)
            ArrowBuf validity = dc.vector.validityBuffer
            if (valid == take) {
                setValid(validity, offset, take)
                if (ids == null) copyPlain(dc, offset, take) else gather(dc, offset, take)
            } else {
                scatter(dc, validity, offset, take, valid)
            }
            pageLeft -= take
            offset += take
            count -= take
        }
    }

    /**
     * decodes the next {@code count} strings into rows [offset, offset+count), and with {@code sc}
     * their scan-wide codes (-1 for NULL) into the same rows of {@code sc.codes}
     */
    void read(VarCharVector v, int offset, int count, StringCodes sc = null) {
        if (sc != null && remap == null && dictBinary != null) remap = sc.remap(dictBinary)
        int[] codes = sc?.codes
        while (count > 0) {
            if (pageLeft == 0) nextPage()
            int take = Math.min(count, pageLeft)
            int valid = levels(take)
            if (ids != null) {
                ensureIds(valid)
                ids.read(idBuf, 0, valid)
            }
            int k = 0
            for (int i = 0; i < take; i++) {
                if (valid != take && defBuf[i] != maxDef) {
                    v.setNull(offset + i)
                    if (codes != null) codes[offset + i] = -1
                    continue
                }
                if (ids != null) {
                    int id = idBuf[k++]
                    byte[] b = dictBinary[id]
                    v.setSafe(offset + i, b, 0, b.length)
                    if (codes != null) codes[offset + i] = remap[id]
                } else {
                    int len = data.getInt(dataPos)
                    v.setSafe(offset + i, data, dataPos + 4, len)
                    if (codes != null) codes[offset + i] = sc.code(data, dataPos + 4, len)
                    dataPos += 4 + len
                }
            }
            pageLeft -= take
            offset += take
            count -= take
        }
    }

    /** decodes {@code take} definition levels; returns how many are non-null */
    private int levels(int take) {
        if (maxDef == 0) return take
        if (defBuf.length < take) defBuf = new int[Math.max(take, 4096)]
        defs.read(defBuf, 0, take)
        int valid = 0
        for (int i = 0; i < take; i++) valid += defBuf[i]
        valid
    }

    private void ensureIds(int n) {
        if (idBuf.length < n) idBuf = new int[Math.max(n, 4096)]
    }

    private void copyPlain(DeviceColumn dc, int offset, int take) {
        if (units != null && type != PrimitiveTypeName.INT64) {
            LongArray f = (LongArray) dc.values
            for (int i = 0; i < take; i++) { f.set(offset + i, units.at(data, dataPos)); dataPos += width }
            return
        }
        long bytes = take * (long) width
        MemorySegment.copy(dataSegment, dataPos, segment(dc), offset * (long) width, bytes)
        if (unit != null && unit != TimeUnits.MICROS) {
            LongArray f = (LongArray) dc.values
            for (int i = offset; i < offset + take; i++) f.set(i, unit.micros(f.get(i)))
        }
        dataPos += (int) bytes
    }

    private void gather(DeviceColumn dc, int offset, int take) {
        ensureIds(take)
        ids.read(idBuf, 0, take)
        int[] id = idBuf
        switch (units != null ? PrimitiveTypeName.INT64 : type) {
            case PrimitiveTypeName.FLOAT:
                FloatArray f = (FloatArray) dc.values; float[] d = dictFloats
                for (int i = 0; i < take; i++) f.set(offset + i, d[id[i]])
                break
            case PrimitiveTypeName.DOUBLE:
                DoubleArray f = (DoubleArray) dc.values; double[] d = dictDoubles
                for (int i = 0; i < take; i++) f.set(offset + i, d[id[i]])
                break
            case PrimitiveTypeName.INT64:
                LongArray f = (LongArray) dc.values; long[] d = dictLongs
                for (int i = 0; i < take; i++) f.set(offset + i, d[id[i]])
                break
            default:
                IntArray f = (IntArray) dc.values; int[] d = dictInts
                for (int i = 0; i < take; i++) f.set(offset + i, d[id[i]])
        }
    }

    /**
     * A range with nulls: values are stored for the non-null rows only. The column's array is typed
     * once, before the loop, by {@code instanceof} tests: a cast in the loop would be an
     * {@code invokedynamic} per row (DESIGN.md §4), about 2.5 µs each in a native image.
     */
    private void scatter(DeviceColumn dc, ArrowBuf validity, int offset, int take, int valid) {
        if (ids != null) { ensureIds(valid); ids.read(idBuf, 0, valid) }
        FloatArray fa = null
        DoubleArray da = null
        IntArray ia = null
        LongArray la = null
        def values = dc.values
        if (values instanceof FloatArray) fa = values
        else if (values instanceof DoubleArray) da = values
        else if (values instanceof IntArray) ia = values
        else if (values instanceof LongArray) la = values
        int k = 0
        for (int i = 0; i < take; i++) {
            int row = offset + i
            if (defBuf[i] != maxDef) { clearBit(validity, row); continue }
            setBit(validity, row)
            if (fa != null) fa.set(row, ids != null ? dictFloats[idBuf[k++]] : data.getFloat(dataPos))
            else if (da != null) da.set(row, ids != null ? dictDoubles[idBuf[k++]] : data.getDouble(dataPos))
            else if (la != null) la.set(row, ids != null ? dictLongs[idBuf[k++]] : units != null ? units.at(data, dataPos) : micros(data.getLong(dataPos)))
            else ia.set(row, ids != null ? dictInts[idBuf[k++]] : data.getInt(dataPos))
            if (ids == null) dataPos += width
        }
    }

    private static MemorySegment segment(DeviceColumn dc) {
        dc.values instanceof FloatArray ? ((FloatArray) dc.values).segment
                : dc.values instanceof DoubleArray ? ((DoubleArray) dc.values).segment
                : dc.values instanceof LongArray ? ((LongArray) dc.values).segment : ((IntArray) dc.values).segment
    }

    /** sets bits [from, from+n) of an Arrow validity bitmap, whole bytes at a time in the middle */
    static void setValid(ArrowBuf b, int from, int n) {
        int i = from, end = from + n
        while (i < end && (i & 7) != 0) setBit(b, i++)
        if (end - i >= 8) {
            int bytes = (end - i) >> 3
            b.setOne(i >> 3, bytes)
            i += bytes << 3
        }
        while (i < end) setBit(b, i++)
    }

    private static void setBit(ArrowBuf b, int i) {
        long idx = i >> 3
        b.setByte(idx, b.getByte(idx) | (1 << (i & 7)))
    }

    private static void clearBit(ArrowBuf b, int i) {
        long idx = i >> 3
        b.setByte(idx, b.getByte(idx) & ~(1 << (i & 7)))
    }
}
