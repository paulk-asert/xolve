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
package xolve.hardwood

import dev.hardwood.OutputFile
import dev.hardwood.Validity
import dev.hardwood.metadata.LogicalType
import dev.hardwood.metadata.PhysicalType
import dev.hardwood.metadata.RepetitionType
import dev.hardwood.schema.FileSchema
import dev.hardwood.writer.ColumnBatch
import dev.hardwood.writer.ColumnWriter
import dev.hardwood.writer.Compression
import dev.hardwood.writer.ParquetFileWriter
import dev.hardwood.writer.WriterConfig
import groovy.transform.CompileStatic
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xolve.io.WriteFormat
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout
import java.nio.file.Path
import java.util.function.Consumer

/**
 * Writes batches as Parquet with Hardwood's column writer: each column of a batch goes over as one array (its selected
 * rows), and Hardwood cuts the pages and row groups and encodes the columns. INT, BIGINT, FLOAT, DOUBLE, DATE,
 * TIMESTAMP and strings, to local files. Options: {@code compression} (snappy by default; zstd, gzip, lz4_raw,
 * uncompressed) and {@code rowGroupBytes}.
 */
@CompileStatic
class HardwoodBatchWriter implements WriteFormat.BatchWriter {
    private final ParquetFileWriter writer
    private final ColumnWriter columns
    private final List<String> names
    /** by column: I(nt), L(ong), F(loat), D(ouble) or S(tring) */
    private final char[] kinds
    /** by column: whether it may have NULLs (a required column is given no mask, and a NULL in one is refused) */
    private final boolean[] optional
    private long rows

    HardwoodBatchWriter(Path file, Map<String, Field> fields, Map<String, Object> options) {
        def unknown = options.keySet() - ['compression', 'rowGroupBytes']
        if (unknown) throw new IllegalArgumentException("Hardwood: unknown options $unknown (compression, rowGroupBytes)")
        names = fields.keySet().toList()
        kinds = new char[names.size()]
        optional = new boolean[names.size()]
        def schema = FileSchema.builder('xolve')
        fields.eachWithIndex { String name, Field f, int c ->
            def rep = f.nullable ? RepetitionType.OPTIONAL : RepetitionType.REQUIRED
            def t = f.type
            optional[c] = f.nullable
            if (DeviceColumn.isDate32(t)) { kinds[c] = 'I' as char; schema.primitive(name, LogicalType.date(), rep) }
            else if (DeviceColumn.isTime(t)) { kinds[c] = 'L' as char; schema.primitive(name, LogicalType.timestamp(DeviceColumn.isInstant(t), LogicalType.TimeUnit.MICROS), rep) }
            else if (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 32) { kinds[c] = 'I' as char; schema.primitive(name, PhysicalType.INT32, rep) }
            else if (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 64) { kinds[c] = 'L' as char; schema.primitive(name, PhysicalType.INT64, rep) }
            else if (t instanceof ArrowType.FloatingPoint && ((ArrowType.FloatingPoint) t).precision == FloatingPointPrecision.SINGLE) { kinds[c] = 'F' as char; schema.primitive(name, PhysicalType.FLOAT, rep) }
            else if (t instanceof ArrowType.FloatingPoint) { kinds[c] = 'D' as char; schema.primitive(name, PhysicalType.DOUBLE, rep) }
            else if (t instanceof ArrowType.Utf8) { kinds[c] = 'S' as char; schema.primitive(name, LogicalType.string(), rep) }
            else throw new UnsupportedOperationException("Hardwood: can't write column '$name' of type $t yet")
        }
        def config = WriterConfig.builder().compression(compression(((options.compression ?: 'snappy') as String).toLowerCase()))
        if (options.rowGroupBytes != null) config = config.rowGroupBufferTargetBytes(((Number) options.rowGroupBytes).longValue())
        writer = ParquetFileWriter.create(OutputFile.of(file), schema.build(), HardwoodFormat.context, config.build())
        columns = writer.columnWriter()
    }

    private static Compression compression(String name) {
        switch (name) {
            case 'snappy': return Compression.snappy()
            case 'zstd': return Compression.zstd()
            case 'gzip': return Compression.gzip()
            case 'lz4_raw': return Compression.lz4Raw()
            case 'uncompressed': return Compression.uncompressed()
            default: throw new IllegalArgumentException("Hardwood: compression $name (snappy, zstd, gzip, lz4_raw, uncompressed)")
        }
    }

    void write(DeviceBatch batch) {
        int total = batch.rowCount
        // the selected rows, or null for all of them
        int[] picked = null
        int n = total
        if (batch.selection != null) {
            picked = new int[total]
            n = 0
            for (int r = 0; r < total; r++) if (batch.isSelected(r)) picked[n++] = r
        }
        if (n == 0) return
        final int count = n
        final int[] at = picked
        columns.writeBatch({ ColumnBatch b ->
            for (int c = 0; c < names.size(); c++) add(b, c, batch.vector(names[c]), at, count)
        } as Consumer<ColumnBatch>)
        rows += n
    }

    /** a column's rows as an array of its own: Hardwood keeps it until it has encoded it */
    private void add(ColumnBatch b, int c, FieldVector v, int[] at, int n) {
        Validity nulls = validity(v, at, n)
        if (!optional[c]) {
            if (nulls.hasNulls()) throw new IllegalArgumentException("a NULL in ${names[c]}, which is required to have a value")
            nulls = null
        }
        char kind = kinds[c]
        if (kind == ('S' as char)) {
            def s = (VarCharVector) v
            byte[][] values = new byte[n][]
            for (int i = 0; i < n; i++) {
                int r = at == null ? i : at[i]
                if (!s.isNull(r)) values[i] = s.get(r)
            }
            if (nulls == null) b.bytes(c, values) else b.bytes(c, values, nulls)
            return
        }
        ArrowBuf data = v.dataBuffer
        def from = MemorySegment.ofAddress(data.memoryAddress()).reinterpret(data.capacity())
        if (kind == ('I' as char)) {
            int[] values = new int[n]
            if (at == null) MemorySegment.copy(from, ValueLayout.JAVA_INT_UNALIGNED, 0L, values, 0, n)
            else for (int i = 0; i < n; i++) values[i] = from.get(ValueLayout.JAVA_INT_UNALIGNED, at[i] * 4L)
            if (nulls == null) b.ints(c, values) else b.ints(c, values, nulls)
        } else if (kind == ('L' as char)) {
            long[] values = new long[n]
            if (at == null) MemorySegment.copy(from, ValueLayout.JAVA_LONG_UNALIGNED, 0L, values, 0, n)
            else for (int i = 0; i < n; i++) values[i] = from.get(ValueLayout.JAVA_LONG_UNALIGNED, at[i] * 8L)
            if (nulls == null) b.longs(c, values) else b.longs(c, values, nulls)
        } else if (kind == ('F' as char)) {
            float[] values = new float[n]
            if (at == null) MemorySegment.copy(from, ValueLayout.JAVA_FLOAT_UNALIGNED, 0L, values, 0, n)
            else for (int i = 0; i < n; i++) values[i] = from.get(ValueLayout.JAVA_FLOAT_UNALIGNED, at[i] * 4L)
            if (nulls == null) b.floats(c, values) else b.floats(c, values, nulls)
        } else {
            double[] values = new double[n]
            if (at == null) MemorySegment.copy(from, ValueLayout.JAVA_DOUBLE_UNALIGNED, 0L, values, 0, n)
            else for (int i = 0; i < n; i++) values[i] = from.get(ValueLayout.JAVA_DOUBLE_UNALIGNED, at[i] * 8L)
            if (nulls == null) b.doubles(c, values) else b.doubles(c, values, nulls)
        }
    }

    /** which of the rows have a value: a bit set for each that has, as Arrow's bitmap has it */
    private static Validity validity(FieldVector v, int[] at, int n) {
        ArrowBuf bits = v.validityBuffer
        long[] words = new long[(n + 63) >> 6]
        boolean any = false
        for (int i = 0; i < n; i++) {
            int r = at == null ? i : at[i]
            if ((bits.getByte(r >> 3) >> (r & 7) & 1) != 0) words[i >> 6] |= 1L << (i & 63) else any = true
        }
        any ? Validity.of(words) : Validity.NO_NULLS
    }

    long getRows() { rows }

    void close() { writer.close() }
}
