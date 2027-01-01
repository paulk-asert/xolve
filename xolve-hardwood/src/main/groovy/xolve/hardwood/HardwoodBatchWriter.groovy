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

import dev.hardwood.AbstractOutputFile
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
import xolve.io.ParquetBatchWriter
import xolve.io.WriteFormat
import xolve.io.XolvePaths
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.util.function.Consumer

/**
 * Writes batches as Parquet with Hardwood's column writer: each column of a batch goes over as one array (its selected
 * rows), and Hardwood cuts the pages and row groups and encodes the columns. INT, BIGINT, FLOAT, DOUBLE, DATE,
 * TIMESTAMP and strings. Options: {@code compression} (snappy by default; zstd, gzip, lz4_raw, uncompressed) and
 * {@code rowGroupBytes}; and for a table format, {@code fieldIds} and {@code required}, as ParquetBatchWriter has them.
 * A file on an object store (a path of another file system than the local one) is written as a stream.
 */
@CompileStatic
class HardwoodBatchWriter implements WriteFormat.RowWriter {
    private final ParquetFileWriter writer
    private final ColumnWriter columns
    private final List<String> names
    /** by column: I(nt), L(ong), F(loat), D(ouble) or S(tring) */
    private final char[] kinds
    /** by column: whether it may have NULLs (a required column is given no mask, and a NULL in one is refused) */
    private final boolean[] optional
    private long rows

    HardwoodBatchWriter(Path file, Map<String, Field> fields, Map<String, Object> options) {
        def unknown = options.keySet() - OPTIONS
        if (unknown) throw new IllegalArgumentException("Hardwood: unknown options $unknown ($OPTIONS)")
        Map<String, Integer> ids = (Map<String, Integer>) options.fieldIds ?: [:]
        def required = ((Collection<String>) options.required ?: []) as Set<String>
        names = fields.keySet().toList()
        kinds = new char[names.size()]
        optional = new boolean[names.size()]
        def schema = FileSchema.builder('xolve')
        fields.eachWithIndex { String name, Field f, int c ->
            optional[c] = f.nullable && !(name in required)
            def rep = optional[c] ? RepetitionType.OPTIONAL : RepetitionType.REQUIRED
            def t = f.type
            Integer id = ids[name]
            def plain = { FileSchema.PrimitiveBuilder p -> if (id != null) p.fieldId(id) } as Consumer<FileSchema.PrimitiveBuilder>
            def annotated = { FileSchema.AnnotatedPrimitiveBuilder p -> if (id != null) p.fieldId(id) } as Consumer<FileSchema.AnnotatedPrimitiveBuilder>
            if (DeviceColumn.isDate32(t)) { kinds[c] = 'I' as char; schema.primitive(name, LogicalType.date(), rep, annotated) }
            else if (DeviceColumn.isTime(t)) { kinds[c] = 'L' as char; schema.primitive(name, LogicalType.timestamp(DeviceColumn.isInstant(t), LogicalType.TimeUnit.MICROS), rep, annotated) }
            else if (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 32) { kinds[c] = 'I' as char; schema.primitive(name, PhysicalType.INT32, rep, plain) }
            else if (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 64) { kinds[c] = 'L' as char; schema.primitive(name, PhysicalType.INT64, rep, plain) }
            else if (t instanceof ArrowType.FloatingPoint && ((ArrowType.FloatingPoint) t).precision == FloatingPointPrecision.SINGLE) { kinds[c] = 'F' as char; schema.primitive(name, PhysicalType.FLOAT, rep, plain) }
            else if (t instanceof ArrowType.FloatingPoint) { kinds[c] = 'D' as char; schema.primitive(name, PhysicalType.DOUBLE, rep, plain) }
            else if (t instanceof ArrowType.Utf8) { kinds[c] = 'S' as char; schema.primitive(name, LogicalType.string(), rep, annotated) }
            else throw new UnsupportedOperationException("Hardwood: can't write column '$name' of type $t yet")
        }
        def config = WriterConfig.builder().compression(compression(((options.compression ?: 'snappy') as String).toLowerCase()))
        if (options.rowGroupBytes != null) config = config.rowGroupBufferTargetBytes(((Number) options.rowGroupBytes).longValue())
        def out = XolvePaths.isLocal(file) ? OutputFile.of(file) : new Streamed(file)
        writer = ParquetFileWriter.create(out, schema.build(), HardwoodFormat.context, config.build())
        columns = writer.columnWriter()
    }

    static final Set<String> OPTIONS = ['compression', 'rowGroupBytes', 'fieldIds', 'required', 'codecs'] as Set

    /** whether these columns and options are ones this writes: else it is parquet-java's to write */
    static boolean writes(Map<String, Field> fields, Map<String, Object> options) {
        if (!OPTIONS.containsAll(options.keySet())) return false
        if (!(((options.compression ?: 'snappy') as String).toLowerCase() in ['snappy', 'zstd', 'gzip', 'lz4_raw', 'uncompressed'])) return false
        fields.values().every { Field f ->
            def t = f.type
            DeviceColumn.isDate32(t) || DeviceColumn.isTime(t) || t instanceof ArrowType.Utf8 || t instanceof ArrowType.FloatingPoint ||
                    (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth in [32, 64] && ((ArrowType.Int) t).isSigned)
        }
    }

    /** an object store's file: the bytes as they come, to the stream its path gives */
    @CompileStatic
    private static class Streamed extends AbstractOutputFile {
        private final Path file
        private OutputStream out

        Streamed(Path file) { super(file.toUri().toString()); this.file = file }

        protected void doCreate() { out = new ParquetBatchWriter.GrowingBuffer(Files.newOutputStream(file), 1 << 20) }

        protected void doWrite(ByteBuffer bytes) {
            if (bytes.hasArray()) {
                out.write(bytes.array(), bytes.arrayOffset() + bytes.position(), bytes.remaining())
                bytes.position(bytes.limit())
            } else {
                byte[] copy = new byte[bytes.remaining()]
                bytes.get(copy)
                out.write(copy)
            }
        }

        protected void doClose() { out?.close() }

        protected void doDiscard() {
            try { out?.close() } finally { Files.deleteIfExists(file) }
        }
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
        write(batch, picked, n)
    }

    void write(DeviceBatch batch, int[] at, int count) {
        if (count == 0) return
        int n = count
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
