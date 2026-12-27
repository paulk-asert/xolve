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
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarBinaryVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.hadoop.conf.Configuration
import org.apache.parquet.column.ParquetProperties
import org.apache.parquet.conf.ParquetConfiguration
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.hadoop.CodecFactory
import org.apache.parquet.hadoop.ParquetFileWriter
import org.apache.parquet.hadoop.ParquetWriter
import org.apache.parquet.hadoop.api.WriteSupport
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.io.OutputFile
import org.apache.parquet.io.PositionOutputStream
import org.apache.parquet.io.api.Binary
import org.apache.parquet.io.api.RecordConsumer
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Type
import org.apache.parquet.schema.Types
import xolve.memory.DeviceBatch

import java.nio.file.Files
import java.nio.file.Path

/**
 * Writes batches as Parquet through parquet-java, without Hadoop's file system: values go from the
 * Arrow vectors straight to Parquet's column writers (no record objects), selected rows only.
 * INT, BIGINT, FLOAT, DOUBLE, BOOLEAN, DATE, TIMESTAMP, strings, and vectors (an embedding per row: a FIXED_LEN_BYTE_ARRAY
 * of dim × 4 bytes, little-endian floats, as the scan reads them); a nullable column becomes an
 * optional field.
 * Options: {@code compression} (snappy by default; zstd, gzip, lz4_raw, uncompressed) and
 * {@code rowGroupBytes} (128 MB by default). For a table format: {@code fieldIds}, a map from column names to the ids
 * the file's schema gives them, and {@code required}, the columns that may have no NULL (a row with one is refused).
 * Whoever has many files open on one thread gives each the same {@link SharedCodecs}, as {@code codecs}.
 */
@CompileStatic
class ParquetBatchWriter implements WriteFormat.BatchWriter {
    private final ParquetWriter<Integer> writer
    private final BatchWriteSupport support
    private long rows

    ParquetBatchWriter(Path file, Map<String, Field> fields, Map<String, Object> options) {
        def unknown = options.keySet() - ['compression', 'rowGroupBytes', 'dictionary', 'fieldIds', 'required', 'codecs']
        if (unknown) throw new IllegalArgumentException("Parquet: unknown options $unknown (compression, rowGroupBytes, dictionary, fieldIds, required)")
        def codec = CompressionCodecName.valueOf(((options.compression ?: 'snappy') as String).toUpperCase())
        long rowGroup = options.rowGroupBytes == null ? 128L * 1024 * 1024 : ((Number) options.rowGroupBytes).longValue()
        def required = ((Collection<String>) options.required ?: []) as Set<String>
        support = new BatchWriteSupport(schemaOf(fields, (Map<String, Integer>) options.fieldIds ?: [:], required), fields.keySet().toList())
        support.required = fields.keySet().collect { it in required } as boolean[]
        def out = XolvePaths.isLocal(file) ? (OutputFile) new LocalOutputFile(file) : new PathOutputFile(file)
        def builder = new Builder(out, support)
                .withConf(new PlainParquetConfiguration())
                .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                .withCompressionCodec(codec)
                .withRowGroupSize(rowGroup)
                .withDictionaryEncoding(options.dictionary == null || options.dictionary as boolean)
        if (options.codecs != null) builder = builder.withCodecFactory((SharedCodecs) options.codecs)
        writer = builder.build()
    }

    static MessageType schemaOf(Map<String, Field> fields, Map<String, Integer> ids = [:], Set<String> required = [] as Set) {
        def b = Types.buildMessage()
        fields.each { String name, Field f ->
            def rep = f.nullable && !(name in required) ? Type.Repetition.OPTIONAL : Type.Repetition.REQUIRED
            def t = f.type
            Integer id = ids[name]
            def add = { Types.PrimitiveBuilder<PrimitiveType> p -> b.addField(id == null ? p.named(name) : p.id(id).named(name)) }
            if (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 32) add(Types.primitive(PrimitiveType.PrimitiveTypeName.INT32, rep))
            else if (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 64) add(Types.primitive(PrimitiveType.PrimitiveTypeName.INT64, rep))
            else if (t instanceof ArrowType.FloatingPoint && ((ArrowType.FloatingPoint) t).precision == FloatingPointPrecision.SINGLE) add(Types.primitive(PrimitiveType.PrimitiveTypeName.FLOAT, rep))
            else if (t instanceof ArrowType.FloatingPoint && ((ArrowType.FloatingPoint) t).precision == FloatingPointPrecision.DOUBLE) add(Types.primitive(PrimitiveType.PrimitiveTypeName.DOUBLE, rep))
            else if (xolve.memory.DeviceColumn.isDate32(t)) add(Types.primitive(PrimitiveType.PrimitiveTypeName.INT32, rep).as(LogicalTypeAnnotation.dateType()))
            else if (xolve.memory.DeviceColumn.isTime(t)) add(Types.primitive(PrimitiveType.PrimitiveTypeName.INT64, rep)
                    .as(LogicalTypeAnnotation.timestampType(xolve.memory.DeviceColumn.isInstant(t), LogicalTypeAnnotation.TimeUnit.MICROS)))
            else if (t instanceof ArrowType.Bool) add(Types.primitive(PrimitiveType.PrimitiveTypeName.BOOLEAN, rep))
            else if (t instanceof ArrowType.Utf8) add(Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, rep).as(LogicalTypeAnnotation.stringType()))
            else if (t instanceof ArrowType.Binary) add(Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, rep))   // sketches: Pinot's BYTES
            else if (xolve.memory.DeviceColumn.isVector(f)) {
                add(Types.primitive(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, rep)
                        .length(xolve.memory.DeviceColumn.dimension(f) * 4))
            }
            else throw new UnsupportedOperationException("Parquet: can't write column '$name' of type $t")
        }
        b.named('xolve')
    }

    void write(DeviceBatch batch) {
        support.bind(batch)
        for (int r = 0; r < batch.rowCount; r++) {
            if (!batch.isSelected(r)) continue
            writer.write(r)
            rows++
        }
    }

    /** the batch's rows given, the first {@code count} of {@code rows}, whether selected or not */
    void write(DeviceBatch batch, int[] rows, int count) {
        support.bind(batch)
        for (int i = 0; i < count; i++) writer.write(rows[i])
        this.rows += count
    }

    long getRows() { rows }

    void close() { writer.close() }

    /** a record is a row index into the batch the support is bound to */
    @CompileStatic
    static class BatchWriteSupport extends WriteSupport<Integer> {
        final MessageType schema
        final List<String> names
        private RecordConsumer consumer
        private FieldVector[] vectors
        private int[] kinds

        private List<Object> vectorList
        /** by column: whether a NULL is refused */
        boolean[] required

        BatchWriteSupport(MessageType schema, List<String> names) { this.schema = schema; this.names = names }

        WriteContext init(Configuration conf) { new WriteContext(schema, [:]) }

        WriteContext init(ParquetConfiguration conf) { new WriteContext(schema, [:]) }

        void prepareForWrite(RecordConsumer consumer) { this.consumer = consumer }

        void bind(DeviceBatch batch) {
            vectors = new FieldVector[names.size()]
            kinds = new int[names.size()]
            for (int c = 0; c < names.size(); c++) {
                def v = batch.vector(names[c])
                vectors[c] = v
                kinds[c] = v instanceof IntVector ? 0 : v instanceof BigIntVector ? 1 : v instanceof Float4Vector ? 2 :
                        v instanceof Float8Vector ? 3 : v instanceof BitVector ? 4 : v instanceof VarCharVector ? 5 :
                        v instanceof VarBinaryVector ? 6 : v instanceof org.apache.arrow.vector.complex.FixedSizeListVector ? 7 :
                        v instanceof org.apache.arrow.vector.DateDayVector ? 8 : v instanceof org.apache.arrow.vector.TimeStampVector ? 9 : -1
                if (kinds[c] < 0) throw new UnsupportedOperationException("Parquet: can't write column '${names[c]}' (${v.class.simpleName})")
            }
            vectorList = new ArrayList<Object>(Arrays.asList(vectors))
        }

        void write(Integer record) {
            final int r = record.intValue()
            // instanceof tests, not casts: under @CompileStatic a cast from an interface compiles to an
            // invokedynamic whose cache is synchronized, and with several vector classes through one
            // site every value would take that lock (writers on several threads queue on it); after an
            // instanceof test, flow typing needs no cast at all
            final RecordConsumer out = consumer
            final List<Object> vs = vectorList
            final List<String> ns = names
            final int n = vs.size()
            out.startMessage()
            for (int c = 0; c < n; c++) {
                Object v = vs.get(c)
                if (required != null && required[c] && ((FieldVector) vectors[c]).isNull(r)) {
                    throw new IllegalArgumentException("a NULL in ${ns.get(c)}, which the table requires to have a value")
                }
                if (v instanceof IntVector) {
                    if (v.isNull(r)) continue
                    out.startField(ns.get(c), c); out.addInteger(v.get(r))
                } else if (v instanceof Float4Vector) {
                    if (v.isNull(r)) continue
                    out.startField(ns.get(c), c); out.addFloat(v.get(r))
                } else if (v instanceof Float8Vector) {
                    if (v.isNull(r)) continue
                    out.startField(ns.get(c), c); out.addDouble(v.get(r))
                } else if (v instanceof BigIntVector) {
                    if (v.isNull(r)) continue
                    out.startField(ns.get(c), c); out.addLong(v.get(r))
                } else if (v instanceof org.apache.arrow.vector.DateDayVector) {
                    if (v.isNull(r)) continue
                    out.startField(ns.get(c), c); out.addInteger(v.get(r))
                } else if (v instanceof org.apache.arrow.vector.TimeStampVector) {
                    if (v.isNull(r)) continue
                    out.startField(ns.get(c), c); out.addLong(v.get(r))
                } else if (v instanceof BitVector) {
                    if (v.isNull(r)) continue
                    out.startField(ns.get(c), c); out.addBoolean(v.get(r) != 0)
                } else if (v instanceof VarCharVector) {
                    if (v.isNull(r)) continue
                    out.startField(ns.get(c), c); out.addBinary(Binary.fromConstantByteArray(v.get(r)))
                } else if (v instanceof VarBinaryVector) {
                    if (v.isNull(r)) continue
                    out.startField(ns.get(c), c); out.addBinary(Binary.fromConstantByteArray(v.get(r)))
                } else if (v instanceof org.apache.arrow.vector.complex.FixedSizeListVector) {
                    if (v.isNull(r)) continue
                    // the row's floats as Arrow holds them: little-endian, as Parquet's FIXED_LEN_BYTE_ARRAY embedding
                    int len = v.listSize * 4
                    byte[] bytes = new byte[len]
                    v.dataVector.dataBuffer.getBytes((long) r * len, bytes)
                    out.startField(ns.get(c), c); out.addBinary(Binary.fromConstantByteArray(bytes))
                }
                out.endField(ns.get(c), c)
            }
            out.endMessage()
        }
    }

    @CompileStatic
    static class Builder extends ParquetWriter.Builder<Integer, Builder> {
        private final BatchWriteSupport support

        Builder(OutputFile out, BatchWriteSupport support) { super(out); this.support = support }

        protected Builder self() { this }

        protected WriteSupport<Integer> getWriteSupport(Configuration conf) { support }

        protected WriteSupport<Integer> getWriteSupport(ParquetConfiguration conf) { support }
    }

    /**
     * Compressors for the files one thread has open. Each has a buffer of a page, a megabyte, which a file needs only while
     * one of its pages is compressed: with a file for each of a table's partitions, one each would be most of the heap.
     */
    @CompileStatic
    static class SharedCodecs extends CodecFactory implements Closeable {
        SharedCodecs() { super(new PlainParquetConfiguration(), ParquetProperties.DEFAULT_PAGE_SIZE) }

        /** what each file does as it closes: the others still need them */
        void release() { }

        void close() { super.release() }
    }

    /** a buffered stream whose buffer is as big as what has been written so far, up to a limit: again for very many files */
    @CompileStatic
    static class GrowingBuffer extends OutputStream {
        private final OutputStream out
        private final int most
        private byte[] buffer = new byte[1024]
        private int count

        GrowingBuffer(OutputStream out, int most) { this.out = out; this.most = most }

        private void room(int len) {
            if (count + len > most) drain()
            if (count + len > buffer.length) buffer = Arrays.copyOf(buffer, Math.min(most, Math.max(buffer.length * 2, count + len)))
        }

        private void drain() {
            if (count > 0) out.write(buffer, 0, count)
            count = 0
        }

        void write(int b) {
            room(1)
            buffer[count++] = (byte) b
        }

        void write(byte[] b, int off, int len) {
            if (len >= most) {
                drain()
                out.write(b, off, len)
                return
            }
            room(len)
            System.arraycopy(b, off, buffer, count, len)
            count += len
        }

        void flush() {
            drain()
            out.flush()
        }

        void close() {
            try { drain() } finally { out.close() }
        }
    }

    /** an OutputFile over Files.newOutputStream: an object store's path (see XolvePaths) as well as a local one */
    @CompileStatic
    static class PathOutputFile implements OutputFile {
        final Path file

        PathOutputFile(Path file) { this.file = file }

        PositionOutputStream create(long blockSizeHint) { createOrOverwrite(blockSizeHint) }

        PositionOutputStream createOrOverwrite(long blockSizeHint) {
            def out = new GrowingBuffer(Files.newOutputStream(file), 1 << 20)
            new PositionOutputStream() {
                long pos
                long getPos() { pos }
                void write(int b) { out.write(b); pos++ }
                void write(byte[] b, int off, int len) { out.write(b, off, len); pos += len }
                void flush() { out.flush() }
                void close() { out.close() }
            }
        }

        boolean supportsBlockSize() { false }

        long defaultBlockSize() { 0 }

        String getPath() { file.toUri().toString() }
    }
}
