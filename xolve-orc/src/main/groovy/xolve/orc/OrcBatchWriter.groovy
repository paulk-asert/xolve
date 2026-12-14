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
package xolve.orc

import groovy.transform.CompileStatic
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.DateDayVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.TimeStampMicroVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.hadoop.fs.RawLocalFileSystem
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector
import org.apache.hadoop.hive.ql.exec.vector.DateColumnVector
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch
import org.apache.orc.CompressionKind
import org.apache.orc.OrcFile
import org.apache.orc.TypeDescription
import org.apache.orc.Writer
import xolve.io.WriteFormat
import xolve.io.XolvePaths
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

import java.nio.file.Path

/**
 * Writes batches as ORC through ORC's Java library: the selected rows of each batch are copied,
 * column by column, into ORC's own vectorized batches. INT, BIGINT, FLOAT, DOUBLE, BOOLEAN,
 * DATE, TIMESTAMP and strings. Options: {@code compression} (zstd by default, as ORC 2's; zlib, snappy, lz4, none) and
 * {@code stripeBytes} (64 MB by default). ORC writes through Hadoop's FileSystem, so local files only.
 */
@CompileStatic
class OrcBatchWriter implements WriteFormat.BatchWriter {
    private final Writer writer
    private final VectorizedRowBatch orc
    private final List<String> names
    private long rows

    OrcBatchWriter(Path file, Map<String, Field> fields, Map<String, Object> options) {
        def unknown = options.keySet() - ['compression', 'stripeBytes']
        if (unknown) throw new IllegalArgumentException("ORC: unknown options $unknown (compression, stripeBytes)")
        if (!XolvePaths.isLocal(file)) throw new UnsupportedOperationException("ORC writes through Hadoop's FileSystem: local files only, not ${file.toUri()}")
        def schema = TypeDescription.createStruct()
        fields.each { String name, Field f -> schema.addField(name, typeOf(name, f.type)) }
        names = fields.keySet().toList()
        def kind = CompressionKind.valueOf(((options.compression ?: 'zstd') as String).toUpperCase())
        long stripe = options.stripeBytes == null ? 64L * 1024 * 1024 : ((Number) options.stripeBytes).longValue()
        // the raw local file system: no .crc side files next to the data
        def fs = new RawLocalFileSystem()
        fs.initialize(URI.create('file:///'), OrcScan.CONF)
        java.nio.file.Files.deleteIfExists(file)
        writer = OrcFile.createWriter(new org.apache.hadoop.fs.Path(file.toAbsolutePath().toUri()),
                OrcFile.writerOptions(OrcScan.CONF).fileSystem(fs).setSchema(schema)
                        .useUTCTimestamp(true).setProlepticGregorian(true).compress(kind).stripeSize(stripe))
        orc = schema.createRowBatch(8192)
        for (Object cv : orc.cols) {                        // today's calendar for every year, and no time zone
            if (cv instanceof DateColumnVector) cv.setUsingProlepticCalendar(true)
            else if (cv instanceof TimestampColumnVector) { cv.setUsingProlepticCalendar(true); cv.setIsUTC(true) }
        }
    }

    private static TypeDescription typeOf(String name, ArrowType t) {
        if (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 32) return TypeDescription.createInt()
        if (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 64) return TypeDescription.createLong()
        if (t instanceof ArrowType.FloatingPoint) {
            return ((ArrowType.FloatingPoint) t).precision == FloatingPointPrecision.SINGLE ? TypeDescription.createFloat() : TypeDescription.createDouble()
        }
        if (t instanceof ArrowType.Bool) return TypeDescription.createBoolean()
        if (t instanceof ArrowType.Utf8) return TypeDescription.createString()
        if (DeviceColumn.isDate32(t)) return TypeDescription.createDate()
        if (DeviceColumn.isTimestamp(t)) return TypeDescription.createTimestamp()
        throw new UnsupportedOperationException("ORC: can't write column '$name' of type $t")
    }

    void write(DeviceBatch batch) {
        List<Object> vs = new ArrayList<Object>(names.collect { (Object) batch.vector(it) })
        List<Object> cols = new ArrayList<Object>(Arrays.asList((Object[]) orc.cols))
        int n = vs.size()
        for (int r = 0; r < batch.rowCount; r++) {
            if (!batch.isSelected(r)) continue
            int o = orc.size++
            for (int c = 0; c < n; c++) set(cols.get(c), o, vs.get(c), r)
            if (orc.size == orc.maxSize) flush()
            rows++
        }
    }

    // instanceof tests rather than casts: see ParquetBatchWriter (casts from an interface compile to a
    // synchronized invokedynamic site that writers on several threads would queue on)
    private static void set(Object cv, int o, Object v, int r) {
        if (cv instanceof ColumnVector && v instanceof FieldVector && v.isNull(r)) {
            cv.noNulls = false
            cv.isNull[o] = true
            return
        }
        if (cv instanceof LongColumnVector) {
            cv.isNull[o] = false
            if (v instanceof IntVector) cv.vector[o] = v.get(r)
            else if (v instanceof BigIntVector) cv.vector[o] = v.get(r)
            else if (v instanceof BitVector) cv.vector[o] = v.get(r)
            else if (v instanceof DateDayVector) cv.vector[o] = v.get(r)
        } else if (cv instanceof DoubleColumnVector) {
            cv.isNull[o] = false
            if (v instanceof Float4Vector) cv.vector[o] = v.get(r)
            else if (v instanceof Float8Vector) cv.vector[o] = v.get(r)
        } else if (cv instanceof TimestampColumnVector && v instanceof TimeStampMicroVector) {
            cv.isNull[o] = false
            long micros = v.get(r)
            cv.time[o] = Math.floorDiv(micros, 1000L)
            cv.nanos[o] = (int) Math.floorMod(micros, 1_000_000L) * 1000
        } else if (cv instanceof BytesColumnVector && v instanceof VarCharVector) {
            cv.isNull[o] = false
            cv.setVal(o, v.get(r))
        }
    }

    private void flush() {
        writer.addRowBatch(orc)
        orc.reset()
    }

    long getRows() { rows }

    void close() {
        if (orc.size > 0) flush()
        writer.close()
    }
}
