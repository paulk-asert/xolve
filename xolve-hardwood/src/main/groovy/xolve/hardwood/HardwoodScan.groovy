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

import dev.hardwood.InputFile
import dev.hardwood.Validity
import dev.hardwood.metadata.LogicalType
import dev.hardwood.metadata.PhysicalType
import dev.hardwood.metadata.RepetitionType
import dev.hardwood.metadata.RowGroup
import dev.hardwood.reader.BinaryValues
import dev.hardwood.reader.ColumnReader
import dev.hardwood.reader.ColumnReaders
import dev.hardwood.reader.ParquetFileReader
import dev.hardwood.reader.RowGroupPredicate
import dev.hardwood.schema.ColumnProjection
import dev.hardwood.schema.ColumnSchema
import dev.hardwood.schema.FileSchema
import groovy.transform.CompileStatic
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.ops.Operator
import xolve.ops.Scan

import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout
import java.nio.file.Path

/**
 * A scan of Parquet files with Hardwood's column reader: it decodes the requested columns of the selected row groups
 * into Java arrays, a batch at a time, and this copies each array into Xolve's device-visible columns (one copy more
 * than ParquetScan, which decodes pages straight into them). Flat columns of INT, BIGINT, FLOAT, DOUBLE, DATE,
 * TIMESTAMP and STRING, in local files.
 */
@CompileStatic
class HardwoodScan implements Scan {
    final List<Path> files
    final List<String> columns
    final int batchSize
    /** the row groups to read per file (by index); a file it doesn't name is read whole. Null: all */
    final Map<Path, List<Integer>> groups
    private final BufferAllocator allocator
    private final Map<String, Field> fields = [:]
    private final Operator.Stats stats

    private DeviceBatch batch
    private int fileIndex = -1
    private ParquetFileReader reader
    private List<long[]> ranges = []
    private ColumnReaders rows

    HardwoodScan(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize = 64 * 1024, Map<Path, List<Integer>> groups = null) {
        this.files = files
        this.batchSize = batchSize
        this.allocator = allocator
        this.groups = groups
        FileSchema schema = open(files[0]).withCloseable { ParquetFileReader r -> r.fileSchema }
        this.columns = columns ?: schema.columns*.name()
        this.columns.each { String c ->
            ColumnSchema column
            try {
                column = schema.getColumn(c)
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("No column '$c' in ${files[0]}", e)
            }
            fields[c] = arrowField(c, column)
        }
        stats = new Operator.Stats("HardwoodScan[${files.size()} file(s)]")
        stats.detail = "${this.columns.size()} col(s) by Hardwood's column reader"
    }

    static ParquetFileReader open(Path file) { ParquetFileReader.open(InputFile.of(file), HardwoodFormat.context) }

    private static Field arrowField(String name, ColumnSchema c) {
        if (c.maxRepetitionLevel() > 0 || c.fieldPath().toString() != name) throw new UnsupportedOperationException("Column '$name' is nested: not supported yet")
        boolean nullable = c.repetitionType() != RepetitionType.REQUIRED
        def logical = c.logicalType()
        switch (c.type()) {
            case PhysicalType.INT32:
                if (logical instanceof LogicalType.DateType) return DeviceColumn.date32(name, nullable)
                if (logical == null || (logical instanceof LogicalType.IntType && ((LogicalType.IntType) logical).isSigned() && ((LogicalType.IntType) logical).bitWidth() == 32)) return DeviceColumn.int32(name, nullable)
                break
            case PhysicalType.INT64:
                if (logical instanceof LogicalType.TimestampType) {
                    def t = (LogicalType.TimestampType) logical
                    if (t.unit() != LogicalType.TimeUnit.MICROS) break
                    return t.isAdjustedToUTC() ? DeviceColumn.instant(name, nullable) : DeviceColumn.timestamp(name, nullable)
                }
                if (logical == null) return new Field(name, new FieldType(nullable, new ArrowType.Int(64, true), null), null)
                break
            case PhysicalType.FLOAT: return DeviceColumn.float4(name, nullable)
            case PhysicalType.DOUBLE: return DeviceColumn.float8(name, nullable)
            case PhysicalType.BYTE_ARRAY:
                if (logical instanceof LogicalType.StringType) return new Field(name, new FieldType(nullable, ArrowType.Utf8.INSTANCE, null), null)
                break
        }
        throw new UnsupportedOperationException("Column '$name' of Parquet type ${c.type()}${logical == null ? '' : " ($logical)"} not supported yet")
    }

    Map<String, Field> getOutputFields() { fields }

    Operator.Stats getStats() { stats }

    List<Operator> getChildren() { [] }

    /** not from Hardwood's statistics yet: a GROUP BY finds its keys' range as it goes */
    int[] intRange(String column) { null }

    /** the next reader: the next run of consecutive selected row groups, of this file or the next */
    private boolean advance() {
        while (true) {
            rows?.close()
            rows = null
            if (!ranges.isEmpty()) {
                long[] range = ranges.remove(0)
                def b = reader.buildColumnReaders(ColumnProjection.columns(columns as String[])).batchSize(batchSize)
                if (range != null) b = b.filter(RowGroupPredicate.byteRange(range[0], range[1]))
                rows = b.build()
                return true
            }
            reader?.close()
            reader = null
            if (++fileIndex >= files.size()) return false
            Path f = files[fileIndex]
            reader = open(f)
            List<Integer> selected = groups?.get(f)
            if (selected == null) {
                ranges = [(long[]) null]                 // all of it
                continue
            }
            List<RowGroup> all = reader.fileMetaData.rowGroups()
            // where each row group's bytes are: Hardwood takes those whose middle is in a range
            long[] from = new long[all.size()], to = new long[all.size()]
            all.eachWithIndex { RowGroup g, int i ->
                from[i] = g.columns().collect { it.chunkStartOffset() }.min()
                to[i] = g.columns().collect { it.chunkStartOffset() + it.metaData().totalCompressedSize() }.max()
            }
            ranges = []
            int i = 0
            while (i < selected.size()) {
                int j = i
                while (j + 1 < selected.size() && selected[j + 1] == selected[j] + 1) j++
                ranges << ([from[selected[i]], to[selected[j]]] as long[])
                i = j + 1
            }
        }
    }

    DeviceBatch next() {
        long t0 = System.nanoTime()
        try {
            if (batch == null) {
                batch = new DeviceBatch(batchSize)
                fields.each { String name, Field f ->
                    if (DeviceColumn.supports(f.type) || DeviceColumn.isTime(f.type)) batch.addDevice(new DeviceColumn(allocator, f, batchSize))
                    else {
                        FieldVector v = f.createVector(allocator)
                        if (v instanceof VarCharVector) ((VarCharVector) v).allocateNew(batchSize * 16L, batchSize) else ((BigIntVector) v).allocateNew(batchSize)
                        batch.addVector(v)
                    }
                }
            }
            while (true) {
                if (rows == null && !advance()) return null
                if (rows.nextBatch() && rows.recordCount > 0) break
                rows.close()
                rows = null
            }
            int n = rows.recordCount
            for (int k = 0; k < columns.size(); k++) copy(rows.getColumnReader(k), columns[k], n)
            batch.rowCount = n
            stats.batches++
            stats.rowsOut += n
            batch
        } finally {
            stats.nanos += System.nanoTime() - t0
        }
    }

    private void copy(ColumnReader r, String name, int n) {
        Validity validity = r.leafValidity
        FieldVector v = batch.vector(name)
        if (v instanceof VarCharVector) {
            def s = (VarCharVector) v
            s.reset()
            BinaryValues b = r.binaryValues
            boolean nulls = validity.hasNulls()
            for (int i = 0; i < n; i++) {
                if (nulls && validity.isNull(i)) s.setNull(i) else s.setSafe(i, b.buffer(i), b.start(i), b.length(i))
            }
            s.valueCount = n
            return
        }
        ArrowBuf data = v.dataBuffer
        def to = MemorySegment.ofAddress(data.memoryAddress()).reinterpret(data.capacity())
        def type = r.columnSchema.type()
        if (type == PhysicalType.INT32) MemorySegment.copy(r.ints, 0, to, ValueLayout.JAVA_INT_UNALIGNED, 0L, n)
        else if (type == PhysicalType.INT64) MemorySegment.copy(r.longs, 0, to, ValueLayout.JAVA_LONG_UNALIGNED, 0L, n)
        else if (type == PhysicalType.FLOAT) MemorySegment.copy(r.floats, 0, to, ValueLayout.JAVA_FLOAT_UNALIGNED, 0L, n)
        else MemorySegment.copy(r.doubles, 0, to, ValueLayout.JAVA_DOUBLE_UNALIGNED, 0L, n)
        // both bitmaps have a bit set for a value that is there, the first row in a byte's lowest bit
        ArrowBuf bits = v.validityBuffer
        int bytes = (n + 7) >> 3
        if (!validity.hasNulls()) {
            bits.setOne(0, bytes)
        } else {
            long[] words = validity.words()
            for (int at = 0; at < bytes; at++) bits.setByte(at, (int) ((words[at >> 3] >>> ((at & 7) << 3)) & 0xFF))
        }
        v.valueCount = n
    }

    void close() {
        rows?.close()
        rows = null
        reader?.close()
        reader = null
        batch?.close()
        batch = null
    }
}
