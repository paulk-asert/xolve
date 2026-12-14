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
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch
import org.apache.orc.IntegerColumnStatistics
import org.apache.orc.OrcFile
import org.apache.orc.Reader
import org.apache.orc.RecordReader
import org.apache.orc.StripeInformation
import org.apache.orc.TypeDescription
import xolve.io.XolvePaths
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.ops.Operator
import xolve.ops.Scan

import java.nio.file.Path

/**
 * A scan of ORC files with ORC's own Java reader: it reads only the requested columns (ORC's include
 * list) and only the selected stripes (ORC's byte range), decodes into its VectorizedRowBatch, and
 * this copies each batch into Xolve's device-visible columns: one copy more than ParquetScan, which
 * decodes pages straight into them. Types: INT, FLOAT (ORC keeps floats as doubles in its vectors;
 * narrowing them back is exact), DOUBLE and STRING. Local files (ORC reads through Hadoop's
 * FileSystem; OpenDAL paths would need a Hadoop FileSystem adapter).
 */
@CompileStatic
class OrcScan implements Scan, xolve.ops.FilterableScan, xolve.ops.WholeNumberScan {
    static final Configuration CONF = new Configuration()
    /** -Dxolve.orc.sarg=false: no search arguments (to compare) */
    static volatile boolean pushdown = !'false'.equals(System.getProperty('xolve.orc.sarg'))
    /** rows ORC decoded and returned, for tests and demos */
    static final java.util.concurrent.atomic.AtomicLong rowsRead = new java.util.concurrent.atomic.AtomicLong()

    final List<Path> files
    final List<String> columns
    final int batchSize
    /** the stripes to read per file (by index); a file it doesn't name is read whole. Null: all */
    final Map<Path, List<Integer>> stripes
    private final BufferAllocator allocator
    private final TypeDescription schema
    private final Map<String, Field> fields = [:]
    /** for each output column: its index among the file's top-level fields */
    private final int[] fieldIndex
    private final boolean[] include
    private final Operator.Stats stats

    private DeviceBatch batch
    private VectorizedRowBatch orc
    private int fileIndex = -1
    private Reader reader
    private List<long[]> ranges = []
    private RecordReader rows
    private org.apache.hadoop.hive.ql.io.sarg.SearchArgument sarg

    OrcScan(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize = 64 * 1024,
            Map<Path, List<Integer>> stripes = null) {
        this.files = files
        this.batchSize = batchSize
        this.allocator = allocator
        this.stripes = stripes
        this.schema = open(files[0]).withCloseable { Reader r -> r.schema }
        List<String> names = schema.fieldNames
        this.columns = columns ?: names
        fieldIndex = new int[this.columns.size()]
        include = new boolean[schema.maximumId + 1]
        include[0] = true
        this.columns.eachWithIndex { String c, int k ->
            int i = names.indexOf(c)
            if (i < 0) throw new IllegalArgumentException("No column '$c' in ${files[0]}")
            fieldIndex[k] = i
            TypeDescription t = schema.children[i]
            fields[c] = arrowField(c, t)
            for (int id = t.id; id <= t.maximumId; id++) include[id] = true
        }
        stats = new Operator.Stats("OrcScan[${files.size()} file(s)]")
        stats.detail = "${this.columns.size()} col(s) by ORC's reader"
    }

    /**
     * A TIMESTAMP is read as the date and time that was written, whatever the writer's time zone and this
     * JVM's (ORC does that in UTC, where no hour is missing or comes twice). Dates and times from writers
     * that used the old hybrid calendar (Hive's) are converted, so they have the same year, month and day.
     */
    static Reader open(Path file) {
        if (!XolvePaths.isLocal(file)) throw new UnsupportedOperationException("ORC files must be local for now: $file")
        OrcFile.createReader(new org.apache.hadoop.fs.Path(file.toAbsolutePath().toUri()), OrcFile.readerOptions(CONF).useUTCTimestamp(true).convertToProlepticGregorian(true))
    }

    /** the stripes of a file: their sizes on disk */
    static long[] stripeBytes(Path file) {
        open(file).withCloseable { Reader r -> r.stripes.collect { StripeInformation s -> s.length } as long[] }
    }

    private static Field arrowField(String name, TypeDescription t) {
        switch (t.category) {
            case TypeDescription.Category.INT: return DeviceColumn.int32(name, true)
            case TypeDescription.Category.LONG:   // BIGINT: on the host, unless kernels compute with it (computeWith)
                return new Field(name, new FieldType(true, new ArrowType.Int(64, true), null), null)
            case TypeDescription.Category.DATE: return DeviceColumn.date32(name)
            case TypeDescription.Category.TIMESTAMP: return DeviceColumn.timestamp(name)   // not TIMESTAMP_INSTANT, which has a time zone
            case TypeDescription.Category.FLOAT: return DeviceColumn.float4(name, true)
            case TypeDescription.Category.DOUBLE: return DeviceColumn.float8(name, true)
            case TypeDescription.Category.STRING:
            case TypeDescription.Category.VARCHAR:
                return new Field(name, new FieldType(true, ArrowType.Utf8.INSTANCE, null), null)
            default:
                throw new UnsupportedOperationException("Column '$name' of ORC type $t not supported yet")
        }
    }

    /** the query's filter, as ORC's search argument: ORC skips stripes and row groups it rules out */
    void pushFilter(xolve.expr.Expr filter) {
        if (!pushdown) return
        Map<String, TypeDescription.Category> types = [:]
        schema.fieldNames.eachWithIndex { String n, int i -> types[n] = schema.children[i].category }
        sarg = OrcFilters.toSarg(filter, types)
        if (sarg != null) stats.detail += ", search argument ${sarg.expression}"
    }

    Map<String, Field> getOutputFields() { fields }

    Operator.Stats getStats() { stats }

    List<Operator> getChildren() { [] }

    int[] intRange(String column) {
        int k = columns.indexOf(column)
        if (k < 0 || schema.children[fieldIndex[k]].category != TypeDescription.Category.INT) return null
        int id = schema.children[fieldIndex[k]].id
        long lo = Long.MAX_VALUE, hi = Long.MIN_VALUE
        for (Path f : files) {
            def r = open(f)
            try {
                List<Integer> selected = stripes?.get(f)
                def perStripe = r.stripeStatistics
                for (int s = 0; s < perStripe.size(); s++) {
                    if (selected != null && !selected.contains(s)) continue
                    def st = perStripe[s].columnStatistics[id]
                    if (st.numberOfValues == 0) continue
                    if (!(st instanceof IntegerColumnStatistics)) return null
                    lo = Math.min(lo, ((IntegerColumnStatistics) st).minimum)
                    hi = Math.max(hi, ((IntegerColumnStatistics) st).maximum)
                }
            } finally {
                r.close()
            }
        }
        lo > hi ? null : [(int) lo, (int) hi] as int[]
    }

    void computeWith(Set<String> bigints) {
        bigints.each { String c -> if (xolve.expr.WholeNumbers.isBigint(fields[c])) fields[c] = DeviceColumn.int64(c) }
    }

    Double largest(String column) {
        int k = columns.indexOf(column)
        if (k < 0) return null
        int id = schema.children[fieldIndex[k]].id
        double most = 0d
        for (Path f : files) {
            def r = open(f)
            try {
                for (def stripe : r.stripeStatistics) {
                    def st = stripe.columnStatistics[id]
                    if (st.numberOfValues == 0) continue
                    if (!(st instanceof IntegerColumnStatistics)) return null
                    most = Math.max(most, Math.max(Math.abs((double) ((IntegerColumnStatistics) st).minimum), Math.abs((double) ((IntegerColumnStatistics) st).maximum)))
                }
            } finally {
                r.close()
            }
        }
        most
    }

    /** the next RecordReader: the next run of consecutive selected stripes, of this file or the next */
    private boolean advance() {
        while (true) {
            rows?.close()
            rows = null
            if (!ranges.isEmpty()) {
                long[] range = ranges.remove(0)
                def options = reader.options().include(include).range(range[0], range[1])
                if (sarg != null) options.searchArgument(sarg, schema.fieldNames as String[])
                rows = reader.rows(options)
                return true
            }
            reader?.close()
            reader = null
            if (++fileIndex >= files.size()) return false
            Path f = files[fileIndex]
            reader = open(f)
            List<StripeInformation> all = reader.stripes
            List<Integer> selected = stripes?.get(f) ?: (0..<all.size()).toList()
            ranges = []
            int i = 0
            while (i < selected.size()) {   // consecutive stripes in one range
                int j = i
                while (j + 1 < selected.size() && selected[j + 1] == selected[j] + 1) j++
                long start = all[selected[i]].offset
                long end = all[selected[j]].offset + all[selected[j]].length
                ranges << ([start, end - start] as long[])
                i = j + 1
            }
        }
    }

    xolve.memory.DeviceBatch next() {
        long t0 = System.nanoTime()
        try {
            if (batch == null) {
                batch = new DeviceBatch(batchSize)
                fields.each { String name, Field f ->
                    if (DeviceColumn.supports(f.type) || DeviceColumn.isInt64(f)) batch.addDevice(new DeviceColumn(allocator, f, batchSize))
                    else if (f.type instanceof ArrowType.Utf8) {
                        def v = (VarCharVector) f.createVector(allocator)
                        v.allocateNew(batchSize * 16L, batchSize)
                        batch.addVector(v)
                    } else {
                        def v = (org.apache.arrow.vector.BigIntVector) f.createVector(allocator)
                        v.allocateNew(batchSize)
                        batch.addVector(v)
                    }
                }
                orc = schema.createRowBatch(batchSize)
            }
            while (true) {
                if (rows == null && !advance()) return null
                if (rows.nextBatch(orc) && orc.size > 0) break
                rows.close()
                rows = null
            }
            int n = orc.size
            rowsRead.addAndGet(n)
            for (int k = 0; k < columns.size(); k++) copy(orc.cols[fieldIndex[k]], columns[k], n)
            batch.rowCount = n
            stats.batches++
            stats.rowsOut += n
            batch
        } finally {
            stats.nanos += System.nanoTime() - t0
        }
    }

    private void copy(ColumnVector cv, String name, int n) {
        boolean nulls = !cv.noNulls
        boolean repeating = cv.isRepeating
        DeviceColumn dc = batch.device(name)
        if (dc == null && batch.vector(name) instanceof org.apache.arrow.vector.BigIntVector) {
            def v = (org.apache.arrow.vector.BigIntVector) batch.vector(name)
            long[] l = ((LongColumnVector) cv).vector
            for (int i = 0; i < n; i++) {
                int r = repeating ? 0 : i
                if (nulls && cv.isNull[r]) v.setNull(i) else v.set(i, l[r])
            }
            v.valueCount = n
            return
        }
        if (dc == null) {
            def v = (VarCharVector) batch.vector(name)
            v.reset()
            def b = (BytesColumnVector) cv
            for (int i = 0; i < n; i++) {
                int r = repeating ? 0 : i
                if (nulls && cv.isNull[r]) v.setNull(i) else v.setSafe(i, b.vector[r], b.start[r], b.length[r])
            }
            v.valueCount = n
            return
        }
        if (dc.float) {
            double[] d = ((DoubleColumnVector) cv).vector
            for (int i = 0; i < n; i++) {
                int r = repeating ? 0 : i
                if (nulls && cv.isNull[r]) dc.setNull(i) else dc.setFloat(i, (float) d[r])
            }
        } else if (dc.double) {
            double[] d = ((DoubleColumnVector) cv).vector
            for (int i = 0; i < n; i++) {
                int r = repeating ? 0 : i
                if (nulls && cv.isNull[r]) dc.setNull(i) else dc.setDouble(i, d[r])
            }
        } else if (cv instanceof TimestampColumnVector) {
            def t = (TimestampColumnVector) cv
            for (int i = 0; i < n; i++) {
                int r = repeating ? 0 : i
                if (nulls && cv.isNull[r]) dc.setNull(i) else dc.setLong(i, micros(name, t.time[r], t.nanos[r]))
            }
        } else if (dc.kernelType == 'long') {        // BIGINT
            long[] l = ((LongColumnVector) cv).vector
            for (int i = 0; i < n; i++) {
                int r = repeating ? 0 : i
                if (nulls && cv.isNull[r]) dc.setNull(i) else dc.setLong(i, l[r])
            }
        } else {                                     // INT, and DATE's day count
            long[] l = ((LongColumnVector) cv).vector
            for (int i = 0; i < n; i++) {
                int r = repeating ? 0 : i
                if (nulls && cv.isNull[r]) dc.setNull(i) else dc.setInt(i, (int) l[r])
            }
        }
    }

    /** ORC's milliseconds, and nanoseconds within the second, as microseconds */
    private static long micros(String name, long millis, int nanos) {
        if (nanos % 1000 != 0) throw new UnsupportedOperationException("Column '$name' has a TIMESTAMP with $nanos nanoseconds: finer than the microseconds Xolve computes with")
        Math.addExact(Math.multiplyExact(Math.floorDiv(millis, 1000L), 1_000_000L), (long) nanos.intdiv(1000))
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
