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
package xolve.fluss

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVectorHelper
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.TimeStampMicroVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.fluss.client.Connection
import org.apache.fluss.client.admin.OffsetSpec
import org.apache.fluss.client.table.Table
import org.apache.fluss.client.table.scanner.log.LogScannerImpl
import org.apache.fluss.metadata.LogFormat
import org.apache.fluss.metadata.TableBucket
import org.apache.fluss.metadata.TableInfo
import org.apache.fluss.metadata.TablePath
import org.apache.fluss.record.ArrowBatchData
import org.apache.fluss.types.DataField
import org.apache.fluss.types.DataTypeRoot
import xolve.Query
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.ops.Operator

import java.time.Duration

/**
 * Apache Fluss log tables read by Xolve. Fluss stores a log table's records as Arrow record
 * batches, and its log scanner can hand them over as batches of plain Arrow vectors (Xolve's own
 * Arrow classes, not a shaded copy), so no row is decoded on the way: numeric columns are copied a
 * range at a time into Xolve's device columns, strings value by value into Arrow vectors.
 * <pre>
 *   def sales = new XolveFluss(connection, TablePath.of('shop', 'sales'))
 *   sales.query().filter('price &gt; 20').aggregate(['region'], ...).execute()
 * </pre>
 * A query reads a bounded snapshot: each bucket from its earliest offset up to the latest offset
 * when the query starts. Records appended while it runs are left for the next query.
 * <p>
 * Refused, with the reason: primary-key tables (their changelog is a CDC stream, and their state
 * lives in RocksDB, not Arrow), tables whose log format isn't ARROW, and partitioned tables (not
 * yet). Columns of types Xolve can't take yet are left out of the query's columns: it takes INT,
 * BIGINT, FLOAT, DOUBLE, STRING, DATE and TIMESTAMP (not TIMESTAMP_LTZ, which has a time zone).
 * Fluss's Arrow batch scan reads every column; it has no projection.
 */
@CompileStatic
class XolveFluss {
    final Connection connection
    final TablePath path
    final TableInfo info

    XolveFluss(Connection connection, TablePath path) {
        this.connection = connection
        this.path = path
        this.info = connection.admin.getTableInfo(path).get()
        String why = refusal(info)
        if (why) throw new UnsupportedOperationException("Xolve can't read Fluss table $path: $why")
    }

    static String refusal(TableInfo info) {
        if (info.hasPrimaryKey()) return 'it has a primary key: its log is a changelog (CDC), and its state lives in RocksDB, not Arrow'
        if (info.tableConfig.logFormat != LogFormat.ARROW) return "its log format is ${info.tableConfig.logFormat}, not ARROW"
        if (info.partitioned) return 'it is partitioned, which this reader doesn\'t handle yet'
        null
    }

    /** the columns Xolve takes, as Arrow fields (the vectors Fluss's Arrow batches have) */
    List<Field> fields() {
        info.rowType.fields.findResults { DataField f -> arrowField(f) } as List<Field>
    }

    /** the columns left out, with their Fluss types */
    List<String> skipped() {
        info.rowType.fields.findAll { DataField f -> arrowField(f) == null }.collect { DataField f -> "${f.name} ${f.type}".toString() }
    }

    private static Field arrowField(DataField f) {
        ArrowType t
        switch (f.type.typeRoot) {
            case DataTypeRoot.INTEGER: t = new ArrowType.Int(32, true); break
            case DataTypeRoot.BIGINT: t = new ArrowType.Int(64, true); break
            case DataTypeRoot.FLOAT: t = new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE); break
            case DataTypeRoot.DOUBLE: t = new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE); break
            case DataTypeRoot.STRING: t = ArrowType.Utf8.INSTANCE; break
            case DataTypeRoot.DATE: return DeviceColumn.date32(f.name, f.type.nullable)
            case DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE: return DeviceColumn.timestamp(f.name, f.type.nullable)
            default: return null
        }
        new Field(f.name, new FieldType(f.type.nullable, t, null), null)
    }

    /** a query over a bounded snapshot of the table, taken now; a Query runs once, so call this per query */
    Query query() { Query.from(scan()) }

    FlussScan scan(int batchSize = 65536) { new FlussScan(this, batchSize) }

    /**
     * The table's records as Xolve batches. On creation it reads each bucket's latest offset; it then
     * polls until every bucket has been read up to it. Fluss's Arrow batches can be small (a writer
     * that sends often, or Fluss's dynamic batch sizing while throughput is low), so their rows are
     * gathered into Xolve batches of up to {@code batchSize}: numeric values a buffer range at a
     * time, strings and null bits value by value, and no row decoded.
     */
    @CompileStatic
    static class FlussScan implements Operator {
        final XolveFluss table
        final Map<String, Field> fields
        final Map<Integer, Long> ends
        final int batchSize
        private final BufferAllocator allocator = new RootAllocator()
        private final Stats stats = new Stats('FlussScan')
        private final Deque<DeviceBatch> ready = new ArrayDeque<>()
        private final Set<Integer> pending = new HashSet<>()
        private final Map<Integer, Long> reached = [:]           // per bucket, the offset read up to
        private Table flussTable
        private LogScannerImpl scanner
        private DeviceBatch current                               // valid until the next call, as a scan's batch is
        private DeviceBatch filling                               // being filled from Fluss's batches
        private int filled
        long pollNanos, copyNanos, flussBatches

        FlussScan(XolveFluss table, int batchSize = 65536) {
            this.table = table
            this.batchSize = (batchSize + 7) & ~7                 // device columns hold a multiple of 8 rows
            this.fields = table.fields().collectEntries { Field f -> [f.name, f] } as Map<String, Field>
            List<Integer> buckets = (0..<table.info.numBuckets).toList()
            def admin = table.connection.admin
            this.ends = admin.listOffsets(table.path, buckets, new OffsetSpec.LatestSpec()).all().get()
            Map<Integer, Long> starts = admin.listOffsets(table.path, buckets, new OffsetSpec.EarliestSpec()).all().get()
            buckets.each { int b -> if (ends[b] > starts[b]) pending << b }
            long rows = buckets.sum { int b -> ends[b] - starts[b] } as long
            stats.detail = "${table.path}, ${pending.size()} of ${buckets.size()} bucket(s), $rows record(s) up to the latest offsets" +
                    (table.skipped() ? "; columns left out: ${table.skipped().join(', ')}" : '')
        }

        Map<String, Field> getOutputFields() { fields }

        Stats getStats() { stats }

        List<Operator> getChildren() { [] }

        DeviceBatch next() {
            current?.close()
            current = null
            while (ready.isEmpty() && !pending.isEmpty()) poll()
            if (ready.isEmpty() && filled > 0) finish()          // the last, partly filled batch
            current = ready.poll()
            if (current != null) {
                stats.batches++
                stats.rowsOut += current.rowCount
            }
            current
        }

        private void poll() {
            if (scanner == null) {
                flussTable = table.connection.getTable(table.path)
                scanner = (LogScannerImpl) flussTable.newScan().createLogScanner()
                pending.each { int b -> scanner.subscribeFromBeginning(b) }
            }
            long t0 = System.nanoTime()
            def records = scanner.pollRecordBatch(Duration.ofSeconds(30))
            pollNanos += System.nanoTime() - t0
            try {
                for (TableBucket tb : records.buckets()) {
                    int bucket = tb.bucket
                    long end = ends[bucket]
                    for (ArrowBatchData data : records.records(tb)) {
                        long base = data.baseLogOffset
                        advance(bucket, base + data.recordCount)
                        if (base >= end) continue                 // appended after the query started
                        flussBatches++
                        int n = (int) Math.min((long) data.recordCount, end - base)
                        long c0 = System.nanoTime()
                        gather(data.vectorSchemaRoot, n)
                        copyNanos += System.nanoTime() - c0
                    }
                }
                // a bucket is done when its batches, or Fluss's progress for it, reach its end offset: a
                // poll can report the progress without the bucket's batches, or the batches without it
                for (int bucket : new ArrayList<Integer>(pending)) {
                    Long consumed = records.consumedUpToOffset(new TableBucket(table.info.tableId, bucket))
                    if (consumed != null) advance(bucket, consumed)
                    if ((reached[bucket] ?: 0L) >= ends[bucket]) {
                        pending.remove(bucket)
                        scanner.unsubscribe(bucket)
                    }
                }
                if (records.isEmpty() && !pending.isEmpty()) {
                    throw new IllegalStateException("no records from Fluss for 30 s; bucket(s) ${pending.sort()} not read up to " +
                            "${pending.sort().collect { int b -> "${reached[b] ?: 0}/${ends[b]}" }.join(', ')}")
                }
            } finally {
                records.close()                                   // the Arrow memory Fluss allocated
            }
        }

        private void advance(int bucket, long offset) {
            if (offset > (reached[bucket] ?: 0L)) reached[bucket] = offset
        }

        /** the first n rows of a Fluss batch into the batch being filled, starting new ones as they fill */
        private void gather(VectorSchemaRoot root, int n) {
            int from = 0
            while (from < n) {
                if (filling == null) start()
                int k = Math.min(n - from, batchSize - filled)
                for (Field f : fields.values()) {
                    FieldVector src = root.getVector(f.name)
                    DeviceColumn col = filling.device(f.name)
                    if (col != null) {
                        if (DeviceColumn.isTimestamp(f.type) && !(src instanceof TimeStampMicroVector)) {
                            times(f.name, src, from, col, k)
                            continue
                        }
                        long width = DeviceColumn.isFloat8(f.type) || DeviceColumn.isTimestamp(f.type) ? 8L : 4L
                        col.vector.dataBuffer.setBytes(filled * width, src.dataBuffer, from * width, k * width)
                        def bits = col.vector.validityBuffer
                        for (int i = 0; i < k; i++) BitVectorHelper.setValidityBit(bits, filled + i, src.isNull(from + i) ? 0 : 1)
                    } else {
                        def dest = filling.vector(f.name)
                        for (int i = 0; i < k; i++) dest.copyFromSafe(from + i, filled + i, src)
                    }
                }
                filled += k
                from += k
                if (filled == batchSize) finish()
            }
        }

        /** Fluss keeps a TIMESTAMP(p) in the coarsest unit that holds p digits: here as microseconds */
        private void times(String name, FieldVector src, int from, DeviceColumn col, int k) {
            def unit = ((ArrowType.Timestamp) src.field.type).unit
            for (int i = 0; i < k; i++) {
                if (src.isNull(from + i)) { col.setNull(filled + i); continue }
                long v = src.dataBuffer.getLong((from + i) * 8L)
                if (unit == TimeUnit.NANOSECOND && v % 1000L != 0L) {
                    throw new UnsupportedOperationException("Column '$name' has a TIMESTAMP of $v nanoseconds: finer than the microseconds Xolve computes with")
                }
                col.setLong(filled + i, unit == TimeUnit.SECOND ? Math.multiplyExact(v, 1_000_000L) :
                        unit == TimeUnit.MILLISECOND ? Math.multiplyExact(v, 1000L) : v.intdiv(1000L) as long)
            }
        }

        private void start() {
            filling = new DeviceBatch(batchSize)
            fields.values().each { Field f ->
                if (DeviceColumn.supports(f.type)) filling.addDevice(new DeviceColumn(allocator, f, batchSize))
                else if (f.type instanceof ArrowType.Int) {          // BIGINT: on the host
                    def v = new BigIntVector(f, allocator)
                    v.allocateNew(batchSize)
                    filling.addVector(v)
                } else {
                    def v = new VarCharVector(f, allocator)
                    v.allocateNew((long) batchSize * 16, batchSize)
                    filling.addVector(v)
                }
            }
            filled = 0
        }

        private void finish() {
            fields.values().each { Field f ->
                DeviceColumn col = filling.device(f.name)
                if (col != null) col.valueCount = filled else filling.vector(f.name).valueCount = filled
            }
            filling.rowCount = filled
            ready << filling
            filling = null
            filled = 0
        }

        void close() {
            current?.close()
            filling?.close()
            ready.each { it.close() }
            ready.clear()
            scanner?.close()
            flussTable?.close()
            allocator.close()
        }
    }
}
