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
package xolve.iceberg

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.DateDayVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.TimeStampVector
import org.apache.arrow.vector.VarBinaryVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.iceberg.DataFile
import org.apache.iceberg.DataFiles
import org.apache.iceberg.FileFormat
import org.apache.iceberg.MetricsConfig
import org.apache.iceberg.PartitionField
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Schema
import org.apache.iceberg.StructLike
import org.apache.iceberg.Table
import org.apache.iceberg.data.GenericRecord
import org.apache.iceberg.parquet.ParquetUtil
import org.apache.iceberg.transforms.Transform
import org.apache.iceberg.types.Type
import org.apache.iceberg.types.Types
import org.apache.iceberg.util.SerializableFunction
import xolve.Query
import xolve.exec.Backend
import xolve.io.ParquetBatchWriter
import xolve.io.ParquetFormat
import xolve.io.WriteFormat
import xolve.io.XolvePaths
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.ops.Operator

import java.nio.ByteBuffer
import java.nio.file.Files
import java.util.concurrent.Callable
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.regex.Pattern

/**
 * A query's rows into an Iceberg table, as one new snapshot: Parquet files with the table's field ids, in its partitions,
 * where its location provider puts them, then one commit. Nothing is seen until the commit, and if it fails, the files go.
 * <p>
 * The query's columns are the table's by name. Each must have the column's type: a DOUBLE isn't written into a FLOAT
 * column, nor a BIGINT into an INT one, without a word (a cast in the query says so). An optional column the query
 * doesn't give is NULL; a required one has to be given, and a NULL in it is refused. A partitioned table is written a
 * file per partition, by its columns' values or by what Iceberg's own transforms make of them (days, buckets and so on).
 */
@CompileStatic
class IcebergWrites {
    /** what an append did: the files, the rows, and the snapshot that has them */
    @CompileStatic
    static class Appended {
        final List<String> files
        final long rows
        final Long snapshotId
        final long nanos

        Appended(List<String> files, long rows, Long snapshotId, long nanos) {
            this.files = files.asImmutable()
            this.rows = rows
            this.snapshotId = snapshotId
            this.nanos = nanos
        }

        String toString() { "$rows row(s) in ${files.size()} file(s), snapshot $snapshotId" }
    }

    /**
     * The query's rows appended to the table. Options: {@code parallel} (writers side by side, default one per core),
     * {@code rowsPerFile} (a new file after about so many rows), and the Parquet writer's {@code compression} and
     * {@code rowGroupBytes}.
     */
    static Appended append(Table table, Query query, Map<String, Object> options = [:], Backend backend = Query.backend('cpu')) {
        long start = System.nanoTime()
        def opts = new LinkedHashMap<String, Object>(options)
        int parallel = opts.containsKey('parallel') ? ((Number) opts.remove('parallel')).intValue() : Runtime.runtime.availableProcessors()
        long rowsPerFile = opts.containsKey('rowsPerFile') ? ((Number) opts.remove('rowsPerFile')).longValue() : Long.MAX_VALUE
        def unknown = opts.keySet() - ['compression', 'rowGroupBytes']
        if (unknown) throw new IllegalArgumentException("unknown options $unknown (parallel, rowsPerFile, compression, rowGroupBytes)")
        List<Query> parts = query.slices(parallel)
        List<DataFile> written = Collections.synchronizedList([])
        try {
            if (parts.size() == 1) {
                write(table, parts[0], opts, rowsPerFile, backend, written)
            } else {
                def pool = Executors.newFixedThreadPool(parts.size())
                try {
                    parts.collect { Query q -> pool.submit({ write(table, q, opts, rowsPerFile, backend, written) } as Callable<Object>) }*.get()
                } catch (ExecutionException e) {
                    throw e.cause
                } finally {
                    pool.shutdownNow()
                }
            }
            def append = table.newAppend()
            written.each { append.appendFile(it) }
            append.commit()
        } catch (Throwable t) {
            // nothing refers to them: a failed write, or a commit that didn't happen
            written.each { DataFile f ->
                try { table.io().deleteFile(f.location()) } catch (Throwable ignored) { t.addSuppressed(ignored) }
            }
            throw t
        }
        table.refresh()
        new Appended(written*.location(), (long) (written.sum(0L) { DataFile f -> f.recordCount() } as long), table.currentSnapshot()?.snapshotId(), System.nanoTime() - start)
    }

    private static final Pattern TRANSFORM = ~/(?i)\s*(\w+)\s*\(\s*(.+?)\s*\)\s*/

    /**
     * How a new table is partitioned: by columns, or as {@code day(ts)}, {@code bucket(16, id)} and so on, as Iceberg's
     * documentation and Spark's SQL write them ({@code year}, {@code month}, {@code day} and {@code hour}, or their
     * plurals; {@code bucket} and {@code truncate} with a number first). What can't be done to a column, Iceberg refuses.
     */
    static PartitionSpec specOf(Schema schema, List<String> partitionBy) {
        def spec = PartitionSpec.builderFor(schema)
        partitionBy.each { String by ->
            def m = TRANSFORM.matcher(by)
            if (schema.findField(by) != null || !m.matches()) {
                spec.identity(by)
                return
            }
            String name = m.group(1).toLowerCase(Locale.ROOT)
            List<String> args = m.group(2).split(/\s*,\s*/, 2).toList()
            boolean counted = name in ['bucket', 'truncate']
            if (counted && (args.size() != 2 || !(args[0] ==~ /\d{1,9}/))) throw new IllegalArgumentException("$by: $name takes a number and a column, as in $name(16, id)")
            switch (name) {
                case 'year': case 'years': spec.year(args.join(',')); break
                case 'month': case 'months': spec.month(args.join(',')); break
                case 'day': case 'days': spec.day(args.join(',')); break
                case 'hour': case 'hours': spec.hour(args.join(',')); break
                case 'bucket': spec.bucket(args[1], args[0] as int); break
                case 'truncate': spec.truncate(args[1], args[0] as int); break
                default: throw new IllegalArgumentException("$by: a table is partitioned by a column, or its year, month, day, hour, bucket or truncate")
            }
        }
        spec.build()
    }

    /** a table's schema, with the query's columns as they are */
    static Schema schemaOf(Query query, Backend backend = Query.backend('cpu')) {
        Map<String, Field> fields = null
        new RootAllocator().withCloseable { BufferAllocator a ->
            query.build(backend, a).withCloseable { Operator op -> fields = op.outputFields }
        }
        int id = 0
        new Schema(fields.collect { String name, Field f ->
            Type t = icebergType(f)
            if (t == null) throw new UnsupportedOperationException("$name is ${f.type}, which an Iceberg table here can't have")
            f.nullable ? Types.NestedField.optional(++id, name, t) : Types.NestedField.required(++id, name, t)
        })
    }

    static Type icebergType(Field f) {
        def t = f.type
        if (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 32) return Types.IntegerType.get()
        if (t instanceof ArrowType.Int && ((ArrowType.Int) t).bitWidth == 64) return Types.LongType.get()
        if (t instanceof ArrowType.FloatingPoint) return ((ArrowType.FloatingPoint) t).precision == FloatingPointPrecision.SINGLE ? Types.FloatType.get() : Types.DoubleType.get()
        if (t instanceof ArrowType.Bool) return Types.BooleanType.get()
        if (t instanceof ArrowType.Utf8) return Types.StringType.get()
        if (t instanceof ArrowType.Binary) return Types.BinaryType.get()          // a sketch, say
        if (DeviceColumn.isDate32(t)) return Types.DateType.get()
        if (DeviceColumn.isTime(t)) return DeviceColumn.isInstant(t) ? Types.TimestampType.withZone() : Types.TimestampType.withoutZone()
        null
    }

    /** the table's column for each of the query's, by name (in any case, if only one has it), with the type it has to be */
    private static Map<String, Types.NestedField> columns(Schema schema, Map<String, Field> fields) {
        Map<String, Types.NestedField> out = [:]
        fields.each { String name, Field f ->
            def column = schema.findField(name) ?: schema.caseInsensitiveFindField(name)
            if (column == null) throw new IllegalArgumentException("the table has no column $name; it has ${schema.columns()*.name().join(', ')}")
            def want = column.type(), got = icebergType(f)
            if (got != want) throw new IllegalArgumentException("$name is ${got ?: f.type} in the query and $want in the table: a cast in the query says which")
            out[name] = column
        }
        def missing = schema.columns().findAll { it.required && !(it in out.values()) }*.name()
        if (missing) throw new IllegalArgumentException("the table requires ${missing.join(', ')}, which the query doesn't give")
        out
    }

    /** how many files a writer has open at once that a ParquetProvider may write */
    static final int PROVIDED = 8

    private static void write(Table table, Query query, Map<String, Object> opts, long rowsPerFile, Backend backend, List<DataFile> written) {
        Schema schema = table.schema()
        PartitionSpec spec = table.spec()
        def provider = table.locationProvider()
        MetricsConfig metrics = MetricsConfig.forTable(table)
        new RootAllocator().withCloseable { BufferAllocator allocator ->
            query.build(backend, allocator).withCloseable { Operator root ->
                Map<String, Field> fields = root.outputFields
                def columns = columns(schema, fields)
                Map<String, Object> options = new LinkedHashMap<>(opts)
                options.fieldIds = columns.collectEntries { String name, Types.NestedField c -> [name, c.fieldId()] }
                options.required = columns.findAll { it.value.required }*.key
                // the query's column that each partition field reads, and what makes the partition's value of one of its values
                // (a void field, what a v1 table keeps of one dropped from its spec, is always NULL and reads none)
                List<String> by = spec.fields().collect { PartitionField p -> p.transform().isVoid() ? null : columns.find { it.value.fieldId() == p.sourceId() }?.key }
                List<SerializableFunction<Object, Object>> transforms = spec.fields().collect { PartitionField p ->
                    p.transform().isVoid() || p.transform().isIdentity() ? null : ((Transform<Object, Object>) p.transform()).bind(schema.findType(p.sourceId()))
                }
                spec.fields().eachWithIndex { PartitionField p, int i ->
                    if (by[i] == null && !p.transform().isVoid()) throw new IllegalArgumentException("the table is partitioned by ${schema.findColumnName(p.sourceId())}, which the query doesn't give")
                }
                def codecs = new ParquetBatchWriter.SharedCodecs()
                options.codecs = codecs
                Map<List<Object>, Open> open = [:]
                def finish = { List<Object> key ->
                    def o = open.remove(key)
                    o.writer.close()
                    written << describe(table, spec, o, metrics)
                }
                try {
                    DeviceBatch b
                    while ((b = root.next()) != null) {
                        // the batch's selected rows, a list for each partition they are in
                        Map<List<Object>, Rows> rows = [:]
                        def vectors = by.collect { String c -> c == null ? null : b.vector(c) }
                        int width = vectors.size()
                        for (int r = 0; r < b.rowCount; r++) {
                            if (!b.isSelected(r)) continue
                            List<Object> key = new ArrayList<Object>(width)
                            for (int i = 0; i < width; i++) {
                                FieldVector v = vectors[i]
                                Object x = v == null ? null : value(v, r)
                                def transform = transforms[i]
                                key.add(x == null || transform == null ? x : transform.apply(x))
                            }
                            Rows these = rows.get(key)
                            if (these == null) rows.put(key, these = new Rows())
                            these.add(r)
                        }
                        rows.each { List<Object> key, Rows these ->
                            def o = open[key]
                            if (o == null) {
                                def partition = GenericRecord.create(spec.partitionType())
                                key.eachWithIndex { Object v, int i -> partition.set(i, v) }
                                // an unpartitioned table's from the provider's own form: the partitioned one leaves an empty
                                // directory in the name (data//x.parquet), which other readers take as written
                                String file = "${UUID.randomUUID()}.parquet"
                                String location = spec.isPartitioned() ? provider.newDataLocation(spec, partition, file) : provider.newDataLocation(file)
                                def at = path(table, location)
                                if (XolvePaths.isLocal(at)) Files.createDirectories(at.parent)       // an object store has no directories to make
                                // another writer of Parquet (Hardwood's, ParquetFormat) has megabytes of buffers a file: for a writer's
                                // first files only, so that rows for hundreds of partitions still fit
                                def to = open.size() < PROVIDED ? ParquetFormat.INSTANCE.create(at, fields, options) : new ParquetBatchWriter(at, fields, options)
                                o = new Open(location, partition, (WriteFormat.RowWriter) to)
                                open[key] = o
                            }
                            o.writer.write(b, these.at, these.count)
                            if (o.writer.rows >= rowsPerFile) finish(key)
                        }
                    }
                    new ArrayList<List<Object>>(open.keySet()).each { finish(it) }
                } catch (Throwable t) {
                    open.values().each { Open o ->
                        try { o.writer.close() } catch (Throwable ignored) { }
                        try { table.io().deleteFile(o.location) } catch (Throwable ignored) { }
                    }
                    throw t
                } finally {
                    codecs.close()
                }
            }
        }
    }

    /** the rows of a batch in one partition: as many as there are, since a batch can be in very many partitions */
    @CompileStatic
    private static class Rows {
        int[] at = new int[16]
        int count

        void add(int row) {
            if (count == at.length) at = Arrays.copyOf(at, count * 2)
            at[count++] = row
        }
    }

    /** a file being written, and where */
    @CompileStatic
    private static class Open {
        final String location
        final StructLike partition
        final WriteFormat.RowWriter writer

        Open(String location, StructLike partition, WriteFormat.RowWriter writer) {
            this.location = location
            this.partition = partition
            this.writer = writer
        }
    }

    /** the file as the table's metadata has it: its statistics are read back from its footer, by field id */
    private static DataFile describe(Table table, PartitionSpec spec, Open o, MetricsConfig metrics) {
        def input = table.io().newInputFile(o.location)
        def b = DataFiles.builder(spec).withPath(o.location).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(input.length).withMetrics(ParquetUtil.fileMetrics(input, metrics))
        spec.isPartitioned() ? b.withPartition(o.partition).build() : b.build()
    }

    private static java.nio.file.Path path(Table table, String location) {
        if (table.io() instanceof PathFileIO) return ((PathFileIO) table.io()).path(location)
        java.nio.file.Path.of(URI.create(location.startsWith('/') ? 'file:' + location : location))
    }

    /** a value as an Iceberg partition holds it: a DATE as its day, a TIMESTAMP as its microseconds */
    private static Object value(FieldVector v, int r) {
        if (v.isNull(r)) return null
        if (v instanceof IntVector) return ((IntVector) v).get(r)
        if (v instanceof BigIntVector) return ((BigIntVector) v).get(r)
        if (v instanceof VarCharVector) return new String(((VarCharVector) v).get(r), 'UTF-8')
        if (v instanceof DateDayVector) return ((DateDayVector) v).get(r)
        if (v instanceof TimeStampVector) return ((TimeStampVector) v).get(r)
        if (v instanceof BitVector) return ((BitVector) v).get(r) != 0
        if (v instanceof Float4Vector) return ((Float4Vector) v).get(r)
        if (v instanceof Float8Vector) return ((Float8Vector) v).get(r)
        if (v instanceof VarBinaryVector) return ByteBuffer.wrap(((VarBinaryVector) v).get(r))
        throw new UnsupportedOperationException("a partition of ${v.class.simpleName}")
    }
}
