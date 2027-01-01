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
package xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.column.ColumnDescriptor
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.column.ColumnReader
import org.apache.parquet.column.impl.ColumnReadStoreImpl
import org.apache.parquet.column.page.PageReadStore
import org.apache.parquet.hadoop.metadata.BlockMetaData
import xolve.io.ColumnChunkDecoder
import xolve.io.FieldIdFormat
import xolve.io.ThreadLocalCodecs
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Type
import xolve.memory.Compaction
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

import java.nio.file.Path
import java.util.concurrent.Callable
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.ForkJoinPool
import java.util.concurrent.Future

/**
 * TableScan over local Parquet files, decoding straight into the device-visible Arrow buffers:
 * no row objects, no heap arrays, no staging copy. Only the projected columns' pages are read.
 * <ul>
 *   <li>pages are decoded by {@link ColumnChunkDecoder} (bulk copies of PLAIN pages, run-at-a-time
 *   dictionary and definition-level decoding); chunks it can't handle fall back to parquet-column's
 *   ColumnReader ({@code -Dxolve.scan.decoder=columnreader} forces that everywhere)</li>
 *   <li>the next row group is read (I/O) on a background thread while this one is decoded
 *   ({@code -Dxolve.scan.prefetch=false} turns it off)</li>
 *   <li>the columns of a batch are decoded in parallel ({@code -Dxolve.scan.parallel=false})</li>
 * </ul>
 * Supports FLOAT, DOUBLE, INT32, TIMESTAMP, DECIMAL (as whole units, {@link #readUnits}), INT64 (on the host), BINARY (UTF8) and float32 vector
 * (FIXED_LEN_BYTE_ARRAY of dim * 4 bytes, no logical type: an embedding per row) columns, which is enough for the initial version; S3/HDFS/GCS
 * would plug in as other {@code InputFile}s (or Apache OpenDAL).
 */
@CompileStatic
class ParquetScan implements Scan, FilterableScan, WholeNumberScan, DecimalScan, StringCodeScan {
    final List<Path> files
    /** the row groups to read, per file (by index); a file it doesn't name is read whole. Null: all */
    final Map<Path, List<Integer>> rowGroups
    final List<String> columns
    final int batchSize
    private final BufferAllocator allocator
    private final Map<String, Field> fields = [:]
    /** the table the files belong to, when its columns are found by field id; null: by name, as the first file has them */
    private final FieldIdFormat table
    /** how every file holds the columns, when they are found by name */
    private final Layout byName
    /** the scales of the DECIMAL columns read as units ({@link #readUnits}) */
    private final Map<String, ArrowType.Decimal> decimals = [:]
    /** how the file of the current row group holds the columns */
    private Layout layout
    private final Stats stats

    static final boolean FAST_DECODER = System.getProperty('xolve.scan.decoder', 'fast') == 'fast'
    static final boolean PREFETCH = Boolean.parseBoolean(System.getProperty('xolve.scan.prefetch', 'true'))
    static final boolean PARALLEL = Boolean.parseBoolean(System.getProperty('xolve.scan.parallel', 'true'))

    /** skip row groups the pushed filter's statistics rule out ({@code -Dxolve.parquet.prune=false} to compare) */
    static final boolean PRUNE = Boolean.parseBoolean(System.getProperty('xolve.parquet.prune', 'true'))
    /** after pushFilter: the row groups each file may have matching rows in */
    private Map<Path, List<Integer>> kept
    private String pruned = ''

    /** settable before the first batch; defaults from the system properties */
    boolean fastDecoder = FAST_DECODER, prefetch = PREFETCH, parallel = PARALLEL

    /**
     * String columns to also give scan-wide codes for (StringCodes, in the batch's
     * {@code stringCodes}): what a group-by on them uses. Settable before the first batch.
     */
    Set<String> codedColumns = [] as Set

    /** decoded column chunks kept between queries (TableCache), or null; settable before the first batch */
    xolve.io.TableCache cache = xolve.io.TableCache.shared()
    /** the row group being served from the cache, by column; null when it is decoded */
    private Map<String, xolve.io.TableCache.Chunk> current
    /** the row group being decoded, captured for the cache: column -> [data, validity] or a StringBuilder2 */
    private Map<String, Object> capture
    private String captureKey
    private int captureGroup
    private long groupRows
    private int fromCache, groupsRead
    private String currentKey
    private int groupCount
    private Layout fileLayout
    private boolean inFile
    private long[] groupRowCounts
    /** the current file's deleted rows, by position, or null; and where its next row group starts */
    private BitSet fileDeleted
    private long[] groupStarts
    /** the rows this scan left out because the table has deleted them */
    private long deletedRows

    private DeviceBatch batch
    // read by the I/O thread only (or by next() when not prefetching)
    private int fileIndex = -1
    private int groupIndex
    private ParquetFileReader reader
    private final ThreadLocalCodecs codecs = new ThreadLocalCodecs()
    private ExecutorService io
    private Future<RowGroup> pending

    private Map<String, ColumnChunkDecoder> decoders
    private Map<String, ColumnReader> readers
    private long rowsLeftInGroup = 0
    /** how the current row group's columns are decoded, for the profile */
    final Map<String, String> decodedBy = [:]

    /** where a file has the scan's columns: the columns to read from it, and those it doesn't have */
    @CompileStatic
    private static class Layout {
        final Map<String, FieldIdFormat.Source> sources
        /** the file's columns to read, as the file declares them */
        final MessageType projection
        final Map<String, ColumnDescriptor> descriptors = [:]
        /** per column of dates or times that Spark wrote in an older calendar: the least value that is the same in both */
        Map<String, Long> oldest = [:]
        /** the scan's columns that are read from the file (the rest are constants), and what the cache knows each by */
        final List<String> stored = []
        final List<String> keys = []

        Layout(MessageType schema, Map<String, FieldIdFormat.Source> sources) {
            this.sources = sources
            sources.each { String c, FieldIdFormat.Source s -> if (!s.constant) { stored << c; keys << s.key } }
            projection = new MessageType(schema.name, stored.collect { String c -> schema.getType(sources[c].fileColumn) })
            stored.each { String c -> descriptors[c] = projection.getColumnDescription([sources[c].fileColumn] as String[]) }
        }
    }

    /** one row group's pages, already read from storage */
    @CompileStatic
    private static class RowGroup {
        Layout layout
        PageReadStore pages
        BlockMetaData block
        String createdBy
        /** served from the cache instead: the chunks by column */
        Map<String, xolve.io.TableCache.Chunk> cached
        long rows
        String fileKey
        int index
        /** the file's deleted rows (null: it has none), and the row group's first row in the file */
        BitSet deleted
        long firstRow
    }

    ParquetScan(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize = 64 * 1024,
                Map<Path, List<Integer>> rowGroups = null, FieldIdFormat table = null) {
        if (batchSize % 8 != 0) throw new IllegalArgumentException('batchSize must be a multiple of 8')
        this.files = files
        this.rowGroups = rowGroups
        this.batchSize = batchSize
        this.allocator = allocator
        this.table = table
        if (table != null) {
            // null is every column; none (a COUNT(*)) is any one the scan can decode
            this.columns = columns == null ? table.columns*.name : columns ?: table.columns.findAll { it.type != null }.take(1)*.name
            this.columns.each { String c -> fields[c] = table.column(c).arrowField() }
            byName = null
        } else {
            def schema = footer(files[0]).fileMetaData.schema
            this.columns = columns ?: schema.fields*.name
            this.columns.each { String c -> fields[c] = arrowField(c, schema.getType(c)) }
            byName = new Layout(schema, this.columns.collectEntries { String c -> [c, new FieldIdFormat.Source(c, null, null)] } as Map<String, FieldIdFormat.Source>)
        }
        int groups = rowGroups == null ? 0 : rowGroups.values().sum(0) { List<Integer> l -> l == null ? 0 : l.size() } as int
        stats = new Stats("ParquetScan[${files.size()} file(s)${groups ? ", $groups row group(s)" : ''}]")
    }

    /** the batch's rows: batchSize, or fewer when the scan reads fewer (a 1024-float vector is 4 KB a row) */
    private int capacity

    /** the smaller of batchSize and the rows the scan will read (selected row groups only), a multiple of 8 */
    private int capacity() {
        long rows = 0
        for (Path f : files) {
            List<Integer> selected = selectedGroups(f)
            if (selected != null && selected.isEmpty()) continue
            def blocks = footer(f).blocks
            for (int bi = 0; bi < blocks.size(); bi++) {
                if (selected == null || selected.contains(bi)) rows += blocks[bi].rowCount
                if (rows >= batchSize) return batchSize
            }
        }
        (int) Math.max(8L, (rows + 7) & ~7L)
    }

    /**
     * [min, max] of an INT32 column over every row group of every file, from the footers' statistics
     * (no data is read), or null if any row group lacks them. Lets a group-by use dense slots.
     */
    int[] intRange(String column) {
        int lo = Integer.MAX_VALUE, hi = Integer.MIN_VALUE
        for (Path f : files) {
            def footer = footer(f)
            List<Integer> selected = selectedGroups(f)
            def source = sources(f, footer)?.get(column)
            if (source?.widenedTo != null || (source != null && source.constant && !(source.value instanceof Integer))) return null
            for (int bi = 0; bi < footer.blocks.size(); bi++) {
                if (selected != null && !selected.contains(bi)) continue
                if (source != null && source.constant) {
                    lo = Math.min(lo, (Integer) source.value)
                    hi = Math.max(hi, (Integer) source.value)
                    continue
                }
                def block = footer.blocks[bi]
                def chunk = block.columns.find { it.path.toDotString() == (source == null ? column : source.fileColumn) }
                def stats = chunk?.statistics
                if (stats == null || stats.empty || !stats.hasNonNullValue()) return null
                lo = Math.min(lo, ((Number) stats.genericGetMin()).intValue())
                hi = Math.max(hi, ((Number) stats.genericGetMax()).intValue())
            }
        }
        lo > hi ? null : [lo, hi] as int[]   // nothing to read: no range
    }

    void computeWith(Set<String> bigints) {
        bigints.each { String c -> if (xolve.expr.WholeNumbers.isBigint(fields[c]) && !DeviceColumn.isInt64(fields[c])) fields[c] = DeviceColumn.int64(c, fields[c].nullable) }
    }

    void readUnits(Map<String, Integer> scales) {
        fields.keySet().toList().each { String c ->
            def type = fields[c].type
            if (!(type instanceof ArrowType.Decimal) || !scales.containsKey(c)) return
            def d = (ArrowType.Decimal) type
            if (d.scale != scales[c]) throw new UnsupportedOperationException("column '$c' is a DECIMAL(${d.precision},${d.scale}), not of scale ${scales[c]}")
            decimals[c] = d
            fields[c] = DeviceColumn.int64(c, fields[c].nullable, xolve.io.DecimalUnits.largest(d.precision))
        }
    }

    /** the files of a table read by name are taken to be alike, but units of another scale would be other numbers */
    private void checkDecimals(Path f, MessageType schema) {
        if (table != null) return            // it compares each file's types with the table's
        decimals.each { String c, ArrowType.Decimal d ->
            def units = schema.containsField(c) ? xolve.io.DecimalUnits.of(schema.getType(c)) : null
            // nor can it have more digits: how large the values get is taken from the type
            if (units == null || units.scale != d.scale || units.precision > d.precision) {
                throw new UnsupportedOperationException("column '$c' is a DECIMAL(${d.precision},${d.scale}) in ${files[0].fileName}, but is '${schema.containsField(c) ? schema.getType(c) : 'missing'}' in ${f.fileName}")
            }
        }
    }

    /** where a file has the scan's columns: as the first does, though one may keep a DECIMAL in other bytes */
    private Layout layoutOf(Path f, org.apache.parquet.hadoop.metadata.FileMetaData file) {
        def schema = file.schema
        def oldest = oldest(file)
        if (table == null && decimals.isEmpty() && oldest.isEmpty()) return byName
        checkDecimals(f, schema)
        def layout = new Layout(schema, table == null ? byName.sources : table.sources(f, schema, columns))
        layout.stored.each { String c -> def least = oldest[layout.sources[c].fileColumn]; if (least != null) layout.oldest[c] = least }
        layout
    }

    /**
     * Spark before 3.0 (3.1 for INT96), and later ones told to, wrote dates and times in the calendar that was
     * Julian until 1582, and says so in the file. Days before then are others in today's calendar, and times
     * before 1900 can be some minutes out, by how clocks were set: one that old is refused, not read as it is.
     */
    private static Map<String, Long> oldest(org.apache.parquet.hadoop.metadata.FileMetaData file) {
        String version = file.keyValueMetaData['org.apache.spark.version']
        if (version == null) return [:]
        boolean dates = version < '3.0.0' || file.keyValueMetaData.containsKey('org.apache.spark.legacyDateTime')
        boolean int96 = version < '3.1.0' || file.keyValueMetaData.containsKey('org.apache.spark.legacyINT96')
        if (!dates && !int96) return [:]
        Map<String, Long> least = [:]
        file.schema.fields.findAll { it.primitive }.each { Type t ->
            if (xolve.io.Int96.isOne(t) ? int96 : dates && xolve.io.TimeUnits.isInstant(t)) least[t.name] = java.time.LocalDate.of(1900, 1, 1).toEpochDay() * xolve.expr.TimeFn.DAY
            else if (dates && t.logicalTypeAnnotation instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) least[t.name] = java.time.LocalDate.of(1582, 10, 15).toEpochDay()
        }
        least
    }

    private void checkOldest(String c, long least, int offset, int count) {
        def v = batch.vector(c)
        boolean date = v instanceof org.apache.arrow.vector.DateDayVector
        for (int i = offset; i < offset + count; i++) {
            if (v.isNull(i)) continue
            long x = date ? (long) v.dataBuffer.getInt((long) i * 4) : v.dataBuffer.getLong((long) i * 8)
            if (x < least) throw new UnsupportedOperationException("column '$c' has ${date ? java.time.LocalDate.ofEpochDay(x) : xolve.expr.TimeFn.dateTime(x)}, which Spark wrote in an older calendar (before ${date ? '1582-10-15' : '1900'}): another ${date ? 'day' : 'time'} in today's. Written again by Spark 3.1 or later, it can be read")
        }
    }

    Double largest(String column) {
        double most = 0d
        for (Path f : files) {
            def footer = footer(f)
            checkDecimals(f, footer.fileMetaData.schema)
            List<Integer> selected = selectedGroups(f)
            def source = sources(f, footer)?.get(column)
            if (source != null && source.constant) {
                if (source.value != null && !(source.value instanceof Number)) return null
                most = Math.max(most, Math.abs(((Number) (source.value ?: 0)).doubleValue()))
                continue
            }
            for (int bi = 0; bi < footer.blocks.size(); bi++) {
                if (selected != null && !selected.contains(bi)) continue
                def chunk = footer.blocks[bi].columns.find { it.path.toDotString() == (source == null ? column : source.fileColumn) }
                def stats = chunk?.statistics
                if (stats == null || stats.empty) return null
                if (!stats.hasNonNullValue()) {
                    if (stats.numNullsSet && stats.numNulls == footer.blocks[bi].rowCount) continue      // nothing but NULLs
                    return null
                }
                def units = xolve.io.DecimalUnits.of(chunk.primitiveType)
                if (units != null) {
                    Long least = units.bound(stats, true), greatest = units.bound(stats, false)
                    if (least == null || greatest == null) return null
                    most = Math.max(most, Math.max(Math.abs((double) least), Math.abs((double) greatest)))
                    continue
                }
                most = Math.max(most, Math.max(Math.abs(((Number) stats.genericGetMin()).doubleValue()), Math.abs(((Number) stats.genericGetMax()).doubleValue())))
            }
        }
        most
    }

    /** where a file has each of the scan's columns, when the table finds them by field id; null: by name */
    private Map<String, FieldIdFormat.Source> sources(Path f, org.apache.parquet.hadoop.metadata.ParquetMetadata footer) {
        table == null ? null : table.sources(f, footer.fileMetaData.schema, columns)
    }

    /** the row groups to read of a file: those asked for, less those the filter ruled out (null: all) */
    List<Integer> selectedGroups(Path f) {
        if (kept != null) return kept[f]
        rowGroups == null ? null : rowGroups[f]
    }

    /**
     * Row-group pruning: the footers' statistics (min, max, null counts) rule out row groups where no
     * row can make the filter TRUE (see ParquetPruning). Before the first batch only.
     */
    void pushFilter(xolve.expr.Expr filter) {
        if (!PRUNE || filter == null) return
        Map<Path, List<Integer>> keep = [:]
        int total = 0, left = 0
        for (Path f : files) {
            def footer = footer(f)
            def blocks = footer.blocks
            checkDecimals(f, footer.fileMetaData.schema)
            def sources = sources(f, footer)
            List<Integer> asked = rowGroups == null ? null : rowGroups[f]
            List<Integer> groups = []
            for (int i = 0; i < blocks.size(); i++) {
                if (asked != null && !asked.contains(i)) continue
                total++
                if (xolve.io.ParquetPruning.mayMatch(filter, blocks[i], sources)) { groups << i; left++ }
            }
            keep[f] = groups
        }
        kept = keep
        if (left < total) pruned = ", ${total - left} of $total row group(s) pruned"
        if (left == 0) stats.detail = "all $total row group(s) pruned"
    }

    /** the uncompressed size of each row group of a file, from its footer */
    static long[] rowGroupBytes(Path file) {
        open(file).withCloseable { r -> r.footer.blocks.collect { it.totalByteSize } as long[] }
    }

    /** the .parquet files of a directory, or the file itself */
    static List<Path> list(Path path) {
        java.nio.file.Files.isDirectory(path)
                ? xolve.io.XolvePaths.dataFiles(path, '.parquet')
                : [path]
    }

    /** a file's footer: from the cache when it has it (keyed by path, size and modified time) */
    private org.apache.parquet.hadoop.metadata.ParquetMetadata footer(Path file) {
        String key = cache != null ? xolve.io.TableCache.fileKey(file) : null
        def f = key != null ? (org.apache.parquet.hadoop.metadata.ParquetMetadata) cache.footer(key) : null
        if (f == null) {
            f = open(file).withCloseable { it.footer }
            if (key != null) cache.footer(key, f)
        }
        f
    }

    private static MessageType readSchema(Path file) {
        open(file).withCloseable { it.footer.fileMetaData.schema }
    }

    // plain configuration: no Hadoop Configuration (and its dependency tree) needed
    private static ParquetFileReader open(Path file, ThreadLocalCodecs codecs = null) {
        def options = ParquetReadOptions.builder(new PlainParquetConfiguration())
        if (codecs != null) options.withCodecFactory(codecs)
        ParquetFileReader.open(xolve.io.PathInputFiles.inputFile(file), options.build())
    }

    private static Field arrowField(String name, Type t) {
        boolean nullable = t.repetition == Type.Repetition.OPTIONAL
        if (!t.primitive) throw new UnsupportedOperationException("Nested column '$name' not supported yet")
        if (xolve.io.DecimalUnits.isDecimal(t)) {
            def units = xolve.io.DecimalUnits.of(t)
            if (units == null) throw new UnsupportedOperationException("Column '$name' of type $t not supported yet")
            return xolve.io.DecimalUnits.field(name, units.precision, units.scale, nullable)
        }
        if (xolve.io.TimeUnits.isInstant(t)) return DeviceColumn.instant(name, nullable)
        switch (t.asPrimitiveType().primitiveTypeName) {
            case PrimitiveType.PrimitiveTypeName.FLOAT: return DeviceColumn.float4(name, nullable)
            case PrimitiveType.PrimitiveTypeName.DOUBLE: return DeviceColumn.float8(name, nullable)
            case PrimitiveType.PrimitiveTypeName.INT32:
                // a DATE is a day count: an INT to the kernels, a date to whoever reads the rows
                if (t.logicalTypeAnnotation instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) return DeviceColumn.date32(name, nullable)
                return DeviceColumn.int32(name, nullable)
            case PrimitiveType.PrimitiveTypeName.INT64:
                if (xolve.io.TimeUnits.of(t) != null) return DeviceColumn.timestamp(name, nullable)
                // BIGINT: read on the host, unless kernels compute with it (computeWith)
                return new Field(name, new FieldType(nullable, new ArrowType.Int(64, true), null), null)
            case PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY:
                // a float32 vector (an embedding): dim little-endian floats, no logical type (Xolve's convention)
                int length = t.asPrimitiveType().typeLength
                if (t.logicalTypeAnnotation == null && length % 4 == 0) return DeviceColumn.vector(name, length.intdiv(4) as int, nullable)
                throw new UnsupportedOperationException("Column '$name' of type $t not supported yet")
            case PrimitiveType.PrimitiveTypeName.BINARY:
                if (t.logicalTypeAnnotation instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation) {
                    return new Field(name, new FieldType(nullable, ArrowType.Utf8.INSTANCE, null), null)
                }
            default:
                throw new UnsupportedOperationException("Column '$name' of type $t not supported yet")
        }
    }

    Map<String, Field> getOutputFields() { fields }

    Stats getStats() { stats }

    /** what the pushed filter's statistics ruled out, or null */
    String getPruning() { pruned ? pruned.substring(2) : null }

    List<Operator> getChildren() { [] }

    DeviceBatch next() {
        long start = System.nanoTime()
        try {
            if (batch == null) {
                xolve.Query.refuseDecimals(fields)
                capacity = capacity()
                batch = new DeviceBatch(capacity)
                fields.each { name, f ->
                    if (DeviceColumn.supports(f.type) || DeviceColumn.isVector(f) || DeviceColumn.isInt64(f)) batch.addDevice(new DeviceColumn(allocator, f, capacity))
                    else if (f.type instanceof ArrowType.Utf8) {
                        def v = (VarCharVector) f.createVector(allocator)
                        v.allocateNew(capacity * 16L, capacity)
                        batch.addVector(v)
                    } else {
                        def v = (org.apache.arrow.vector.BigIntVector) f.createVector(allocator)
                        v.allocateNew(capacity)
                        batch.addVector(v)
                    }
                }
            }
            if (batch.stringCodes.isEmpty()) codedColumns.each { String c ->
                if (!(fields[c]?.type instanceof ArrowType.Utf8)) throw new IllegalArgumentException("$c is not a string column")
                batch.stringCodes[c] = new xolve.io.StringCodes(c, capacity)
            }
            batch.columnNames.each { String c -> if (!batch.device(c) && batch.vector(c) instanceof VarCharVector) ((VarCharVector) batch.vector(c)).reset() }
            int n = 0
            while (n < capacity) {
                if (rowsLeftInGroup == 0 && !advanceRowGroup()) break
                int take = (int) Math.min(capacity - n, rowsLeftInGroup)
                int pos = (int) (groupRows - rowsLeftInGroup)
                decode(n, take, pos)
                int[] live = groupDeleted == null ? null : Compaction.liveRuns(groupDeleted, groupStart + pos, take)
                n += live == null ? take : leaveOut(n, take, live)
                rowsLeftInGroup -= take
                if (rowsLeftInGroup == 0) publishCapture()
            }
            if (n == 0) return null
            batch.rowCount = n
            stats.batches++
            stats.rowsOut += n
            if (deletedRows > 0) stats.detail = groupDetail + ", ${String.format('%,d', deletedRows)} deleted row(s) left out"
            return batch
        } finally {
            stats.nanos += System.nanoTime() - start
        }
    }

    /** the current row group's deleted rows, or null, and its first row in the file */
    private BitSet groupDeleted
    private long groupStart
    private String groupDetail = ''

    /**
     * Rows the table has deleted leave the batch here, once decoded (and cached: the cache has the row
     * group whole), so nothing downstream can count them. The rows kept close up, a run at a time.
     */
    private int leaveOut(int offset, int count, int[] live) {
        int kept = Compaction.rows(live)
        eachColumn(count) { String c -> Compaction.keep(batch.vector(c), batch.stringCodes[c]?.codes, offset, count, live) }
        deletedRows += count - kept
        kept
    }

    private boolean advanceRowGroup() {
        RowGroup g
        if (prefetch) {
            if (io == null) {
                io = Executors.newSingleThreadExecutor { Runnable r -> def t = new Thread(r, 'xolve-scan-io'); t.daemon = true; t }
                pending = io.submit({ -> fetch() } as Callable<RowGroup>)
            }
            g = (RowGroup) result(pending)
            if (g != null) pending = io.submit({ -> fetch() } as Callable<RowGroup>)
        } else {
            g = fetch()
        }
        if (g == null) return false
        decoders = [:]
        readers = [:]
        groupsRead++
        groupDeleted = g.deleted
        groupStart = g.firstRow
        layout = g.layout
        layout.sources.each { String c, FieldIdFormat.Source s -> if (s.constant) decodedBy[c] = 'constant' }
        if (g.cached != null) {
            current = g.cached
            rowsLeftInGroup = groupRows = g.rows
            fromCache++
            cache.served(g.rows)
            layout.stored.each { decodedBy[it] = 'cache' }
            stats.detail = "$fromCache of $groupsRead row group(s) from the cache" + (prefetch ? ', prefetch' : '') + (parallel ? ', parallel' : '') + pruned
            groupDetail = stats.detail
            return true
        }
        current = null
        ColumnReadStoreImpl store = null
        def projection = layout.projection
        for (String c : layout.stored) {
            def d = layout.descriptors[c]
            def meta = g.block.columns.find { Arrays.equals(it.path.toArray(), d.path) }
            if (fastDecoder && layout.sources[c].widenedTo == null && meta != null && ColumnChunkDecoder.canDecode(d, meta, DeviceColumn.isInt64(fields[c]))) {
                decoders[c] = new ColumnChunkDecoder(d, g.pages.getPageReader(d))
                decodedBy[c] = 'pages'
            } else {
                if (store == null) store = new ColumnReadStoreImpl(g.pages, new GroupRecordConverter(projection).rootConverter, projection, g.createdBy)
                readers[c] = store.getColumnReader(d)
                decodedBy[c] = 'ColumnReader'
            }
        }
        rowsLeftInGroup = groupRows = g.rows
        if (cache != null && g.fileKey != null) startCapture(g)
        def counts = decodedBy.values().countBy { it }
        stats.detail = counts.collect { k, v -> "$v col(s) by $k" }.join(', ') + (fromCache ? ", $fromCache of $groupsRead row group(s) from the cache" : '') +
                (prefetch ? ', prefetch' : '') + (parallel ? ', parallel' : '') + pruned
        groupDetail = stats.detail
        true
    }

    /**
     * the next row group of the next file, or null at the end: from the cache when every column the
     * scan reads is there (the file then isn't opened), else read from the file
     */
    private RowGroup fetch() {
        while (true) {
            if (inFile) {
                List<Integer> selected = selectedGroups(files[fileIndex])
                while (groupIndex < groupCount && ((selected != null && !selected.contains(groupIndex)) || allDeleted(groupIndex))) groupIndex++
                if (groupIndex < groupCount) {
                    int i = groupIndex++
                    def held = fileLayout
                    long first = groupStarts[i]
                    BitSet gone = fileDeleted
                    if (cache != null && currentKey != null) {
                        def hit = cache.row(currentKey, i, held.keys)
                        if (hit != null) return new RowGroup(layout: held, cached: byColumn(held, hit), rows: groupRowCounts[i], fileKey: currentKey, index: i, deleted: gone, firstRow: first)
                    }
                    // a file with none of the columns: its rows are counted, and nothing is read
                    if (held.stored.isEmpty()) return new RowGroup(layout: held, rows: groupRowCounts[i], index: i, deleted: gone, firstRow: first)
                    if (reader == null) {
                        reader = open(files[fileIndex], codecs)
                        reader.requestedSchema = held.projection
                    }
                    return new RowGroup(layout: held, pages: reader.readRowGroup(i), block: reader.rowGroups[i],
                            createdBy: reader.footer.fileMetaData.createdBy, rows: groupRowCounts[i], fileKey: currentKey, index: i,
                            deleted: gone, firstRow: first)
                }
                // the decoders may still be reading this file's pages: they are in memory already
                reader?.close()
                reader = null
                inFile = false
            }
            if (++fileIndex >= files.size()) return null
            List<Integer> wanted = selectedGroups(files[fileIndex])
            if (wanted != null && wanted.isEmpty()) continue   // every row group pruned: don't open it
            currentKey = cache != null ? xolve.io.TableCache.fileKey(files[fileIndex]) : null
            def footer = footer(files[fileIndex])
            fileLayout = layoutOf(files[fileIndex], footer.fileMetaData)
            def blocks = footer.blocks
            groupCount = blocks.size()
            groupRowCounts = blocks.collect { it.rowCount } as long[]
            fileDeleted = table?.deletedRows(files[fileIndex])
            groupStarts = new long[groupCount + 1]
            for (int i = 0; i < groupCount; i++) groupStarts[i + 1] = groupStarts[i] + groupRowCounts[i]
            if (fileDeleted != null && groupStarts[groupCount] > Integer.MAX_VALUE) {
                throw new UnsupportedOperationException("${files[fileIndex].fileName} has deleted rows and more than ${Integer.MAX_VALUE} rows")
            }
            groupIndex = 0
            inFile = true
        }
    }

    /** every row of a row group of the current file is deleted: it isn't read */
    private boolean allDeleted(int group) {
        fileDeleted != null && groupRowCounts[group] > 0 && fileDeleted.nextClearBit((int) groupStarts[group]) >= groupStarts[group + 1]
    }

    /** the cache's chunks by the scan's column names */
    private static Map<String, xolve.io.TableCache.Chunk> byColumn(Layout layout, Map<String, xolve.io.TableCache.Chunk> chunks) {
        Map<String, xolve.io.TableCache.Chunk> named = [:]
        for (int i = 0; i < layout.stored.size(); i++) named[layout.stored[i]] = chunks[layout.keys[i]]
        named
    }

    // ---- the cache: a decoded row group captured as it is decoded, published when it is complete

    private void startCapture(RowGroup g) {
        capture = null
        if (g.rows > Integer.MAX_VALUE) return
        int rows = (int) g.rows
        Map<String, Object> c = [:]
        for (String col : layout.stored) {
            if (batch.device(col) == null && batch.vector(col) instanceof VarCharVector) {
                c[col] = new xolve.io.TableCache.StringBuilder2(rows)
            } else {
                int w = xolve.io.TableCache.FixedChunk.width(batch.vector(col))
                if (w <= 0) return                      // a column the cache can't hold: none of the row group is kept
                c[col] = [new byte[rows * w], new long[(rows + 63) >>> 6], w] as Object[]
            }
        }
        capture = c
        captureKey = g.fileKey
        captureGroup = g.index
        cache.decoded(rows)
    }

    private void captureColumn(String c, int offset, int count, int pos) {
        def into = capture[c]
        if (into instanceof xolve.io.TableCache.StringBuilder2) {
            ((xolve.io.TableCache.StringBuilder2) into).append((VarCharVector) batch.vector(c), offset, count, pos)
        } else {
            Object[] parts = (Object[]) into
            xolve.io.TableCache.FixedChunk.capture(batch.vector(c), offset, count, (byte[]) parts[0], (long[]) parts[1], pos, (int) parts[2])
        }
    }

    private void publishCapture() {
        if (capture == null || current != null) return
        int rows = (int) groupRows
        capture.each { String c, Object into ->
            def chunk = into instanceof xolve.io.TableCache.StringBuilder2 ? ((xolve.io.TableCache.StringBuilder2) into).build()
                    : new xolve.io.TableCache.FixedChunk(rows, (int) ((Object[]) into)[2], (byte[]) ((Object[]) into)[0], (long[]) ((Object[]) into)[1],
                            anyNull((long[]) ((Object[]) into)[1], rows))
            cache.put(captureKey, captureGroup, layout.sources[c].key, chunk)
        }
        capture = null
    }

    private static boolean anyNull(long[] valid, int rows) {
        for (int r = 0; r < rows; r++) if ((valid[r >>> 6] & (1L << (r & 63))) == 0) return true
        false
    }

    private void decode(int offset, int count, int pos) {
        eachColumn(count) { String c -> decodeColumn(c, offset, count, pos) }
    }

    /** what another thread made; what went wrong there (a value or a file Xolve can't read) as it was thrown */
    private static Object result(Future<?> f) {
        try {
            f.get()
        } catch (java.util.concurrent.ExecutionException e) {
            throw e.cause
        }
    }

    /** work on this many rows of each column, in parallel when there are enough */
    private void eachColumn(int count, java.util.function.Consumer<String> work) {
        if (parallel && columns.size() > 1 && count >= 4096) {
            List<Callable<Object>> tasks = columns.collect { String c -> { -> work.accept(c); null } as Callable<Object> }
            ForkJoinPool.commonPool().invokeAll(tasks).each { result(it) }
        } else {
            for (String c : columns) work.accept(c)
        }
    }

    /** rows [pos, pos + count) of the row group into the batch at {@code offset}: from the cache, or decoded (and captured) */
    private void decodeColumn(String c, int offset, int count, int pos) {
        def source = layout.sources[c]
        if (source.constant) {
            fill(c, source.value, offset, count)
            return
        }
        if (current != null) {
            current[c].copyTo(batch.vector(c), batch.device(c), pos, offset, count, batch.stringCodes[c])
            return
        }
        decodePages(c, offset, count)
        def least = layout.oldest[c]
        if (least != null) checkOldest(c, least, offset, count)
        if (capture != null) captureColumn(c, offset, count, pos)
    }

    /** a column the file doesn't have: the same value, or NULL, in each of its rows */
    private void fill(String c, Object value, int offset, int count) {
        DeviceColumn dc = batch.device(c)
        def v = batch.vector(c)
        int end = offset + count
        if (dc != null) {
            Number n = (Number) value
            if (n == null) for (int i = offset; i < end; i++) dc.setNull(i)
            else for (int i = offset; i < end; i++) dc.setNumber(i, n)
        } else if (v instanceof org.apache.arrow.vector.BigIntVector) {
            if (value == null) for (int i = offset; i < end; i++) v.setNull(i)
            else { long n = ((Number) value).longValue(); for (int i = offset; i < end; i++) v.set(i, n) }
        } else {
            def s = (VarCharVector) v
            def sc = batch.stringCodes[c]
            byte[] b = value == null ? null : value.toString().getBytes('UTF-8')
            int code = sc == null || b == null ? -1 : sc.code(b)
            for (int i = offset; i < end; i++) {
                if (b == null) s.setNull(i) else s.setSafe(i, b)
                if (sc != null) sc.codes[i] = code
            }
        }
    }

    private void decodePages(String c, int offset, int count) {
        DeviceColumn dc = batch.device(c)
        ColumnChunkDecoder fast = decoders[c]
        if (fast != null) {
            if (dc != null) fast.read(dc, offset, count) else fast.read((VarCharVector) batch.vector(c), offset, count, batch.stringCodes[c])
            return
        }
        ColumnReader r = readers[c]
        int maxDef = layout.descriptors[c].maxDefinitionLevel
        boolean widened = layout.sources[c].widenedTo != null
        if (dc != null && dc.vectorColumn) {
            for (int i = offset; i < offset + count; i++) {
                if (r.currentDefinitionLevel == maxDef) dc.setVectorBytes(i, r.binary.bytesUnsafe) else dc.setNull(i)
                r.consume()
            }
        } else if (dc != null && dc.float) {
            for (int i = offset; i < offset + count; i++) {
                if (r.currentDefinitionLevel == maxDef) dc.setFloat(i, r.float) else dc.setNull(i)
                r.consume()
            }
        } else if (dc != null && dc.double) {
            for (int i = offset; i < offset + count; i++) {
                if (r.currentDefinitionLevel == maxDef) dc.setDouble(i, widened ? (double) r.float : r.double) else dc.setNull(i)
                r.consume()
            }
        } else if (dc != null && dc.kernelType == 'long') {
            def unit = xolve.io.TimeUnits.of(layout.descriptors[c].primitiveType)
            xolve.io.Units units = xolve.io.Int96.isOne(layout.descriptors[c].primitiveType) ? (xolve.io.Units) xolve.io.Int96.INSTANCE : xolve.io.DecimalUnits.of(layout.descriptors[c].primitiveType)
            for (int i = offset; i < offset + count; i++) {
                if (r.currentDefinitionLevel == maxDef) dc.setLong(i, units != null ? units.read(r) : widened ? (long) r.integer : unit == null ? r.long : unit.micros(r.long)) else dc.setNull(i)
                r.consume()
            }
        } else if (dc != null) {
            for (int i = offset; i < offset + count; i++) {
                if (r.currentDefinitionLevel == maxDef) dc.setInt(i, r.integer) else dc.setNull(i)
                r.consume()
            }
        } else if (batch.vector(c) instanceof org.apache.arrow.vector.BigIntVector) {
            def v = (org.apache.arrow.vector.BigIntVector) batch.vector(c)
            for (int i = offset; i < offset + count; i++) {
                if (r.currentDefinitionLevel == maxDef) v.set(i, widened ? (long) r.integer : r.long) else v.setNull(i)
                r.consume()
            }
        } else {
            def v = (VarCharVector) batch.vector(c)
            def sc = batch.stringCodes[c]
            for (int i = offset; i < offset + count; i++) {
                if (r.currentDefinitionLevel == maxDef) {
                    byte[] b = r.binary.bytes
                    v.setSafe(i, b)
                    if (sc != null) sc.codes[i] = sc.code(b)
                } else {
                    v.setNull(i)
                    if (sc != null) sc.codes[i] = -1
                }
                r.consume()
            }
        }
    }

    void close() {
        if (io != null) {
            try { pending?.get() } catch (Exception ignored) { }
            io.shutdownNow()
            io = null
        }
        reader?.close()
        reader = null
        codecs.releaseAll()
        batch?.close()
        batch = null
    }
}
