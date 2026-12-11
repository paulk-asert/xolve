package org.apache.xolve.ops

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
import org.apache.xolve.io.ColumnChunkDecoder
import org.apache.xolve.io.ThreadLocalCodecs
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Type
import org.apache.xolve.memory.DeviceBatch
import org.apache.xolve.memory.DeviceColumn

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
 * Supports FLOAT, DOUBLE, INT32, INT64 (on the host), BINARY (UTF8) and float32 vector
 * (FIXED_LEN_BYTE_ARRAY of dim * 4 bytes, no logical type: an embedding per row) columns, which is enough for the initial version; S3/HDFS/GCS
 * would plug in as other {@code InputFile}s (or Apache OpenDAL).
 */
@CompileStatic
class ParquetScan implements Scan, FilterableScan {
    final List<Path> files
    /** the row groups to read, per file (by index); a file it doesn't name is read whole. Null: all */
    final Map<Path, List<Integer>> rowGroups
    final List<String> columns
    final int batchSize
    private final BufferAllocator allocator
    private final Map<String, Field> fields = [:]
    private final Map<String, ColumnDescriptor> descriptors = [:]
    private final MessageType projection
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
    org.apache.xolve.io.TableCache cache = org.apache.xolve.io.TableCache.shared()
    /** the row group being served from the cache, by column; null when it is decoded */
    private Map<String, org.apache.xolve.io.TableCache.Chunk> current
    /** the row group being decoded, captured for the cache: column -> [data, validity] or a StringBuilder2 */
    private Map<String, Object> capture
    private String captureKey
    private int captureGroup
    private long groupRows
    private int fromCache, groupsRead
    private String currentKey
    private int groupCount
    private boolean inFile
    private long[] groupRowCounts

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

    /** one row group's pages, already read from storage */
    @CompileStatic
    private static class RowGroup {
        PageReadStore pages
        BlockMetaData block
        String createdBy
        /** served from the cache instead: the chunks by column */
        Map<String, org.apache.xolve.io.TableCache.Chunk> cached
        long rows
        String fileKey
        int index
    }

    ParquetScan(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize = 64 * 1024,
                Map<Path, List<Integer>> rowGroups = null) {
        if (batchSize % 8 != 0) throw new IllegalArgumentException('batchSize must be a multiple of 8')
        this.files = files
        this.rowGroups = rowGroups
        this.batchSize = batchSize
        this.allocator = allocator
        def schema = footer(files[0]).fileMetaData.schema
        this.columns = columns ?: schema.fields*.name
        this.projection = new MessageType(schema.name, this.columns.collect { schema.getType(it) })
        this.columns.each { String c ->
            def t = schema.getType(c)
            fields[c] = arrowField(c, t)
            descriptors[c] = projection.getColumnDescription([c] as String[])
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
            for (int bi = 0; bi < footer.blocks.size(); bi++) {
                if (selected != null && !selected.contains(bi)) continue
                def block = footer.blocks[bi]
                def chunk = block.columns.find { it.path.toDotString() == column }
                def stats = chunk?.statistics
                if (stats == null || stats.empty || !stats.hasNonNullValue()) return null
                lo = Math.min(lo, ((Number) stats.genericGetMin()).intValue())
                hi = Math.max(hi, ((Number) stats.genericGetMax()).intValue())
            }
        }
        lo > hi ? null : [lo, hi] as int[]   // nothing to read: no range
    }

    /** the row groups to read of a file: those asked for, less those the filter ruled out (null: all) */
    private List<Integer> selectedGroups(Path f) {
        if (kept != null) return kept[f]
        rowGroups == null ? null : rowGroups[f]
    }

    /**
     * Row-group pruning: the footers' statistics (min, max, null counts) rule out row groups where no
     * row can make the filter TRUE (see ParquetPruning). Before the first batch only.
     */
    void pushFilter(org.apache.xolve.expr.Expr filter) {
        if (!PRUNE || filter == null) return
        Map<Path, List<Integer>> keep = [:]
        int total = 0, left = 0
        for (Path f : files) {
            def blocks = footer(f).blocks
            List<Integer> asked = rowGroups == null ? null : rowGroups[f]
            List<Integer> groups = []
            for (int i = 0; i < blocks.size(); i++) {
                if (asked != null && !asked.contains(i)) continue
                total++
                if (org.apache.xolve.io.ParquetPruning.mayMatch(filter, blocks[i])) { groups << i; left++ }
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
                ? org.apache.xolve.io.XolvePaths.dataFiles(path, '.parquet')
                : [path]
    }

    /** a file's footer: from the cache when it has it (keyed by path, size and modified time) */
    private org.apache.parquet.hadoop.metadata.ParquetMetadata footer(Path file) {
        String key = cache != null ? org.apache.xolve.io.TableCache.fileKey(file) : null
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
        ParquetFileReader.open(org.apache.xolve.io.PathInputFiles.inputFile(file), options.build())
    }

    private static Field arrowField(String name, Type t) {
        boolean nullable = t.repetition == Type.Repetition.OPTIONAL
        if (!t.primitive) throw new UnsupportedOperationException("Nested column '$name' not supported yet")
        switch (t.asPrimitiveType().primitiveTypeName) {
            case PrimitiveType.PrimitiveTypeName.FLOAT: return DeviceColumn.float4(name, nullable)
            case PrimitiveType.PrimitiveTypeName.DOUBLE: return DeviceColumn.float8(name, nullable)
            case PrimitiveType.PrimitiveTypeName.INT32:
                // a DATE is a day count: an INT to the kernels, a date to whoever reads the rows
                if (t.logicalTypeAnnotation instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) return DeviceColumn.date32(name, nullable)
                return DeviceColumn.int32(name, nullable)
            case PrimitiveType.PrimitiveTypeName.INT64:   // BIGINT: read on the host (kernels don't compute in int64 yet)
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

    List<Operator> getChildren() { [] }

    DeviceBatch next() {
        long start = System.nanoTime()
        try {
            if (batch == null) {
                capacity = capacity()
                batch = new DeviceBatch(capacity)
                fields.each { name, f ->
                    if (DeviceColumn.supports(f.type) || DeviceColumn.isVector(f)) batch.addDevice(new DeviceColumn(allocator, f, capacity))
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
                batch.stringCodes[c] = new org.apache.xolve.io.StringCodes(c, capacity)
            }
            batch.columnNames.each { String c -> if (!batch.device(c) && batch.vector(c) instanceof VarCharVector) ((VarCharVector) batch.vector(c)).reset() }
            int n = 0
            while (n < capacity) {
                if (rowsLeftInGroup == 0 && !advanceRowGroup()) break
                int take = (int) Math.min(capacity - n, rowsLeftInGroup)
                decode(n, take, (int) (groupRows - rowsLeftInGroup))
                n += take
                rowsLeftInGroup -= take
                if (rowsLeftInGroup == 0) publishCapture()
            }
            if (n == 0) return null
            batch.rowCount = n
            stats.batches++
            stats.rowsOut += n
            return batch
        } finally {
            stats.nanos += System.nanoTime() - start
        }
    }

    private boolean advanceRowGroup() {
        RowGroup g
        if (prefetch) {
            if (io == null) {
                io = Executors.newSingleThreadExecutor { Runnable r -> def t = new Thread(r, 'xolve-scan-io'); t.daemon = true; t }
                pending = io.submit({ -> fetch() } as Callable<RowGroup>)
            }
            g = pending.get()
            if (g != null) pending = io.submit({ -> fetch() } as Callable<RowGroup>)
        } else {
            g = fetch()
        }
        if (g == null) return false
        decoders = [:]
        readers = [:]
        groupsRead++
        if (g.cached != null) {
            current = g.cached
            rowsLeftInGroup = groupRows = g.rows
            fromCache++
            cache.served(g.rows)
            columns.each { decodedBy[it] = 'cache' }
            stats.detail = "$fromCache of $groupsRead row group(s) from the cache" + (prefetch ? ', prefetch' : '') + (parallel ? ', parallel' : '') + pruned
            return true
        }
        current = null
        ColumnReadStoreImpl store = null
        for (String c : columns) {
            def d = descriptors[c]
            def meta = g.block.columns.find { Arrays.equals(it.path.toArray(), d.path) }
            if (fastDecoder && meta != null && ColumnChunkDecoder.canDecode(d, meta)) {
                decoders[c] = new ColumnChunkDecoder(d, g.pages.getPageReader(d))
                decodedBy[c] = 'pages'
            } else {
                if (store == null) store = new ColumnReadStoreImpl(g.pages, new GroupRecordConverter(projection).rootConverter, projection, g.createdBy)
                readers[c] = store.getColumnReader(d)
                decodedBy[c] = 'ColumnReader'
            }
        }
        rowsLeftInGroup = groupRows = g.pages.rowCount
        if (cache != null && g.fileKey != null) startCapture(g)
        def counts = decodedBy.values().countBy { it }
        stats.detail = counts.collect { k, v -> "$v col(s) by $k" }.join(', ') + (fromCache ? ", $fromCache of $groupsRead row group(s) from the cache" : '') +
                (prefetch ? ', prefetch' : '') + (parallel ? ', parallel' : '') + pruned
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
                while (selected != null && groupIndex < groupCount && !selected.contains(groupIndex)) groupIndex++
                if (groupIndex < groupCount) {
                    int i = groupIndex++
                    if (cache != null && currentKey != null) {
                        def hit = cache.row(currentKey, i, columns)
                        if (hit != null) return new RowGroup(cached: hit, rows: groupRowCounts[i], fileKey: currentKey, index: i)
                    }
                    if (reader == null) {
                        reader = open(files[fileIndex], codecs)
                        reader.requestedSchema = projection
                    }
                    return new RowGroup(pages: reader.readRowGroup(i), block: reader.rowGroups[i],
                            createdBy: reader.footer.fileMetaData.createdBy, rows: groupRowCounts[i], fileKey: currentKey, index: i)
                }
                // the decoders may still be reading this file's pages: they are in memory already
                reader?.close()
                reader = null
                inFile = false
            }
            if (++fileIndex >= files.size()) return null
            List<Integer> wanted = selectedGroups(files[fileIndex])
            if (wanted != null && wanted.isEmpty()) continue   // every row group pruned: don't open it
            currentKey = cache != null ? org.apache.xolve.io.TableCache.fileKey(files[fileIndex]) : null
            def blocks = footer(files[fileIndex]).blocks
            groupCount = blocks.size()
            groupRowCounts = blocks.collect { it.rowCount } as long[]
            groupIndex = 0
            inFile = true
        }
    }

    // ---- the cache: a decoded row group captured as it is decoded, published when it is complete

    private void startCapture(RowGroup g) {
        capture = null
        if (g.rows > Integer.MAX_VALUE) return
        int rows = (int) g.rows
        Map<String, Object> c = [:]
        for (String col : columns) {
            if (batch.device(col) == null && batch.vector(col) instanceof VarCharVector) {
                c[col] = new org.apache.xolve.io.TableCache.StringBuilder2(rows)
            } else {
                int w = org.apache.xolve.io.TableCache.FixedChunk.width(batch.vector(col))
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
        if (into instanceof org.apache.xolve.io.TableCache.StringBuilder2) {
            ((org.apache.xolve.io.TableCache.StringBuilder2) into).append((VarCharVector) batch.vector(c), offset, count, pos)
        } else {
            Object[] parts = (Object[]) into
            org.apache.xolve.io.TableCache.FixedChunk.capture(batch.vector(c), offset, count, (byte[]) parts[0], (long[]) parts[1], pos, (int) parts[2])
        }
    }

    private void publishCapture() {
        if (capture == null || current != null) return
        int rows = (int) groupRows
        capture.each { String c, Object into ->
            def chunk = into instanceof org.apache.xolve.io.TableCache.StringBuilder2 ? ((org.apache.xolve.io.TableCache.StringBuilder2) into).build()
                    : new org.apache.xolve.io.TableCache.FixedChunk(rows, (int) ((Object[]) into)[2], (byte[]) ((Object[]) into)[0], (long[]) ((Object[]) into)[1],
                            anyNull((long[]) ((Object[]) into)[1], rows))
            cache.put(captureKey, captureGroup, c, chunk)
        }
        capture = null
    }

    private static boolean anyNull(long[] valid, int rows) {
        for (int r = 0; r < rows; r++) if ((valid[r >>> 6] & (1L << (r & 63))) == 0) return true
        false
    }

    private void decode(int offset, int count, int pos) {
        if (parallel && columns.size() > 1 && count >= 4096) {
            List<Callable<Object>> tasks = columns.collect { String c -> { -> decodeColumn(c, offset, count, pos); null } as Callable<Object> }
            ForkJoinPool.commonPool().invokeAll(tasks).each { it.get() }
        } else {
            for (String c : columns) decodeColumn(c, offset, count, pos)
        }
    }

    /** rows [pos, pos + count) of the row group into the batch at {@code offset}: from the cache, or decoded (and captured) */
    private void decodeColumn(String c, int offset, int count, int pos) {
        if (current != null) {
            current[c].copyTo(batch.vector(c), batch.device(c), pos, offset, count, batch.stringCodes[c])
            return
        }
        decodePages(c, offset, count)
        if (capture != null) captureColumn(c, offset, count, pos)
    }

    private void decodePages(String c, int offset, int count) {
        DeviceColumn dc = batch.device(c)
        ColumnChunkDecoder fast = decoders[c]
        if (fast != null) {
            if (dc != null) fast.read(dc, offset, count) else fast.read((VarCharVector) batch.vector(c), offset, count, batch.stringCodes[c])
            return
        }
        ColumnReader r = readers[c]
        int maxDef = descriptors[c].maxDefinitionLevel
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
                if (r.currentDefinitionLevel == maxDef) dc.setDouble(i, r.double) else dc.setNull(i)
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
                if (r.currentDefinitionLevel == maxDef) v.set(i, r.long) else v.setNull(i)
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
