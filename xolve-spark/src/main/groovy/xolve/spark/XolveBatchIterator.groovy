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
package xolve.spark

import groovy.transform.CompileStatic
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.types.pojo.Field
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.execution.vectorized.WritableColumnVector
import org.apache.spark.sql.types.*
import org.apache.spark.sql.vectorized.ArrowColumnVector
import org.apache.spark.sql.vectorized.ColumnVector
import org.apache.spark.sql.vectorized.ColumnarBatch
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.expr.Expr
import xolve.expr.LongBounds
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.memory.Compaction
import xolve.ops.ComputeOperator
import xolve.ops.Operator
import xolve.ops.ParquetScan
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray
import uk.ac.manchester.tornado.api.types.arrays.FloatArray
import uk.ac.manchester.tornado.api.types.arrays.IntArray
import uk.ac.manchester.tornado.api.types.arrays.LongArray

import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout
import java.util.concurrent.atomic.AtomicLong

/**
 * Runs an accepted Project/Filter over one partition, in one of two modes:
 * <ol>
 *   <li><b>over Spark's scan</b> ({@link XolveCalcExec}): Spark's ColumnarBatches come in and are staged</li>
 *   <li><b>as the scan</b> ({@code XolveScanExec}): Xolve's own ParquetScan decodes the partition's
 *   files straight into device-visible Arrow buffers, the kernel runs on them in place, and Spark gets
 *   ArrowColumnVectors over the same memory. Nothing is staged.</li>
 * </ol>
 * <ul>
 *   <li>in: the numeric columns the kernel reads are bulk-copied from Spark's vectors into
 *   device-visible Arrow columns (Spark's Parquet reader doesn't produce Arrow buffers; with
 *   TornadoVM wrapping header-less buffers, Arrow inputs would need no copy)</li>
 *   <li>out, no filter: computed columns go back as ArrowColumnVectors over Xolve's buffers (no copy),
 *   passed-through columns are the child's own vectors</li>
 *   <li>out, with a filter: Spark batches have no selection vector, so the selected rows are
 *   compacted into fresh vectors, as Velox under Gluten does</li>
 * </ul>
 * An ARRAY&lt;FLOAT&gt; input of a vector similarity is staged into the kernel's vector layout. A
 * row it can't take as it is (a length other than the constant's, a NULL element) is NULL to the
 * kernel, and is then evaluated by Spark itself ({@link RowFallback}): its filter and computed
 * columns are Spark's, raising Spark's error where Spark would.
 */
@CompileStatic
class XolveBatchIterator implements Iterator<ColumnarBatch>, AutoCloseable {
    /** Spark's own evaluation of the node's filter and computed columns, for single rows (made per partition) */
    @CompileStatic
    static interface RowFallback {
        /** the filter, as Spark evaluates it (true without one) */
        boolean select(org.apache.spark.sql.catalyst.InternalRow row)

        /** the computed columns, in output order */
        org.apache.spark.sql.catalyst.InternalRow compute(org.apache.spark.sql.catalyst.InternalRow row)
    }

    /** rows Spark evaluated itself (vectors the kernel couldn't take), for the tests and demos */
    static final AtomicLong rowsBySpark = new AtomicLong()

    static final AtomicLong rowsIn = new AtomicLong(), rowsOut = new AtomicLong(), batches = new AtomicLong(), kernelNanos = new AtomicLong()
    static volatile String lastRanOn = ''

    private final Iterator<ColumnarBatch> input
    private final List<java.nio.file.Path> files
    private final List<String> scanColumns
    private final int scanBatchSize
    private ParquetScan scan
    private DeviceBatch scanned, boundScan
    private boolean done
    private final SparkTranslator.Translation t
    private final String backendName
    private RootAllocator allocator
    private DeviceBatch batch
    private ComputeOperator compute
    private Source source
    private Map<Integer, DeviceColumn> deviceCols
    /** the string predicates' INT inputs (s0, s1...), filled on the host each batch, and their tests */
    private final Map<String, DeviceColumn> hostCols = [:]
    private final Map<String, xolve.expr.HostStringTest> hostTests = [:]
    private WritableColumnVector[] compacted
    private int compactedCapacity
    private int[] selected
    /** as the scan: the scan's Arrow vectors behind {@code in}, which compaction reads directly */
    private FieldVector[] inArrow
    private FieldVector[] arrowTargets

    private final RowFallback fallback
    private int[] patchRows = new int[16]
    private int patchCount

    /** over Spark's batches: stage the kernel's inputs */
    XolveBatchIterator(Iterator<ColumnarBatch> input, SparkTranslator.Translation t, String backendName, RowFallback fallback = null) {
        this.input = input
        this.fallback = fallback
        this.t = t
        this.backendName = backendName
        this.files = null
        this.scanColumns = null
        this.scanBatchSize = 0
    }

    /** as the scan: these files' columns (the scan node's output, by position), decoded by Xolve */
    XolveBatchIterator(List<String> files, List<String> columns, SparkTranslator.Translation t, String backendName, int batchSize) {
        this.input = null
        this.fallback = null
        this.t = t
        this.backendName = backendName
        this.files = files.collect { java.nio.file.Path.of(URI.create(it)) }
        this.scanColumns = columns
        this.scanBatchSize = batchSize
        // a string predicate's column: the scan codes it, so each distinct string is tested once
        t.hostPredicates.values().each { xolve.expr.StrPred p -> codedColumns << columns[SparkTranslator.Translation.position(p)] }
    }

    boolean hasNext() {
        if (input != null) {
            long start = System.nanoTime()
            boolean more = input.hasNext()
            inputNanos.addAndGet(System.nanoTime() - start)
            return more
        }
        if (scanned == null && !done) {
            if (scan == null) openScan()
            long start = System.nanoTime()
            scanned = scan.next()
            scanNanos.addAndGet(System.nanoTime() - start)
            if (scanned == null) done = true
        }
        scanned != null
    }

    private ColumnVector[] stepIn
    /** as the scan: the scan's batch behind the current step */
    private DeviceBatch stepScan
    /** as the scan: string columns the scan also codes (for a partial aggregate's key) */
    private final Set<String> codedColumns = [] as Set
    private DeviceBatch stepOut
    private int stepN

    ColumnarBatch next() {
        step()
        long start = System.nanoTime()
        ColumnarBatch result
        if (t.filter == null) result = assemble(stepIn, stepN)
        else {
            int[] sel = selected == null || selected.length < stepN ? (selected = new int[stepN]) : selected
            result = compact(stepIn, stepN, sel, selectedRows(stepN, sel))
        }
        outputNanos.addAndGet(System.nanoTime() - start)
        rowsOut.addAndGet(result.numRows())
        result
    }

    /**
     * Every batch of the partition through the kernel and into a partial aggregate ({@link SparkPartialAgg}),
     * read in place: no compaction and no output batches, one row per group out.
     */
    Iterator<org.apache.spark.sql.catalyst.InternalRow> aggregate(SparkPartialAgg spec) {
        // as the scan, a single string key passed through from the files: the scan gives its rows
        // scan-wide codes (StringCodes), and the groups are found by code rather than by hashing bytes
        String coded = null
        if (files != null && spec.keys.length == 1 && spec.keyTypes[0] instanceof StringType) {
            int p = t.passthrough[spec.keys[0]]
            if (p >= 0) coded = scanColumns[p]
        }
        if (coded != null && scan == null) codedColumns << coded
        def task = org.apache.spark.TaskContext.get()
        def memory = task == null ? null : new TaskMemory(task.taskMemoryManager())
        if (task != null) task.addTaskCompletionListener({ org.apache.spark.TaskContext t -> memory.release(Long.MAX_VALUE) } as org.apache.spark.util.TaskCompletionListener)
        String byCode = coded
        new Iterator<org.apache.spark.sql.catalyst.InternalRow>() {
            private Iterator<org.apache.spark.sql.catalyst.InternalRow> rows
            private boolean more = true
            /** a group's part of the memory, given back as the groups go out, some at a time */
            private long share
            private int out

            boolean hasNext() {
                while (rows == null || !rows.hasNext()) {
                    if (!more) return false
                    boolean first = rows == null
                    def state = spec.newState()
                    memory?.release(Long.MAX_VALUE)          // the last lot has gone
                    more = addBatches(state, byCode, memory)
                    memory?.release(0L)
                    share = state.size == 0 ? 0L : state.bytes.intdiv(state.size) as long
                    // a global aggregate has a row for no input, once
                    rows = first || state.size > 0 && state.rowsIn > 0 ? state.rows() : Collections.<org.apache.spark.sql.catalyst.InternalRow> emptyIterator()
                }
                true
            }

            org.apache.spark.sql.catalyst.InternalRow next() {
                if (!hasNext()) throw new NoSuchElementException()
                if ((++out & 1023) == 0) memory?.release(share * 1024L)
                rows.next()
            }
        }
    }

    /** times a partial aggregate put its groups out early, for want of memory */
    static final AtomicLong groupsPutOut = new AtomicLong()

    /** batches into the groups until there are no more (false), or no memory for more groups (true) */
    private boolean addBatches(SparkPartialAgg.State state, String coded, TaskMemory memory) {
        int arity = t.passthrough.size()
        ColumnVector[] cols = new ColumnVector[arity]
        FieldVector[] arrow = new FieldVector[arity]
        while (hasNext()) {
            step()
            long start = System.nanoTime()
            int n = stepN, k = n
            int[] sel = null
            if (t.filter != null) {
                sel = selected == null || selected.length < n ? (selected = new int[n]) : selected
                k = selectedRows(n, sel)
            }
            for (int j = 0; j < arity; j++) {
                int p = t.passthrough[j]
                arrow[j] = p >= 0 ? (inArrow != null ? inArrow[p] : null) : computedVector(j)
                cols[j] = p >= 0 ? stepIn[p] : computedColumn(j)
            }
            state.add(cols, arrow, coded == null ? null : stepScan.stringCodes[coded], sel, k)
            outputNanos.addAndGet(System.nanoTime() - start)
            rowsOut.addAndGet(k)
            if (memory != null && !memory.use(state.grown()) && state.size > 0) {
                groupsPutOut.incrementAndGet()
                return true
            }
        }
        false
    }

    /**
     * Every batch of the partition through the kernel, less the rows that can't be among the best k
     * ({@link SparkTopK}), for Spark's ORDER BY ... LIMIT above. A batch can come out empty.
     */
    Iterator<ColumnarBatch> best(SparkTopK spec) {
        def bar = spec.newBar()
        def batches = this
        new Iterator<ColumnarBatch>() {
            boolean hasNext() { batches.hasNext() }

            ColumnarBatch next() { batches.nextBest(spec, bar) }
        }
    }

    private ColumnarBatch nextBest(SparkTopK spec, SparkTopK.Bar bar) {
        step()
        long start = System.nanoTime()
        int n = stepN
        int[] sel = selected == null || selected.length < n ? (selected = new int[n]) : selected
        int k = selectedRows(n, sel)
        int p = t.passthrough[spec.column]
        FieldVector arrow = p >= 0 ? (inArrow != null ? inArrow[p] : null) : computedVector(spec.column)
        k = bar.keep(p >= 0 ? stepIn[p] : computedColumn(spec.column), arrow, sel, k)
        def result = compact(stepIn, n, sel, k)
        outputNanos.addAndGet(System.nanoTime() - start)
        rowsOut.addAndGet(k)
        result
    }

    // ---- what the current step computed: the kernel's output, or Spark's for a batch it couldn't take (bySpark)

    /** computed column j's Arrow vector, or null if Spark evaluated the batch */
    private FieldVector computedVector(int j) { bySpark ? null : stepOut.vector("o$j".toString()) }

    private ColumnVector computedColumn(int j) {
        if (bySpark) return sparkColumns[j]
        def v = stepOut.vector("o$j".toString())
        t.outputTypes[j] instanceof DecimalType ? new Unscaled(v) : new Borrowed(v)
    }

    private int selectedRows(int n, int[] sel) {
        if (!bySpark) return selectedRows(stepOut, n, sel)
        System.arraycopy(sparkSelected, 0, sel, 0, sparkCount)
        sparkCount
    }

    /** batches whose DECIMAL arithmetic might not fit 64 bits, evaluated by Spark, for the tests and demos */
    static final AtomicLong batchesBySpark = new AtomicLong()

    /** the current batch was too large for 64-bit arithmetic: Spark's own columns, and the rows its filter kept */
    private boolean bySpark
    private WritableColumnVector[] sparkColumns
    private int[] sparkSelected = new int[0]
    private int sparkCount

    private void evaluateBySpark(ColumnarBatch sparkBatch, int n) {
        if (fallback == null) throw new IllegalStateException('DECIMAL values too large for 64 bits, and no Spark evaluation to hand them to')
        int arity = t.passthrough.size()
        sparkColumns?.each { it?.close() }
        sparkColumns = new WritableColumnVector[arity]
        for (int j = 0; j < arity; j++) if (t.passthrough[j] < 0) sparkColumns[j] = new OnHeapColumnVector(Math.max(1, n), t.outputTypes[j])
        if (sparkSelected.length < n) sparkSelected = new int[n]
        sparkCount = 0
        for (int r = 0; r < n; r++) {
            def row = sparkBatch.getRow(r)
            if (t.filter != null && !fallback.select(row)) continue
            sparkSelected[sparkCount++] = r
            if (t.computed.isEmpty()) continue
            def values = fallback.compute(row)
            int c = 0
            for (int j = 0; j < arity; j++) {
                def to = sparkColumns[j]
                if (to == null) continue
                def type = t.outputTypes[j]
                if (values.isNullAt(c)) to.putNull(r)
                else if (type instanceof DecimalType) to.putDecimal(r, values.getDecimal(c, ((DecimalType) type).precision(), ((DecimalType) type).scale()), ((DecimalType) type).precision())
                else if (type instanceof FloatType) to.putFloat(r, values.getFloat(c))
                else if (type instanceof DoubleType) to.putDouble(r, values.getDouble(c))
                else if (type instanceof LongType || type instanceof TimestampType || type instanceof TimestampNTZType) to.putLong(r, values.getLong(c))
                else if (type instanceof IntegerType || type instanceof DateType) to.putInt(r, values.getInt(c))
                else if (type instanceof BooleanType) to.putBoolean(r, values.getBoolean(c))
                else throw new IllegalStateException("a computed column of type $type")
                c++
            }
        }
        batchesBySpark.incrementAndGet()
        rowsBySpark.addAndGet(n)
    }

    /** by kernel input, the largest magnitude in the current batch, where 64-bit arithmetic needs to know */
    private final Map<String, Double> largest = [:]

    /** whether this batch's 64-bit arithmetic can't overflow */
    private boolean fits() {
        if (t.filter != null && !LongBounds.fits(t.filter, largest)) return false
        for (Expr e : t.computed.values()) if (!LongBounds.fits(e, largest)) return false
        true
    }

    private static double largestDate(DeviceColumn dc, int n) {
        def seg = ((IntArray) dc.values).segment
        boolean nulls = dc.vector.nullCount > 0
        int most = 0, least = 0
        for (int r = 0; r < n; r++) {
            if (nulls && dc.vector.isNull(r)) continue
            int v = seg.getAtIndex(ValueLayout.JAVA_INT, r)
            most = Math.max(most, v)
            least = Math.min(least, v)
        }
        Math.max((double) most, -(double) least)
    }

    private static double largest(DeviceColumn dc, int n) {
        if (dc.kernelType != 'long') return 2147483648d
        def seg = ((LongArray) dc.values).segment
        boolean nulls = dc.vector.nullCount > 0
        long most = 0L, least = 0L
        for (int r = 0; r < n; r++) {
            if (nulls && dc.vector.isNull(r)) continue
            long v = seg.getAtIndex(ValueLayout.JAVA_LONG, r)
            most = Math.max(most, v)
            least = Math.min(least, v)
        }
        Math.max((double) most, -(double) least)
    }

    /** the filter's selected row numbers, a byte of the bitmap at a time */
    private static int selectedRows(DeviceBatch out, int n, int[] sel) {
        if (out.selection == null) { for (int r = 0; r < n; r++) sel[r] = r; return n }
        def bits = MemorySegment.ofAddress(out.selection.buf.memoryAddress() + DeviceColumn.HEADER).reinterpret((n + 7) >> 3)
        int k = 0
        for (int b = 0; b < (n + 7) >> 3; b++) {
            int x = bits.get(ValueLayout.JAVA_BYTE, b) & 0xff
            while (x != 0) {
                int r = (b << 3) + Integer.numberOfTrailingZeros(x)
                if (r < n) sel[k++] = r
                x &= x - 1
            }
        }
        k
    }

    /** the next batch through the kernel: its inputs, the kernel's output and the row count */
    private void step() {
        ColumnVector[] in
        int n
        ColumnarBatch sparkBatch = null
        if (input != null) {
            long arrived = System.nanoTime()
            def batch = input.next()
            long staging = System.nanoTime()
            inputNanos.addAndGet(staging - arrived)
            sparkBatch = batch
            n = batch.numRows()
            if (batch.numCols() > 0) inputVectors << batch.column(0).getClass().simpleName
            if (this.batch == null || this.batch.capacity < n) open(Math.max(n, 4096))
            patchCount = 0
            deviceCols.each { Integer idx, DeviceColumn dc ->
                if (DeviceColumn.isVector(dc.field)) stageVectors(batch.column(idx), dc, n)
                else if (idx in t.nullTests) stageValidity(batch.column(idx), dc, n)
                else if (t.inputTypes[idx] instanceof DecimalType) {
                    MemorySegment.copy(unscaledValues(batch.column(idx), n, (DecimalType) t.inputTypes[idx]), 0, ((LongArray) dc.values).segment, ValueLayout.JAVA_LONG, 0, n)
                    stageValidity(batch.column(idx), dc, n)
                } else stage(batch.column(idx), dc, n)
            }
            hostTests.each { String name, xolve.expr.HostStringTest test ->
                def cv = batch.column(SparkTranslator.Translation.position(test.matcher.pred))
                def arrow = cv instanceof org.apache.spark.sql.vectorized.ArrowColumnVector ? ((org.apache.spark.sql.vectorized.ArrowColumnVector) cv).valueVector : null
                // an Arrow string column (Spark's Arrow cache): its bytes read in place, no UTF8String per row
                if (arrow instanceof org.apache.arrow.vector.VarCharVector) test.fill((org.apache.arrow.vector.VarCharVector) arrow, null, null, hostCols[name], n)
                else if (cv instanceof WritableColumnVector && ((WritableColumnVector) cv).hasDictionary()) {
                    // Spark's Parquet reader leaves a dictionary page's strings as codes: each distinct one is tested once a batch
                    int[] codes = ((WritableColumnVector) cv).dictionaryIds.getInts(0, n)
                    if (cv.hasNull()) for (int r = 0; r < n; r++) if (cv.isNullAt(r)) codes[r] = -1
                    test.fillCoded(codes, new Utf8Bytes(cv), hostCols[name], n)
                }
                else test.fill(new Utf8Bytes(cv), hostCols[name], n)
            }
            this.batch.rowCount = n
            stageNanos.addAndGet(System.nanoTime() - staging)
            in = (0..<batch.numCols()).collect { int i -> batch.column(i) } as ColumnVector[]
        } else {
            if (!hasNext()) throw new NoSuchElementException()
            n = scanned.rowCount
            if (scanned !== boundScan) { bindScan(scanned); boundScan = scanned }
            inArrow = scanColumns.collect { String c -> scanned.vector(c) } as FieldVector[]
            hostTests.each { String name, xolve.expr.HostStringTest test ->
                String c = scanColumns[SparkTranslator.Translation.position(test.matcher.pred)]
                test.fill((org.apache.arrow.vector.VarCharVector) scanned.vector(c), scanned.stringCodes[c], null, hostCols[name], n)
            }
            in = inArrow.collect { FieldVector v -> (ColumnVector) new Borrowed(v) } as ColumnVector[]
            stepScan = scanned
            scanned = null
        }
        bySpark = false
        if (t.exact) {
            if (sparkBatch == null) throw new IllegalStateException('64-bit arithmetic over files Xolve scans itself')
            deviceCols.each { Integer idx, DeviceColumn dc -> if (dc.kernelType in ['int', 'long'] && !(idx in t.nullTests)) largest.put(SparkTranslator.Translation.col(idx), t.inputTypes[idx] instanceof DateType ? largestDate(dc, n) : largest(dc, n)) }
            if (!fits()) {
                bySpark = true
                evaluateBySpark(sparkBatch, n)
                batches.incrementAndGet()
                rowsIn.addAndGet(n)
                stepIn = in; stepOut = null; stepN = n
                return
            }
        }
        source.armed = true
        long start = System.nanoTime()
        DeviceBatch out = compute.next()
        kernelNanos.addAndGet(System.nanoTime() - start)
        if (sparkBatch != null && patchCount > 0) patch(sparkBatch, out, n)
        lastRanOn = compute.stats.detail
        batches.incrementAndGet()
        rowsIn.addAndGet(n)
        stepIn = in; stepOut = out; stepN = n
    }

    /** a string column's bytes by row, null for NULL: a class, as a Groovy closure costs more than the test it feeds */
    @CompileStatic
    private static final class Utf8Bytes implements java.util.function.IntFunction<byte[]> {
        private final ColumnVector cv

        Utf8Bytes(ColumnVector cv) { this.cv = cv }

        byte[] apply(int r) { cv.isNullAt(r) ? (byte[]) null : cv.getUTF8String(r).getBytes() }
    }

    static final AtomicLong scanNanos = new AtomicLong(), outputNanos = new AtomicLong()
    /** over Spark's batches: waiting for the child (its scan decodes then), and copying the kernel's inputs */
    static final AtomicLong inputNanos = new AtomicLong(), stageNanos = new AtomicLong()
    /** the classes of the column vectors Spark handed over (ArrowColumnVector from an Arrow cache, say), for the demos */
    static final Set<String> inputVectors = java.util.concurrent.ConcurrentHashMap.newKeySet()
    /** columns staged buffer to buffer from Arrow vectors (the demos' counter) */
    static final AtomicLong arrowStaged = new AtomicLong()

    private void openScan() {
        allocator = new RootAllocator()
        scan = new ParquetScan(files, scanColumns, allocator, scanBatchSize)
        scan.codedColumns = codedColumns
    }

    /** the kernel reads the scan's own buffers, under the translator's column names */
    private void bindScan(DeviceBatch scanBatch) {
        compute?.close()
        batch = new DeviceBatch(scanBatch.capacity)
        t.deviceInputs.keySet().each { Integer i ->
            batch.alias(SparkTranslator.Translation.col(i), scanBatch.device(scanColumns[i]))
        }
        closeHost()
        addHost(scanBatch.capacity, false)
        source = new Source(batch, batch.columnNames.collectEntries { String c -> [c, batch.device(c).field] } as Map<String, Field>)
        compute = new ComputeOperator(source, t.filter, t.computed ?: null, backend(), allocator)
        compacted = null
        arrowTargets?.each { it?.close() }
        arrowTargets = null
        def scanBatchRef = scanBatch
        batch.rowCount = scanBatchRef.rowCount
        source.batchRows = { -> scanBatchRef.rowCount }
    }

    /** spark.xolve.flushTiny, which Spark hands to its tasks with the session's other settings; or the JVM's own (TornadoBackend) */
    static boolean flushTiny() {
        Boolean.parseBoolean(org.apache.spark.sql.internal.SQLConf.get().getConfString('spark.xolve.flushTiny', System.getProperty('xolve.flushTiny', 'false')))
    }

    private Backend backend() {
        // the planner decided (XolvePlanning): the cost floor and drift (spark.xolve.allowDrift) are settled
        backendName == 'cpu' ? new CpuBackend() : new TornadoBackend(minCostForGpu: 0, allowDrift: true, flushTiny: flushTiny())
    }

    private void open(int capacity) {
        close()
        capacity = (capacity + 7) & ~7
        allocator = new RootAllocator()
        batch = new DeviceBatch(capacity)
        deviceCols = [:]
        t.deviceSchema().each { String name, Field f ->
            deviceCols[name.substring(1) as int] = batch.addDevice(new DeviceColumn(allocator, f, capacity))
        }
        addHost(capacity, true)
        source = new Source(batch, t.deviceSchema() + t.hostSchema())
        compute = new ComputeOperator(source, t.filter, t.computed ?: null, backend(), allocator)
        compacted = null
        arrowTargets = null   // closed with the old allocator by close()
    }

    /** the host predicates' INT inputs, in the batch: owned by it (over Spark's batches), or by this iterator (as the scan) */
    private void addHost(int capacity, boolean owned) {
        t.hostSchema().each { String name, Field f ->
            def dc = new DeviceColumn(allocator, f, capacity)
            if (owned) batch.addDevice(dc) else { batch.alias(name, dc); hostCols.put(name + '#owned', dc) }
            hostCols[name] = dc
            if (!hostTests.containsKey(name)) hostTests[name] = new xolve.expr.HostStringTest(t.hostPredicates[name])
        }
    }

    /** as the scan, the host inputs this iterator owns */
    private void closeHost() {
        hostCols.findAll { String k, DeviceColumn v -> k.endsWith('#owned') }.values().each { it.close() }
        hostCols.clear()
    }

    /**
     * One bulk copy per column into the device-visible buffer, then the validity bits. An Arrow
     * vector (Spark's Arrow cache, ArrowCachedBatchSerializer, or any Arrow-backed source) is copied
     * buffer to buffer: its data and its validity bitmap, two memory copies.
     */
    private static void stage(ColumnVector cv, DeviceColumn dc, int n) {
        if (cv instanceof org.apache.spark.sql.vectorized.ArrowColumnVector) {
            def av = ((org.apache.spark.sql.vectorized.ArrowColumnVector) cv).valueVector
            if (av instanceof org.apache.arrow.vector.BaseFixedWidthVector && ((org.apache.arrow.vector.BaseFixedWidthVector) av).typeWidth == (dc.kernelType in ['double', 'long'] ? 8 : 4)) {
                def src = (org.apache.arrow.vector.BaseFixedWidthVector) av
                dc.vector.dataBuffer.setBytes(0, src.dataBuffer, 0, (long) n * src.typeWidth)
                dc.vector.validityBuffer.setBytes(0, src.validityBuffer, 0, (long) ((n + 7) >> 3))
                dc.valueCount = n
                arrowStaged.incrementAndGet()
                return
            }
        }
        switch (dc.kernelType) {
            case 'float': MemorySegment.copy(cv.getFloats(0, n), 0, ((FloatArray) dc.values).segment, ValueLayout.JAVA_FLOAT, 0, n); break
            case 'double': MemorySegment.copy(cv.getDoubles(0, n), 0, ((DoubleArray) dc.values).segment, ValueLayout.JAVA_DOUBLE, 0, n); break
            case 'long': MemorySegment.copy(cv.getLongs(0, n), 0, ((LongArray) dc.values).segment, ValueLayout.JAVA_LONG, 0, n); break
            default: MemorySegment.copy(cv.getInts(0, n), 0, ((IntArray) dc.values).segment, ValueLayout.JAVA_INT, 0, n)
        }
        stageValidity(cv, dc, n)
    }

    /** the validity bits alone: all a column needs when only IS [NOT] NULL is asked of it */
    private static void stageValidity(ColumnVector cv, DeviceColumn dc, int n) {
        dc.vector.validityBuffer.setOne(0, (n + 7) >> 3)
        if (cv.hasNull()) for (int i = 0; i < n; i++) if (cv.isNullAt(i)) dc.setNull(i)
        dc.valueCount = n
    }

    /**
     * An ARRAY<FLOAT> column into the kernel's vector layout (row r's floats at r * dim). A NULL array
     * is NULL; an array of another length, or with a NULL element, is NULL to the kernel too, and the
     * row is left for Spark ({@link #patch}).
     */
    private void stageVectors(ColumnVector cv, DeviceColumn dc, int n) {
        int dim = dc.dim
        def seg = ((FloatArray) dc.values).segment
        dc.vector.validityBuffer.setOne(0, (n + 7) >> 3)
        // Spark's own vectors say whether any element is NULL; otherwise each array is checked
        def data = cv instanceof WritableColumnVector ? ((WritableColumnVector) cv).arrayData() : null
        boolean elementNulls = data == null || data.hasNull()
        for (int r = 0; r < n; r++) {
            if (cv.isNullAt(r)) { dc.setNull(r); continue }
            float[] v
            if (data != null) {
                if (((WritableColumnVector) cv).getArrayLength(r) != dim) { bad(dc, r); continue }
                int offset = ((WritableColumnVector) cv).getArrayOffset(r)
                if (elementNulls && anyNull(data, offset, dim)) { bad(dc, r); continue }
                v = data.getFloats(offset, dim)
            } else {
                def a = cv.getArray(r)
                if (a.numElements() != dim) { bad(dc, r); continue }
                boolean nulls = false
                for (int j = 0; j < dim && !nulls; j++) nulls = a.isNullAt(j)
                if (nulls) { bad(dc, r); continue }
                v = a.toFloatArray()
            }
            MemorySegment.copy(v, 0, seg, ValueLayout.JAVA_FLOAT, (long) r * dim * 4L, dim)
        }
        dc.valueCount = n
    }

    private static boolean anyNull(ColumnVector data, int offset, int dim) {
        for (int j = 0; j < dim; j++) if (data.isNullAt(offset + j)) return true
        false
    }

    /** a row the kernel can't take: NULL to it, and evaluated by Spark after the kernel */
    private void bad(DeviceColumn dc, int r) {
        dc.setNull(r)
        if (patchCount > 0 && patchRows[patchCount - 1] == r) return   // two vector columns, one row
        if (patchCount == patchRows.length) patchRows = Arrays.copyOf(patchRows, patchCount * 2)
        patchRows[patchCount++] = r
    }

    /**
     * The rows left for Spark: its filter decides the selection bit, and for a selected row its
     * computed columns overwrite the kernel's. Spark raises its own errors (VECTOR_DIMENSION_MISMATCH)
     * for exactly the rows it evaluates.
     */
    private void patch(ColumnarBatch sparkBatch, DeviceBatch out, int n) {
        if (fallback == null) throw new IllegalStateException('vectors the kernel cannot take, and no Spark evaluation to hand them to')
        int[] rows = patchRows
        if (deviceCols.count { Integer i, DeviceColumn dc -> DeviceColumn.isVector(dc.field) } > 1) {
            rows = Arrays.copyOf(patchRows, patchCount)
            Arrays.sort(rows)
        }
        int previous = -1
        for (int p = 0; p < patchCount; p++) {
            int r = rows[p]
            if (r == previous) continue
            previous = r
            def row = sparkBatch.getRow(r)
            boolean keep = t.filter == null || fallback.select(row)
            if (t.filter != null && out.selection != null) out.selection.set(r, keep)
            rowsBySpark.incrementAndGet()
            if (!keep || t.computed.isEmpty()) continue
            def values = fallback.compute(row)
            int c = 0
            for (int j = 0; j < t.passthrough.size(); j++) {
                if (t.passthrough[j] >= 0) continue
                def v = out.vector("o$j".toString())
                if (values.isNullAt(c)) v.setNull(r)
                else if (v instanceof org.apache.arrow.vector.Float4Vector) ((org.apache.arrow.vector.Float4Vector) v).set(r, values.getFloat(c))
                else if (v instanceof org.apache.arrow.vector.Float8Vector) ((org.apache.arrow.vector.Float8Vector) v).set(r, values.getDouble(c))
                else if (v instanceof IntVector) ((IntVector) v).set(r, t.outputTypes[j] instanceof BooleanType ? (values.getBoolean(c) ? 1 : 0) : values.getInt(c))
                else if (v instanceof org.apache.arrow.vector.BigIntVector) ((org.apache.arrow.vector.BigIntVector) v).set(r, values.getLong(c))
                else throw new IllegalStateException("a computed column of ${v.class.simpleName}")
                c++
            }
        }
    }

    /** no filter: computed columns are Arrow vectors over Xolve's buffers, the rest are the child's */
    private ColumnarBatch assemble(ColumnVector[] in, int n) {
        int arity = t.passthrough.size()
        ColumnVector[] cols = new ColumnVector[arity]
        def targets = t.outputTypes.any { it instanceof BooleanType } ? vectors(n) : null
        for (int j = 0; j < arity; j++) {
            int p = t.passthrough[j]
            if (p >= 0) { cols[j] = in[p]; continue }
            cols[j] = t.outputTypes[j] instanceof BooleanType && !bySpark ? booleans((IntVector) computedVector(j), targets[j], n) : computedColumn(j)
        }
        new ColumnarBatch(cols, n)
    }

    /** booleans are kept as int 0/1 by the kernel: Spark needs a boolean vector */
    private static ColumnVector booleans(IntVector v, WritableColumnVector target, int n) {
        for (int r = 0; r < n; r++) {
            if (v.isNull(r)) target.putNull(r) else target.putBoolean(r, v.get(r) != 0)
        }
        target
    }

    /** these rows (sel[0..k), of a batch of n) of every output column, each copied in one tight loop */
    private ColumnarBatch compact(ColumnVector[] in, int n, int[] sel, int k) {
        int arity = t.passthrough.size()
        def targets = vectors(n)
        if (arrowTargets == null) arrowTargets = new FieldVector[arity]
        ColumnVector[] cols = new ColumnVector[arity]
        for (int j = 0; j < arity; j++) {
            int p = t.passthrough[j]
            FieldVector arrow = p >= 0 ? (inArrow != null ? inArrow[p] : null) : computedVector(j)
            if (arrow != null && Compaction.supports(arrow)) {
                // Arrow in, Arrow out: compacted on raw memory
                if (arrowTargets[j] == null) arrowTargets[j] = Compaction.target(arrow, t.outputTypes[j] instanceof BooleanType, batch.capacity)
                Compaction.compact(arrow, sel, k, arrowTargets[j])
                cols[j] = p < 0 && t.outputTypes[j] instanceof DecimalType ? new Unscaled(arrowTargets[j]) : new Borrowed(arrowTargets[j])
            } else {
                ColumnVector src = p >= 0 ? in[p] : computedColumn(j)
                copyColumn(src, sel, k, targets[j], t.outputTypes[j], p < 0 && !bySpark)
                cols[j] = targets[j]
            }
        }
        new ColumnarBatch(cols, k)
    }

    private static void copyColumn(ColumnVector src, int[] sel, int k, WritableColumnVector dst, DataType dt, boolean computed) {
        boolean nulls = src.hasNull()
        switch (dt) {
            case FloatType:
                for (int i = 0; i < k; i++) { int r = sel[i]; if (nulls && src.isNullAt(r)) dst.putNull(i) else dst.putFloat(i, src.getFloat(r)) }
                break
            case DoubleType:
                for (int i = 0; i < k; i++) { int r = sel[i]; if (nulls && src.isNullAt(r)) dst.putNull(i) else dst.putDouble(i, src.getDouble(r)) }
                break
            case IntegerType:
            case DateType:
                for (int i = 0; i < k; i++) { int r = sel[i]; if (nulls && src.isNullAt(r)) dst.putNull(i) else dst.putInt(i, src.getInt(r)) }
                break
            case LongType:
            case TimestampType:
            case TimestampNTZType:
                for (int i = 0; i < k; i++) { int r = sel[i]; if (nulls && src.isNullAt(r)) dst.putNull(i) else dst.putLong(i, src.getLong(r)) }
                break
            case DecimalType:
                // Spark's own vectors hold a decimal of up to 18 digits unscaled, as an int or a long
                int digits = ((DecimalType) dt).precision(), scale = ((DecimalType) dt).scale()
                if (src instanceof WritableColumnVector && digits <= Decimal.MAX_INT_DIGITS()) {
                    for (int i = 0; i < k; i++) { int r = sel[i]; if (nulls && src.isNullAt(r)) dst.putNull(i) else dst.putInt(i, src.getInt(r)) }
                } else if (src instanceof WritableColumnVector && digits <= Decimal.MAX_LONG_DIGITS()) {
                    for (int i = 0; i < k; i++) { int r = sel[i]; if (nulls && src.isNullAt(r)) dst.putNull(i) else dst.putLong(i, src.getLong(r)) }
                } else {
                    for (int i = 0; i < k; i++) { int r = sel[i]; if (src.isNullAt(r)) dst.putNull(i) else dst.putDecimal(i, src.getDecimal(r, digits, scale), digits) }
                }
                break
            default:
                for (int i = 0; i < k; i++) copy(src, sel[i], dst, i, dt, computed)
        }
    }

    private WritableColumnVector[] vectors(int n) {
        if (compacted == null || compactedCapacity < n) {
            compacted?.each { it.close() }
            compactedCapacity = Math.max(n, batch.capacity)
            compacted = t.outputTypes.collect { DataType dt -> (WritableColumnVector) new OnHeapColumnVector(compactedCapacity, dt) } as WritableColumnVector[]
        }
        compacted.each { it.reset() }
        compacted
    }

    private static void copy(ColumnVector src, int r, WritableColumnVector dst, int k, DataType dt, boolean computed) {
        if (src.isNullAt(r)) { dst.putNull(k); return }
        switch (dt) {
            case BooleanType: dst.putBoolean(k, computed ? src.getInt(r) != 0 : src.getBoolean(r)); break
            case ByteType: dst.putByte(k, src.getByte(r)); break
            case ShortType: dst.putShort(k, src.getShort(r)); break
            case IntegerType:
            case DateType: dst.putInt(k, src.getInt(r)); break
            case LongType:
            case TimestampType:
            case TimestampNTZType: dst.putLong(k, src.getLong(r)); break
            case FloatType: dst.putFloat(k, src.getFloat(r)); break
            case DoubleType: dst.putDouble(k, src.getDouble(r)); break
            case StringType: byte[] b = src.getUTF8String(r).getBytes(); dst.putByteArray(k, b, 0, b.length); break
            default: throw new IllegalStateException("can't compact $dt")
        }
    }

    void close() {
        sparkColumns?.each { it?.close() }
        sparkColumns = null
        compacted?.each { it.close() }
        arrowTargets?.each { it?.close() }
        arrowTargets = null
        compute?.close()
        if (scan != null) {
            closeHost()
            batch = null          // the scan's columns, aliased: the scan closes them
            scan.close()
            scan = null
        }
        batch?.close()
        allocator?.close()
        compacted = null; compute = null; batch = null; allocator = null
    }

    /**
     * An ArrowColumnVector over one of Xolve's output vectors. Spark closes each batch after using it,
     * which would release the vector; Xolve reuses it for the next batch, so close does nothing.
     */
    @CompileStatic
    static class Borrowed extends ArrowColumnVector {
        Borrowed(FieldVector v) { super(v) }

        void close() {}
    }

    /** DECIMALs held as their unscaled values in a BIGINT vector, of whatever type Spark gives them */
    @CompileStatic
    static class Unscaled extends Borrowed {
        Unscaled(FieldVector v) { super(v) }

        Decimal getDecimal(int r, int precision, int scale) { isNullAt(r) ? null : Decimal.createUnsafe(getLong(r), precision, scale) }
    }

    /** a DECIMAL of at most 18 digits, as its unscaled value: Spark's own vectors hold an int or a long */
    static long unscaled(ColumnVector cv, int r, DecimalType type) {
        cv instanceof WritableColumnVector ? (type.precision() <= Decimal.MAX_INT_DIGITS() ? (long) cv.getInt(r) : cv.getLong(r)) :
                cv.getDecimal(r, type.precision(), type.scale()).toUnscaledLong()
    }

    /** the unscaled values of n rows of a DECIMAL column of at most 18 digits (anything where NULL) */
    static long[] unscaledValues(ColumnVector cv, int n, DecimalType type) {
        if (cv instanceof WritableColumnVector && type.precision() > Decimal.MAX_INT_DIGITS()) return cv.getLongs(0, n)
        long[] v = new long[n]
        if (cv instanceof WritableColumnVector) {
            int[] narrow = cv.getInts(0, n)
            for (int r = 0; r < n; r++) v[r] = narrow[r]
        } else for (int r = 0; r < n; r++) if (!cv.isNullAt(r)) v[r] = cv.getDecimal(r, type.precision(), type.scale()).toUnscaledLong()
        v
    }

    @CompileStatic
    static class Source implements Operator {
        final DeviceBatch batch
        final Map<String, Field> outputFields
        final Stats stats = new Stats('SparkBatch')
        boolean armed
        /** as the scan: the row count of the scan's current batch */
        Closure<Integer> batchRows

        Source(DeviceBatch batch, Map<String, Field> fields) { this.batch = batch; this.outputFields = fields }

        DeviceBatch next() {
            if (!armed) return null
            armed = false
            if (batchRows != null) batch.rowCount = batchRows()
            batch
        }

        List<Operator> getChildren() { [] }

        void close() {}
    }
}
