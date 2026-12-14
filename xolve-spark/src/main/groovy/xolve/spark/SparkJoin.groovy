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
import groovy.transform.EqualsAndHashCode
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.types.*
import org.apache.spark.sql.vectorized.ArrowColumnVector
import org.apache.spark.sql.vectorized.ColumnVector
import org.apache.spark.sql.vectorized.ColumnarBatch
import xolve.Query
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.memory.Compaction
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.ops.JoinTable
import xolve.ops.Operator

import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout
import java.nio.charset.StandardCharsets

/**
 * Spark's broadcast hash join on Xolve ({@code XolveJoinExec}): the broadcast side becomes a
 * {@link JoinTable} on each executor (read from Spark's own broadcast relation), and each partition
 * of the streamed side is joined by Xolve's join pipeline, the probe in kernels, with BIGINT, string
 * and composite keys, and one-to-many matches, as {@code Query.join} does them.
 */
@CompileStatic
class SparkJoin {
    /** what an accepted join needs on the executors (serializable, it travels with the plan) */
    @CompileStatic
    @EqualsAndHashCode
    static class Spec implements Serializable {
        List<DataType> probeTypes = [], buildTypes = []
        List<Integer> probeKeys = [], buildKeys = []
        /** inner, left, semi or anti (Xolve's: the probe side is the streamed one) */
        String type
        /** one INT key on both sides: probed directly, else keys are mapped to ids */
        boolean direct
        /** per output column: p<i> (streamed column i) or b<j> (build column j) */
        List<String> outputs = []
        List<DataType> outputTypes = []
        String text

        String toString() { text }
    }

    static String probe(int i) { "p$i" }

    static String build(int j) { "b$j" }

    /** the Arrow field Xolve holds a Spark column in, or null if it can't */
    static Field field(String name, DataType t) {
        if (t instanceof IntegerType) return DeviceColumn.int32(name)
        if (t instanceof DateType) return DeviceColumn.date32(name)
        if (t instanceof FloatType) return DeviceColumn.float4(name)
        if (t instanceof DoubleType) return DeviceColumn.float8(name)
        // a DECIMAL of up to 18 digits travels as its unscaled value
        if (t instanceof LongType || t instanceof DecimalType && ((DecimalType) t).precision() <= Decimal.MAX_LONG_DIGITS()) return new Field(name, FieldType.nullable(new ArrowType.Int(64, true)), null)
        if (t instanceof StringType) return new Field(name, FieldType.nullable(ArrowType.Utf8.INSTANCE), null)
        null
    }

    private static boolean keyType(DataType t) {
        t instanceof IntegerType || t instanceof LongType || t instanceof StringType || t instanceof ShortType || t instanceof ByteType
    }

    /**
     * The decision for one BroadcastHashJoinExec: a Spec, or a SparkTranslator.Refused with the reason.
     * {@code joinType} is Spark's JoinType's name (Inner, LeftOuter, RightOuter, LeftSemi, LeftAnti...).
     */
    static Spec decide(String joinType, boolean buildRight, List<Expression> streamedKeys, List<Expression> buildKeys,
                       boolean hasCondition, boolean nullAware, boolean streamedColumnar,
                       List<Attribute> streamed, List<Attribute> buildSide, List<Attribute> output) {
        def refuse = { String why -> throw new SparkTranslator.Refused(why) }
        if (!streamedColumnar) refuse('the streamed side is not columnar')
        if (hasCondition) refuse('a join condition besides the keys')
        String type
        switch (joinType) {
            case 'Inner': type = 'inner'; break
            case 'LeftOuter': if (buildRight) type = 'left'; break
            case 'RightOuter': if (!buildRight) type = 'left'; break
            case 'LeftSemi': if (buildRight) type = 'semi'; break
            case 'LeftAnti': if (buildRight && !nullAware) type = 'anti'; break
        }
        if (type == null) refuse("a ${nullAware ? 'null-aware ' : ''}$joinType join building the ${buildRight ? 'right' : 'left'} side")
        def spec = new Spec(type: type)
        streamed.each { Attribute a -> spec.probeTypes << a.dataType() }
        buildSide.each { Attribute a -> spec.buildTypes << a.dataType() }
        def position = { Expression k, List<Attribute> side, String which ->
            if (!(k instanceof AttributeReference)) refuse("a $which key that is an expression: ${k.sql()}")
            int i = side.findIndexOf { Attribute a -> a.exprId() == ((AttributeReference) k).exprId() }
            if (i < 0) refuse("an unbound $which key ${k.sql()}")
            if (!keyType(k.dataType())) refuse("a key of type ${k.dataType().simpleString()}")
            i
        }
        streamedKeys.each { spec.probeKeys << (int) position(it, streamed, 'streamed') }
        buildKeys.each { spec.buildKeys << (int) position(it, buildSide, 'build') }
        if (streamedKeys.size() != buildKeys.size()) refuse('keys of different lengths')
        (0..<streamedKeys.size()).each { int k ->
            if ((streamedKeys[k].dataType() instanceof StringType) != (buildKeys[k].dataType() instanceof StringType)) refuse('a string key against a number')
        }
        spec.direct = streamedKeys.size() == 1 && streamedKeys[0].dataType() instanceof IntegerType && buildKeys[0].dataType() instanceof IntegerType
        streamed.each { Attribute a -> if (field('x', a.dataType()) == null) refuse("a streamed column ${a.name()} of type ${a.dataType().simpleString()}") }
        output.each { Attribute a ->
            spec.outputTypes << a.dataType()
            int i = streamed.findIndexOf { Attribute s -> s.exprId() == a.exprId() }
            if (i >= 0) { spec.outputs << probe(i); return }
            int j = buildSide.findIndexOf { Attribute b -> b.exprId() == a.exprId() }
            if (j < 0) refuse("an output column ${a.name()} from neither side")
            if (field('x', a.dataType()) == null) refuse("a build column ${a.name()} of type ${a.dataType().simpleString()}")
            spec.outputs << build(j)
        }
        def names = { List<Integer> ks, List<Attribute> side -> ks.collect { side[it].name() }.join(', ') }
        spec.text = "$type join on (${names(spec.probeKeys, streamed)}) = (${names(spec.buildKeys, buildSide)})${spec.direct ? '' : ', keys mapped'}"
        spec
    }

    /** the planner's decision, logged as XolvePlanning's are */
    static Spec decideAndLog(String joinType, boolean buildRight, List<Expression> streamedKeys, List<Expression> buildKeys,
                             boolean hasCondition, boolean nullAware, boolean streamedColumnar,
                             List<Attribute> streamed, List<Attribute> buildSide, List<Attribute> output) {
        try {
            def spec = decide(joinType, buildRight, streamedKeys, buildKeys, hasCondition, nullAware, streamedColumnar, streamed, buildSide, output)
            XolvePlanning.record("offload join: $spec")
            spec
        } catch (SparkTranslator.Refused r) {
            XolvePlanning.record("keep Spark's join: ${r.message}")
            null
        }
    }

    // ---- executors

    private static Map<String, String> wanted(Spec spec) {
        spec.outputs.findAll { it.startsWith('b') }.collectEntries { [it, it] } as Map<String, String>
    }

    /** each broadcast relation's join tables, by the join's spec: one build for an executor's tasks, gone with the relation */
    private static final Map<Object, Map<String, JoinTable>> TABLES = Collections.synchronizedMap(new WeakHashMap<Object, Map<String, JoinTable>>())
    /** tables built, for the tests */
    static final java.util.concurrent.atomic.AtomicLong tablesBuilt = new java.util.concurrent.atomic.AtomicLong()

    /** the join table of a broadcast relation; {@code columns} reads it, by build column, as Java values */
    static JoinTable table(Object relation, Spec spec, java.util.function.Supplier<Object[][]> columns) {
        Map<String, JoinTable> tables = TABLES.computeIfAbsent(relation) { new HashMap<String, JoinTable>() }
        String id = "$spec.buildKeys $spec.buildTypes $spec.direct ${wanted(spec).keySet()}"
        synchronized (tables) {
            def t = tables.get(id)
            if (t == null) {
                tablesBuilt.incrementAndGet()
                t = build(spec, columns.get())
                tables.put(id, t)
            }
            t
        }
    }

    private static JoinTable build(Spec spec, Object[][] data) {
        Map<String, Field> fields = new LinkedHashMap<>()
        Map<String, Object[]> columns = new LinkedHashMap<>()
        spec.buildTypes.eachWithIndex { DataType t, int j ->
            def f = field(build(j), t)
            if (f != null) { fields[build(j)] = f; columns[build(j)] = data[j] }
        }
        JoinTable.fromColumns('broadcast', data.length == 0 ? 0 : data[0].length, columns, fields, spec.buildKeys.collect { build(it) }, wanted(spec), spec.direct)
    }

    /** Spark's columnar batches as Xolve batches: numeric columns in device columns, BIGINTs and strings in Arrow vectors */
    @CompileStatic
    static class BatchSource implements Operator {
        private final Iterator<ColumnarBatch> input
        private final List<DataType> types
        private final BufferAllocator allocator
        private final Map<String, Field> fields = new LinkedHashMap<>()
        private final Operator.Stats stats = new Operator.Stats('SparkBatches')
        private DeviceBatch batch
        private int capacity

        BatchSource(Iterator<ColumnarBatch> input, List<DataType> types, BufferAllocator allocator) {
            this.input = input
            this.types = types
            this.allocator = allocator
            types.eachWithIndex { DataType t, int i -> fields[probe(i)] = field(probe(i), t) }
        }

        Map<String, Field> getOutputFields() { fields }

        Operator.Stats getStats() { stats }

        List<Operator> getChildren() { [] }

        DeviceBatch next() {
            if (!input.hasNext()) return null
            long start = System.nanoTime()
            def cb = input.next()
            int n = cb.numRows()
            if (batch == null || capacity < n) bind(n)
            for (int c = 0; c < types.size(); c++) copy(cb.column(c), types[c], batch.vector(probe(c)), n)
            batch.rowCount = n
            stats.batches++
            stats.rowsOut += n
            stats.nanos += System.nanoTime() - start
            batch
        }

        private void bind(int n) {
            batch?.close()
            capacity = Math.max(4096, (n + 7) & ~7)
            batch = new DeviceBatch(capacity)
            fields.values().each { Field f ->
                if (DeviceColumn.supports(f.type)) {
                    batch.addDevice(new DeviceColumn(allocator, f, capacity))
                } else {
                    def v = f.createVector(allocator)
                    if (v instanceof VarCharVector) ((VarCharVector) v).allocateNew(capacity * 16L, capacity)
                    else { v.setInitialCapacity(capacity); v.allocateNew() }
                    batch.addVector(v)
                }
            }
        }

        private static void copy(ColumnVector from, DataType type, FieldVector to, int n) {
            if (to instanceof VarCharVector) {
                def v = (VarCharVector) to
                v.reset()
                for (int r = 0; r < n; r++) if (from.isNullAt(r)) v.setNull(r) else v.setSafe(r, from.getUTF8String(r).getBytes())
            } else {
                // Spark's vectors hand out a range as an array; NULL rows have some value there, hidden by the validity
                def data = MemorySegment.ofAddress(to.dataBuffer.memoryAddress()).reinterpret(to.dataBuffer.capacity())
                if (type instanceof DecimalType) MemorySegment.copy(XolveBatchIterator.unscaledValues(from, n, (DecimalType) type), 0, data, ValueLayout.JAVA_LONG, 0L, n)
                else if (to instanceof BigIntVector) MemorySegment.copy(from.getLongs(0, n), 0, data, ValueLayout.JAVA_LONG, 0L, n)
                else if (to instanceof Float4Vector) MemorySegment.copy(from.getFloats(0, n), 0, data, ValueLayout.JAVA_FLOAT, 0L, n)
                else if (to instanceof Float8Vector) MemorySegment.copy(from.getDoubles(0, n), 0, data, ValueLayout.JAVA_DOUBLE, 0L, n)
                else MemorySegment.copy(from.getInts(0, n), 0, data, ValueLayout.JAVA_INT, 0L, n)
                to.validityBuffer.setOne(0, (n + 7) >> 3)
                if (from.hasNull()) for (int r = 0; r < n; r++) if (from.isNullAt(r)) to.setNull(r)
                to.valueCount = n
            }
        }

        void close() { batch?.close() }
    }

    /**
     * One partition of the streamed side, joined: Xolve's join pipeline runs over the partition's
     * batches, against the table its executor built once from the broadcast rows ({@link #table}), and each result goes back to Spark
     * compacted (Spark batches have no selection vector) into Arrow vectors.
     */
    @CompileStatic
    static class Partition implements java.util.Iterator<ColumnarBatch>, AutoCloseable {
        static volatile String lastProfile = ''

        private final Spec spec
        private final RootAllocator allocator = new RootAllocator()
        private final Operator root
        private DeviceBatch pending
        private boolean done
        private final List<FieldVector> outVectors = []

        Partition(java.util.Iterator<ColumnarBatch> batches, JoinTable table, Spec spec, String backendName) {
            this.spec = spec
            Map<String, String> wanted = wanted(spec)
            def on = (0..<spec.probeKeys.size()).collect { int k -> [(probe(spec.probeKeys[k])): build(spec.buildKeys[k])] }
            Backend backend = backendName == 'cpu' || !TornadoBackend.available() ? new CpuBackend() : new TornadoBackend(flushTiny: XolveBatchIterator.flushTiny())
            def source = new BatchSource(batches, spec.probeTypes, allocator)
            Map<String, Object> options = [on: (Object) on, type: (Object) spec.type, columns: (Object) wanted]
            root = Query.from(source).join(options, table).build(backend, allocator)
        }

        boolean hasNext() {
            if (pending == null && !done) {
                pending = root.next()
                if (pending == null) {
                    done = true
                    lastProfile = new xolve.Result([], 0, root, '').profile.join('\n')
                }
            }
            pending != null
        }

        ColumnarBatch next() {
            if (!hasNext()) throw new NoSuchElementException()
            def b = pending
            pending = null
            outVectors.each { it.close() }
            outVectors.clear()
            int n = b.rowCount, k = 0
            int[] sel = new int[n]
            for (int r = 0; r < n; r++) if (b.isSelected(r)) sel[k++] = r
            ColumnVector[] cols = new ColumnVector[spec.outputs.size()]
            for (int c = 0; c < cols.length; c++) {
                def src = b.vector(spec.outputs[c])
                def dst = Compaction.target(src, false, Math.max(8, k))
                Compaction.compact(src, sel, k, dst)
                outVectors << dst
                cols[c] = spec.outputTypes[c] instanceof DecimalType ? new XolveBatchIterator.Unscaled(dst) : new ArrowColumnVector(dst)
            }
            new ColumnarBatch(cols, k)
        }

        void close() {
            outVectors.each { it.close() }
            outVectors.clear()
            root.close()
            allocator.close()
        }
    }

    /** a broadcast row's value as the table holds it */
    static Object value(Object v) {
        if (v instanceof Decimal) return ((Decimal) v).precision() <= Decimal.MAX_LONG_DIGITS() ? (Object) ((Decimal) v).toUnscaledLong() : v
        v instanceof org.apache.spark.unsafe.types.UTF8String ? v.toString() : v
    }
}
