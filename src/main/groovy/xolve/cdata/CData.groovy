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
package xolve.cdata

import groovy.transform.CompileStatic
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.VectorSchemaRoot
import xolve.memory.Compaction
import xolve.memory.DeviceBatch
import xolve.ops.Operator

import java.lang.foreign.Arena
import java.lang.foreign.FunctionDescriptor
import java.lang.foreign.Linker
import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout
import java.lang.invoke.MethodHandles
import java.lang.invoke.MethodType
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * The Arrow C Data Interface and C Stream Interface, exported with the FFM API only: no JNI, no
 * native library of our own. A C, C++ or Rust consumer (DataFusion, DuckDB, Velox, Arrow C++ ...)
 * receives {@code ArrowSchema}, {@code ArrowArray} and {@code ArrowArrayStream} structs whose buffer
 * pointers are Xolve's own Arrow buffers, and whose callbacks ({@code release}, {@code get_next} ...)
 * are FFM upcall stubs into this class.
 * <ul>
 *   <li>{@link #exportBatch}: one batch as a struct array (a record batch), zero-copy: the buffers are
 *   reference-counted until the consumer calls {@code release}. A batch with a selection is compacted
 *   first (C Data has no selection vectors)</li>
 *   <li>{@link #exportStream}: an operator's batches (a query's results) as a stream. Xolve recycles
 *   its batches, so by default each batch is copied into buffers the export owns (safe for consumers
 *   that keep batches, as DataFusion does). With {@code zeroCopy} the batch is lent instead, and a
 *   consumer that asks for the next batch before releasing the last gets an error, never data that
 *   has been overwritten</li>
 * </ul>
 * Consumers allocate the structs and pass their addresses, as the C Data Interface specifies.
 * Children are released with their parent (moving a child out of its parent isn't supported).
 */
@CompileStatic
class CData {
    static final long SCHEMA_SIZE = 72, ARRAY_SIZE = 80, STREAM_SIZE = 40
    static final long FLAG_NULLABLE = 2
    static final int EIO = 5, EBUSY = 16

    private static final ValueLayout.OfLong I64 = ValueLayout.JAVA_LONG
    private static final MemorySegment NULL = MemorySegment.NULL

    /** live exports by id (an export's id is its structs' private_data) */
    private static final Map<Long, Object> live = new ConcurrentHashMap<>()
    private static final AtomicLong ids = new AtomicLong(1)

    static final MemorySegment RELEASE_SCHEMA, RELEASE_ARRAY, GET_SCHEMA, GET_NEXT, GET_LAST_ERROR, RELEASE_STREAM
    static {
        def linker = Linker.nativeLinker()
        def lookup = MethodHandles.lookup()
        def addr = ValueLayout.ADDRESS
        def stub = { String name, MethodType type, FunctionDescriptor fd ->
            linker.upcallStub(lookup.findStatic(CData, name, type), fd, Arena.global())
        }
        RELEASE_SCHEMA = stub('releaseSchema', MethodType.methodType(void, MemorySegment), FunctionDescriptor.ofVoid(addr))
        RELEASE_ARRAY = stub('releaseArray', MethodType.methodType(void, MemorySegment), FunctionDescriptor.ofVoid(addr))
        GET_SCHEMA = stub('streamGetSchema', MethodType.methodType(int, MemorySegment, MemorySegment), FunctionDescriptor.of(ValueLayout.JAVA_INT, addr, addr))
        GET_NEXT = stub('streamGetNext', MethodType.methodType(int, MemorySegment, MemorySegment), FunctionDescriptor.of(ValueLayout.JAVA_INT, addr, addr))
        GET_LAST_ERROR = stub('streamGetLastError', MethodType.methodType(MemorySegment, MemorySegment), FunctionDescriptor.of(addr, addr))
        RELEASE_STREAM = stub('releaseStream', MethodType.methodType(void, MemorySegment), FunctionDescriptor.ofVoid(addr))
    }

    /** exports still awaiting their consumer's release, for tests and leak checks */
    static int liveExports() { live.size() }

    // ---- single batches

    /**
     * Exports the batch's columns (in {@code columns} order, or all) into the consumer's structs at
     * {@code schemaAddress} and {@code arrayAddress}.
     */
    static void exportBatch(DeviceBatch batch, List<String> columns, long schemaAddress, long arrayAddress) {
        List<String> names = columns ?: batch.columnNames.toList()
        List<FieldVector> vectors = names.collect { batch.vector(it) }
        if (batch.selection != null) {
            def compacted = compact(vectors, batch)
            exportVectors(names, compacted, compacted.empty ? 0 : compacted[0].valueCount, schemaAddress, arrayAddress, compacted)
        } else {
            exportVectors(names, vectors, batch.rowCount, schemaAddress, arrayAddress, [])
        }
    }

    static void exportRoot(VectorSchemaRoot root, long schemaAddress, long arrayAddress) {
        exportVectors(root.fieldVectors*.name, root.fieldVectors, root.rowCount, schemaAddress, arrayAddress, [])
    }

    /** owns: vectors this export created (compacted copies), closed on release */
    private static void exportVectors(List<String> names, List<FieldVector> vectors, int rows,
                                      long schemaAddress, long arrayAddress, List<FieldVector> owns) {
        writeSchema(names, vectors, schemaAddress)
        writeArray(vectors, rows, arrayAddress, owns)
    }

    private static void writeSchema(List<String> names, List<FieldVector> vectors, long schemaAddress) {
        def arena = Arena.ofShared()
        long id = ids.getAndIncrement()
        live[id] = new SchemaExport(arena: arena)
        def top = MemorySegment.ofAddress(schemaAddress).reinterpret(SCHEMA_SIZE)
        def children = arena.allocate(8L * vectors.size(), 8)
        for (int i = 0; i < vectors.size(); i++) {
            def child = arena.allocate(SCHEMA_SIZE, 8)
            fillSchema(child, arena, format(vectors[i]), names[i], FLAG_NULLABLE, 0, NULL, 0)
            children.setAtIndex(ValueLayout.ADDRESS, i, child)
        }
        fillSchema(top, arena, '+s', '', 0, vectors.size(), children, id)
    }

    private static void fillSchema(MemorySegment s, Arena arena, String format, String name, long flags,
                                   long nChildren, MemorySegment children, long id) {
        s.set(ValueLayout.ADDRESS, 0, arena.allocateUtf8String(format))
        s.set(ValueLayout.ADDRESS, 8, arena.allocateUtf8String(name))
        s.set(ValueLayout.ADDRESS, 16, NULL)            // metadata
        s.set(I64, 24, flags)
        s.set(I64, 32, nChildren)
        s.set(ValueLayout.ADDRESS, 40, children)
        s.set(ValueLayout.ADDRESS, 48, NULL)            // dictionary
        s.set(ValueLayout.ADDRESS, 56, RELEASE_SCHEMA)
        s.set(I64, 64, id)                              // private_data (0 for children: released with the parent)
    }

    private static void writeArray(List<FieldVector> vectors, int rows, long arrayAddress, List<FieldVector> owns) {
        def arena = Arena.ofShared()
        long id = ids.getAndIncrement()
        List<ArrowBuf> retained = []
        def top = MemorySegment.ofAddress(arrayAddress).reinterpret(ARRAY_SIZE)
        def children = arena.allocate(8L * vectors.size(), 8)
        for (int i = 0; i < vectors.size(); i++) {
            FieldVector v = vectors[i]
            List<ArrowBuf> bufs = v instanceof VarCharVector ? [v.validityBuffer, v.offsetBuffer, v.dataBuffer]
                    : [v.validityBuffer, v.dataBuffer]
            def buffers = arena.allocate(8L * bufs.size(), 8)
            bufs.eachWithIndex { ArrowBuf b, int k ->
                b.referenceManager.retain()
                retained << b
                buffers.setAtIndex(ValueLayout.ADDRESS, k, MemorySegment.ofAddress(b.memoryAddress()))
            }
            def child = arena.allocate(ARRAY_SIZE, 8)
            fillArray(child, rows, v.nullCount, bufs.size(), buffers, 0, NULL, 0)
            children.setAtIndex(ValueLayout.ADDRESS, i, child)
        }
        def topBuffers = arena.allocate(8, 8)
        topBuffers.setAtIndex(ValueLayout.ADDRESS, 0, NULL)       // a struct array: no validity, no nulls
        fillArray(top, rows, 0, 1, topBuffers, vectors.size(), children, id)
        live[id] = new ArrayExport(arena: arena, retained: retained, owns: owns)
    }

    private static void fillArray(MemorySegment a, long length, long nullCount, long nBuffers, MemorySegment buffers,
                                  long nChildren, MemorySegment children, long id) {
        a.set(I64, 0, length)
        a.set(I64, 8, nullCount)
        a.set(I64, 16, 0)                               // offset
        a.set(I64, 24, nBuffers)
        a.set(I64, 32, nChildren)
        a.set(ValueLayout.ADDRESS, 40, buffers)
        a.set(ValueLayout.ADDRESS, 48, children)
        a.set(ValueLayout.ADDRESS, 56, NULL)            // dictionary
        a.set(ValueLayout.ADDRESS, 64, RELEASE_ARRAY)
        a.set(I64, 72, id)
    }

    static String format(FieldVector v) {
        switch (v) {
            case IntVector: return 'i'
            case BigIntVector: return 'l'
            case Float4Vector: return 'f'
            case Float8Vector: return 'g'
            case BitVector: return 'b'
            case VarCharVector: return 'u'
            case org.apache.arrow.vector.DateDayVector: return 'tdD'
            case org.apache.arrow.vector.TimeStampMicroVector: return 'tsu:'
            case org.apache.arrow.vector.TimeStampMicroTZVector: return 'tsu:UTC'
        }
        throw new UnsupportedOperationException("no C Data export for ${v.field}")
    }

    /** the selected rows (or all of them) copied into new vectors this export owns */
    private static List<FieldVector> compact(List<FieldVector> vectors, DeviceBatch batch) {
        int n = batch.rowCount
        int[] sel = new int[n]
        int k = 0
        for (int r = 0; r < n; r++) if (batch.isSelected(r)) sel[k++] = r
        vectors.collect { FieldVector v ->
            FieldVector copy = Compaction.target(v, false, Math.max(k, 1))
            Compaction.compact(v, sel, k, copy)
            copy
        }
    }

    // ---- release callbacks (upcalls from the consumer)

    private static class SchemaExport { Arena arena }

    private static class ArrayExport { Arena arena; List<ArrowBuf> retained; List<FieldVector> owns; Closure onRelease }

    static void releaseSchema(MemorySegment ptr) {
        try {
            def s = ptr.reinterpret(SCHEMA_SIZE)
            long id = s.get(I64, 64)
            s.set(ValueLayout.ADDRESS, 56, NULL)        // released
            def e = (SchemaExport) live.remove(id)
            e?.arena?.close()
        } catch (Throwable t) {
            System.err.println "[xolve] C Data schema release failed: $t"
        }
    }

    static void releaseArray(MemorySegment ptr) {
        try {
            def a = ptr.reinterpret(ARRAY_SIZE)
            long id = a.get(I64, 72)
            a.set(ValueLayout.ADDRESS, 64, NULL)
            def e = (ArrayExport) live.remove(id)
            if (e == null) return                       // a child: released with its parent
            e.retained.each { it.referenceManager.release() }
            e.owns.each { it.close() }
            e.arena.close()
            e.onRelease?.call()
        } catch (Throwable t) {
            System.err.println "[xolve] C Data array release failed: $t"
        }
    }

    // ---- streams

    private static class StreamExport {
        Operator op
        BufferAllocator allocator
        List<String> columns
        boolean zeroCopy
        String lastError
        MemorySegment lastErrorC = NULL
        Arena arena = Arena.ofShared()
        /** exported arrays not yet released by the consumer */
        final Set<Long> outstanding = ConcurrentHashMap.newKeySet()
        boolean released
    }

    /**
     * Exports an operator's batches (for example {@code query.build(backend, allocator)}) as an
     * ArrowArrayStream at {@code streamAddress}. The stream owns the operator and the allocator and
     * closes them once the consumer has released the stream and every batch it took.
     */
    static void exportStream(Operator op, BufferAllocator allocator, long streamAddress, boolean zeroCopy = false) {
        long id = ids.getAndIncrement()
        live[id] = new StreamExport(op: op, allocator: allocator, columns: op.outputFields.keySet().toList(), zeroCopy: zeroCopy)
        def s = MemorySegment.ofAddress(streamAddress).reinterpret(STREAM_SIZE)
        s.set(ValueLayout.ADDRESS, 0, GET_SCHEMA)
        s.set(ValueLayout.ADDRESS, 8, GET_NEXT)
        s.set(ValueLayout.ADDRESS, 16, GET_LAST_ERROR)
        s.set(ValueLayout.ADDRESS, 24, RELEASE_STREAM)
        s.set(I64, 32, id)
    }

    private static StreamExport stream(MemorySegment ptr) {
        (StreamExport) live[ptr.reinterpret(STREAM_SIZE).get(I64, 32)]
    }

    static int streamGetSchema(MemorySegment ptr, MemorySegment out) {
        def st = stream(ptr)
        try {
            def fields = st.op.outputFields
            List<FieldVector> prototypes = st.columns.collect { String c -> fields[c].createVector(st.allocator) }
            try {
                writeSchema(st.columns, prototypes, out.address())
            } finally {
                prototypes*.close()
            }
            0
        } catch (Throwable t) {
            error(st, t)
        }
    }

    static int streamGetNext(MemorySegment ptr, MemorySegment out) {
        def st = stream(ptr)
        try {
            if (st.zeroCopy && !st.outstanding.isEmpty()) {
                st.lastError = 'zero-copy stream: release the previous batch before asking for the next (Xolve reuses its buffers)'
                return EBUSY
            }
            DeviceBatch b = st.op.next()
            def a = out.reinterpret(ARRAY_SIZE)
            if (b == null) {                           // the end: a released array
                a.set(ValueLayout.ADDRESS, 64, NULL)
                return 0
            }
            List<FieldVector> vectors = st.columns.collect { b.vector(it) }
            List<FieldVector> owns = st.zeroCopy && b.selection == null ? [] : compact(vectors, b)
            List<FieldVector> exported = owns ?: vectors
            int rows = owns ? (owns.empty ? 0 : owns[0].valueCount) : b.rowCount
            writeArray(exported, rows, out.address(), owns)
            long arrayId = a.get(I64, 72)
            st.outstanding << arrayId
            ((ArrayExport) live[arrayId]).onRelease = { -> st.outstanding.remove(arrayId); closeIfDone(st) }
            0
        } catch (Throwable t) {
            error(st, t)
        }
    }

    static MemorySegment streamGetLastError(MemorySegment ptr) {
        def st = stream(ptr)
        if (st?.lastError == null) return NULL
        st.lastErrorC = st.arena.allocateUtf8String(st.lastError)
        st.lastErrorC
    }

    static void releaseStream(MemorySegment ptr) {
        try {
            def s = ptr.reinterpret(STREAM_SIZE)
            def st = stream(ptr)
            s.set(ValueLayout.ADDRESS, 24, NULL)
            if (st == null) return
            live.remove(s.get(I64, 32))
            st.released = true
            closeIfDone(st)
        } catch (Throwable t) {
            System.err.println "[xolve] C Data stream release failed: $t"
        }
    }

    /** the operator and allocator outlive the stream while the consumer still holds batches */
    private static synchronized void closeIfDone(StreamExport st) {
        if (!st.released || !st.outstanding.isEmpty() || st.op == null) return
        st.op.close()
        st.op = null
        st.allocator.close()
        st.arena.close()
    }

    private static int error(StreamExport st, Throwable t) {
        st.lastError = t.toString()
        EIO
    }

    /** a stream over a fresh allocator: for callers that just want a query's results exported */
    static void exportQuery(xolve.Query query, xolve.exec.Backend backend, long streamAddress, boolean zeroCopy = false) {
        def allocator = new RootAllocator()
        exportStream(query.build(backend, allocator), allocator, streamAddress, zeroCopy)
    }
}
