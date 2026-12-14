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
package xolve.memory

import groovy.transform.CompileStatic
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.complex.FixedSizeListVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import uk.ac.manchester.tornado.api.types.arrays.ByteArray
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray
import uk.ac.manchester.tornado.api.types.arrays.FloatArray
import uk.ac.manchester.tornado.api.types.arrays.IntArray
import uk.ac.manchester.tornado.api.types.arrays.LongArray
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray

import java.lang.foreign.MemorySegment

/**
 * A fixed-width Arrow column whose buffers are, at the same time, TornadoVM native arrays.
 * <p>
 * TornadoVM's {@code FloatArray}/{@code IntArray}/{@code ByteArray} expect a small header
 * ({@link TornadoNativeArray#ARRAY_HEADER} bytes, normally 16) directly in front of the data.
 * Arrow vectors don't have one, so we allocate each buffer {@code HEADER} bytes larger, give
 * Arrow a slice that starts after the header, and wrap the whole allocation with
 * {@code fromSegmentShallow}. The result: one piece of off-heap memory, two views, no copies.
 * <pre>
 *   [ tornado header | v0 v1 v2 ... v(capacity-1) ]   one ArrowBuf from the allocator
 *                    ^ Arrow's data buffer starts here
 *   ^ FloatArray.fromSegmentShallow starts here
 * </pre>
 * The same is done for the validity bitmap, which kernels read and write as a ByteArray.
 */
@CompileStatic
class DeviceColumn implements AutoCloseable {
    static final long HEADER = TornadoNativeArray.ARRAY_HEADER

    final Field field
    final int capacity
    final FieldVector vector
    /** FloatArray, DoubleArray or IntArray over the vector's data buffer */
    final TornadoNativeArray values
    /** ByteArray over the vector's validity bitmap (LSB-first, 1 = valid, as in Arrow) */
    final ByteArray validity

    private final ArrowBuf dataAlloc
    private final ArrowBuf validityAlloc

    static boolean supports(ArrowType type) {
        isFloat4(type) || isFloat8(type) || isInt32(type) || isDate32(type) || isTime(type)
    }

    /**
     * TIMESTAMP (without a time zone): microseconds since 1970-01-01 00:00:00, in 64 bits, as Arrow's
     * TimeStampMicroVector holds them. Kernels see an int64 column; it comes out as a date and time.
     */
    static boolean isTimestamp(ArrowType type) {
        type instanceof ArrowType.Timestamp && ((ArrowType.Timestamp) type).unit == org.apache.arrow.vector.types.TimeUnit.MICROSECOND &&
                ((ArrowType.Timestamp) type).timezone == null
    }

    /** TIMESTAMP WITH TIME ZONE: a moment, the same count from 1970-01-01 00:00:00 UTC. It doesn't keep the zone it was written in */
    static boolean isInstant(ArrowType type) {
        type instanceof ArrowType.Timestamp && ((ArrowType.Timestamp) type).unit == org.apache.arrow.vector.types.TimeUnit.MICROSECOND &&
                ((ArrowType.Timestamp) type).timezone != null
    }

    /** either of them */
    static boolean isTime(ArrowType type) { isTimestamp(type) || isInstant(type) }

    static Field instant(String name, boolean nullable = true) {
        new Field(name, new FieldType(nullable, new ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.MICROSECOND, 'UTC'), null), null)
    }

    static Field timestamp(String name, boolean nullable = true) {
        new Field(name, new FieldType(nullable, new ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.MICROSECOND, null), null), null)
    }

    /**
     * DATE: a day count since 1970-01-01, in 32 bits, as Arrow's DateDayVector and Parquet's DATE
     * hold it. Kernels see it as an INT column (compared with day-count literals); it keeps its type,
     * so it comes out as a date.
     */
    static boolean isDate32(ArrowType type) {
        type instanceof ArrowType.Date && ((ArrowType.Date) type).unit == org.apache.arrow.vector.types.DateUnit.DAY
    }

    static Field date32(String name, boolean nullable = true) {
        new Field(name, new FieldType(nullable, new ArrowType.Date(org.apache.arrow.vector.types.DateUnit.DAY), null), null)
    }

    /**
     * A vector column: FixedSizeList<float>(dim), an embedding per row. Kernels see its values as
     * one FloatArray, row r at [r * dim, (r + 1) * dim); {@link #supports} stays false for it, so
     * code that handles scalar columns never takes it for one.
     */
    static boolean isVector(Field field) {
        field.type instanceof ArrowType.FixedSizeList && field.children.size() == 1 && isFloat4(field.children[0].type)
    }

    static int dimension(Field field) { ((ArrowType.FixedSizeList) field.type).listSize }

    /** a nullable column of float vectors of this many dimensions */
    static Field vector(String name, int dim, boolean nullable = true) {
        new Field(name, new FieldType(nullable, new ArrowType.FixedSizeList(dim), null),
                [new Field('item', new FieldType(false, new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE), null), null)])
    }

    private static final Map<String, String> KERNEL_INT64 = ['xolve.kernel': 'int64']

    /**
     * A BIGINT column kernels compare in 64 bits. Marked, because a plain BIGINT column stays on the
     * host everywhere else: like a vector column, {@link #supports} is false for it.
     */
    static Field int64(String name, boolean nullable = true, Double largest = null) {
        new Field(name, new FieldType(nullable, new ArrowType.Int(64, true), null,
                largest == null ? KERNEL_INT64 : KERNEL_INT64 + ['xolve.largest': largest.toString()]), null)
    }

    /** how far from 0 the values of such a column can be, if that is known (a DECIMAL(9,2)'s units, say): infinite if not */
    static double largest(Field field) {
        def most = field.metadata?.get('xolve.largest')
        most == null ? Double.POSITIVE_INFINITY : Double.parseDouble(most)
    }

    static boolean isInt64(Field field) { field.metadata?.get('xolve.kernel') == 'int64' }

    static boolean isFloat8(ArrowType type) {
        type instanceof ArrowType.FloatingPoint && ((ArrowType.FloatingPoint) type).precision == FloatingPointPrecision.DOUBLE
    }

    /** the kernel's type for a column of this Arrow type */
    static String kernelType(ArrowType type) {
        isFloat4(type) ? 'float' : isFloat8(type) ? 'double' : isTime(type) || (type instanceof ArrowType.Int && ((ArrowType.Int) type).bitWidth == 64) ? 'long' : 'int'
    }

    static Field float8(String name, boolean nullable = true) {
        new Field(name, new FieldType(nullable, new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE), null), null)
    }

    static Field ofKernelType(String name, String type, boolean nullable = true) {
        type == 'timestamp' ? timestamp(name, nullable) : type == 'instant' ? instant(name, nullable) : type == 'double' ? float8(name, nullable) : type == 'long' ? int64(name, nullable) : type == 'int' ? int32(name, nullable) : float4(name, nullable)
    }

    static boolean isFloat4(ArrowType type) {
        type instanceof ArrowType.FloatingPoint && ((ArrowType.FloatingPoint) type).precision == FloatingPointPrecision.SINGLE
    }

    static boolean isInt32(ArrowType type) {
        type instanceof ArrowType.Int && ((ArrowType.Int) type).bitWidth == 32 && ((ArrowType.Int) type).getIsSigned()
    }

    static Field float4(String name, boolean nullable = true) {
        new Field(name, new FieldType(nullable, new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE), null), null)
    }

    static Field int32(String name, boolean nullable = true) {
        new Field(name, new FieldType(nullable, new ArrowType.Int(32, true), null), null)
    }

    DeviceColumn(BufferAllocator allocator, Field field, int capacity) {
        boolean vectorColumn = isVector(field)
        boolean int64 = isInt64(field) || isTime(field.type)
        if (!supports(field.type) && !vectorColumn && !int64) throw new IllegalArgumentException("Not a device-capable type: $field")
        if (capacity % 8 != 0) throw new IllegalArgumentException('capacity must be a multiple of 8')
        this.field = field
        this.capacity = capacity
        this.dim = vectorColumn ? dimension(field) : 1
        long dataBytes = capacity * (long) dim * (isFloat8(field.type) || int64 ? 8L : 4L)
        long bitmapBytes = capacity.intdiv(8) as long
        dataAlloc = allocator.buffer(HEADER + dataBytes)
        validityAlloc = allocator.buffer(HEADER + bitmapBytes)
        dataAlloc.setZero(0, dataAlloc.capacity())
        validityAlloc.setZero(0, validityAlloc.capacity())

        vector = field.createVector(allocator)
        if (vectorColumn) {
            // the list's validity is ours; its float child gets our data and an all-valid bitmap of its own
            vector.loadFieldBuffers(new ArrowFieldNode(capacity, 1), [validityAlloc.slice(HEADER, bitmapBytes)])
            long childBits = ((capacity * (long) dim + 7) >> 3)
            childValidity = allocator.buffer(Math.max(1L, childBits))
            childValidity.setOne(0, childValidity.capacity())
            ((FixedSizeListVector) vector).dataVector.loadFieldBuffers(new ArrowFieldNode(capacity * (long) dim, 0),
                    [childValidity.slice(0, Math.max(1L, childBits)), dataAlloc.slice(HEADER, dataBytes)])
        } else {
            // A null count strictly between 0 and the length makes Arrow adopt our validity buffer
            // instead of allocating a fresh all-valid/all-null one (BitVectorHelper.loadValidityBuffer).
            vector.loadFieldBuffers(new ArrowFieldNode(capacity, 1),
                    [validityAlloc.slice(HEADER, bitmapBytes), dataAlloc.slice(HEADER, dataBytes)])
        }
        vector.valueCount = 0

        // exact sizes: the allocator may round capacity() up, and TornadoVM derives the length from it
        def dataSeg = MemorySegment.ofAddress(dataAlloc.memoryAddress()).reinterpret(HEADER + dataBytes)
        values = vectorColumn || isFloat4(field.type) ? FloatArray.fromSegmentShallow(dataSeg)
                : isFloat8(field.type) ? DoubleArray.fromSegmentShallow(dataSeg)
                : int64 ? LongArray.fromSegmentShallow(dataSeg) : IntArray.fromSegmentShallow(dataSeg)
        validity = ByteArray.fromSegmentShallow(MemorySegment.ofAddress(validityAlloc.memoryAddress()).reinterpret(HEADER + bitmapBytes))
        if (!vectorColumn) assert vector.dataBuffer.memoryAddress() == dataAlloc.memoryAddress() + HEADER
        assert vector.validityBuffer.memoryAddress() == validityAlloc.memoryAddress() + HEADER
    }

    /** floats per row: 1, or a vector column's dimensions */
    final int dim
    private ArrowBuf childValidity

    boolean isVectorColumn() { dim > 1 || isVector(field) }

    /** a vector column's row, from its values */
    void setVector(int row, List<? extends Number> v) {
        if (v.size() != dim) throw new IllegalArgumentException("a vector of ${v.size()} values, expected $dim")
        ((FixedSizeListVector) vector).setNotNull(row)
        def floats = (FloatArray) values
        for (int j = 0; j < dim; j++) floats.set(row * dim + j, v[j].floatValue())
    }

    /** a vector column's row, from raw little-endian float32 bytes (dim * 4 of them) */
    void setVectorBytes(int row, byte[] bytes) {
        if (bytes.length != dim * 4) throw new IllegalArgumentException("a vector of ${bytes.length} bytes, expected ${dim * 4}")
        ((FixedSizeListVector) vector).setNotNull(row)
        dataAlloc.setBytes(HEADER + row * (long) dim * 4L, bytes)
    }

    String getName() { field.name }

    boolean isFloat() { isFloat4(field.type) }

    boolean isDouble() { isFloat8(field.type) }

    /** 'float', 'double', 'int' or 'long' */
    String getKernelType() { kernelType(field.type) }

    FloatArray getFloats() { (FloatArray) values }

    IntArray getInts() { (IntArray) values }

    void setValueCount(int n) {
        if (n > capacity) throw new IllegalArgumentException("$n > capacity $capacity")
        vector.valueCount = n
    }

    int getValueCount() { vector.valueCount }

    /**
     * Typed writes straight into the shared memory, used by scans that decode into the column, once
     * per value. An {@code instanceof} test rather than a cast: under {@code @CompileStatic} a cast
     * from an interface to a class is an {@code invokedynamic} (DESIGN.md §4), cheap once the JIT has
     * it but about 2.5 µs a call in a native image, where it made the scan 19 times slower; after the
     * test, flow typing needs only a {@code checkcast}.
     */
    void setFloat(int i, float v) {
        def x = vector
        if (x instanceof Float4Vector) x.set(i, v) else throw notA('FLOAT')
    }

    void setInt(int i, int v) {
        def x = vector
        if (x instanceof IntVector) x.set(i, v)
        else if (x instanceof org.apache.arrow.vector.DateDayVector) x.set(i, v)
        else throw notA('INT')
    }

    void setDouble(int i, double v) {
        def x = vector
        if (x instanceof Float8Vector) x.set(i, v) else throw notA('DOUBLE')
    }

    /** a timestamp's microseconds, or a BIGINT */
    void setLong(int i, long v) {
        def x = vector
        if (x instanceof org.apache.arrow.vector.TimeStampVector) x.set(i, v)
        else if (x instanceof org.apache.arrow.vector.BigIntVector) x.set(i, v)
        else throw notA('BIGINT or TIMESTAMP')
    }

    private IllegalStateException notA(String type) { new IllegalStateException("${field.name} is not a $type column: ${field.type}".toString()) }

    /** set from any Number (or null), converting to the column's type */
    void setNumber(int i, Number v) {
        if (v == null) setNull(i)
        else if (isFloat()) setFloat(i, v.floatValue())
        else if (isDouble()) setDouble(i, v.doubleValue())
        else if (kernelType == 'long') setLong(i, v.longValue())
        else setInt(i, v.intValue())
    }

    void setNull(int i) { vector.setNull(i) }

    /**
     * Copy an arbitrary Arrow vector into a device column: the escape hatch for data that
     * arrives from elsewhere (Spark's ArrowColumnVector, Flink, Arrow IPC...) without the
     * header slack. Ideally TornadoVM would accept a header-less segment and this would go away.
     */
    static DeviceColumn copyOf(BufferAllocator allocator, FieldVector source, int capacity) {
        def col = new DeviceColumn(allocator, source.field, capacity)
        int n = source.valueCount
        long dataBytes = n * (isFloat8(source.field.type) || col.kernelType == 'long' ? 8L : 4L)
        col.vector.dataBuffer.setBytes(0, source.dataBuffer, 0, dataBytes)
        col.vector.validityBuffer.setBytes(0, source.validityBuffer, 0, (n + 7).intdiv(8) as long)
        col.valueCount = n
        col
    }

    void close() {
        vector.close()
        dataAlloc.close()
        validityAlloc.close()
        childValidity?.close()
    }
}
