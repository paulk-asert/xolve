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
package xolve.io

import groovy.transform.CompileStatic
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.parquet.column.ColumnReader
import org.apache.parquet.column.statistics.Statistics
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type

import java.nio.ByteBuffer
import java.nio.ByteOrder

/**
 * A Parquet DECIMAL(precision, scale) column as whole units of 10^-scale in 64 bits, which is what Xolve
 * computes with: 12.34 is 1234, at scale 2. Files keep the units in an INT32 or INT64, or as big-endian
 * bytes (a fixed number of them, or not). A type of more than 18 digits is read too, as its values nearly
 * always fit; one that doesn't stops the query, rather than being cut short.
 */
@CompileStatic
final class DecimalUnits implements Units {
    /** the most digits 64 bits always hold, and so the most decimal places a column can have */
    static final int DIGITS = 18

    final int precision, scale
    private final PrimitiveTypeName stored
    /** bytes per value in a PLAIN page; 0 when each value has a length of its own */
    final int width

    private DecimalUnits(int precision, int scale, PrimitiveTypeName stored, int width) {
        this.precision = precision; this.scale = scale; this.stored = stored; this.width = width
    }

    static boolean supports(int precision, int scale) { precision <= 38 && scale >= 0 && scale <= DIGITS }

    static boolean isDecimal(Type t) { t.primitive && t.logicalTypeAnnotation instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation }

    /** how a column keeps its units, or null if it isn't a DECIMAL Xolve reads */
    static DecimalUnits of(Type t) {
        if (!isDecimal(t)) return null
        def a = (LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) t.logicalTypeAnnotation
        if (!supports(a.precision, a.scale)) return null
        def p = t.asPrimitiveType()
        switch (p.primitiveTypeName) {
            case PrimitiveTypeName.INT32: return new DecimalUnits(a.precision, a.scale, p.primitiveTypeName, 4)
            case PrimitiveTypeName.INT64: return new DecimalUnits(a.precision, a.scale, p.primitiveTypeName, 8)
            case PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY: return new DecimalUnits(a.precision, a.scale, p.primitiveTypeName, p.typeLength)
            case PrimitiveTypeName.BINARY: return new DecimalUnits(a.precision, a.scale, p.primitiveTypeName, 0)
            default: return null
        }
    }

    /**
     * The column as a scan first has it: a DECIMAL, which no kernel reads. A query that knows what to do
     * with the scale asks for its units ({@link xolve.ops.DecimalScan}); any other is refused.
     */
    static Field field(String name, int precision, int scale, boolean nullable) {
        new Field(name, new FieldType(nullable, new ArrowType.Decimal(precision, scale, 128), null), null)
    }

    /** how far from 0 the units can be, by the type alone; null if that is past 64 bits */
    static Double largest(int precision) { precision > DIGITS ? null : (Double) BigInteger.TEN.pow(precision).doubleValue() }

    /** the value at a position of a PLAIN page (a little-endian buffer) */
    long at(ByteBuffer page, int pos) {
        if (stored == PrimitiveTypeName.INT32) return page.getInt(pos)
        if (stored == PrimitiveTypeName.INT64) return page.getLong(pos)
        bigEndian(page, pos, width)
    }

    /** the value a ColumnReader is at */
    long read(ColumnReader r) {
        if (stored == PrimitiveTypeName.INT32) return r.integer
        if (stored == PrimitiveTypeName.INT64) return r.long
        of(r.binary)
    }

    long of(Binary b) {
        ByteBuffer bytes = b.toByteBuffer()
        bigEndian(bytes, bytes.position(), bytes.remaining())
    }

    /** two's complement, the first byte the highest, of any length */
    private long bigEndian(ByteBuffer b, int pos, int n) {
        int last = pos + n, first = n > 8 ? last - 8 : pos
        long v = n == 0 ? 0L : (long) b.get(first)               // its sign is the value's
        for (int i = first + 1; i < last; i++) v = (v << 8) | (b.get(i) & 0xFFL)
        if (n > 8) {
            byte sign = (byte) (v < 0L ? -1 : 0)
            for (int i = pos; i < first; i++) if (b.get(i) != sign) throw tooLarge(b, pos, n)
        }
        v
    }

    private UnsupportedOperationException tooLarge(ByteBuffer b, int pos, int n) {
        byte[] all = new byte[n]
        for (int i = 0; i < n; i++) all[i] = b.get(pos + i)
        new UnsupportedOperationException("${new BigDecimal(new BigInteger(all), scale).toPlainString()} in a DECIMAL($precision,$scale) column: more digits than the 64 bits Xolve computes in hold")
    }

    /** a row group's smallest (or largest) value by its statistics, as units; null if they don't say */
    Long bound(Statistics s, boolean least) {
        if (s == null || s.empty || !s.hasNonNullValue()) return null
        Object v = least ? s.genericGetMin() : s.genericGetMax()
        if (v instanceof Number) return ((Number) v).longValue()
        // bytes of any length may have been cut short by the writer, which makes another number of them
        if (!(v instanceof Binary) || stored != PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY || ((Binary) v).length() != width) return null
        try {
            of((Binary) v)
        } catch (UnsupportedOperationException ignored) {
            null
        }
    }
}
