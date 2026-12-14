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
import org.apache.parquet.column.ColumnReader
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type
import xolve.expr.TimeFn

import java.nio.ByteBuffer

/**
 * The timestamps Spark writes unless told otherwise: the nanoseconds of the day in 8 bytes and the Julian day
 * in 4, at UTC. The type is Parquet's oldest for this, and deprecated. Files keep no statistics of it, so
 * none of their row groups are skipped. As of {@link TimeUnits#NANOS}, part of a microsecond stops the query.
 */
@CompileStatic
final class Int96 implements Units {
    static final Int96 INSTANCE = new Int96()
    private static final int EPOCH = 2_440_588          // the Julian day of 1970-01-01

    static boolean isOne(Type t) { t.primitive && t.asPrimitiveType().primitiveTypeName == PrimitiveTypeName.INT96 }

    int getWidth() { 12 }

    long at(ByteBuffer page, int pos) { micros(page.getLong(pos), page.getInt(pos + 8)) }

    long of(Binary b) {
        def bytes = b.toByteBuffer().slice().order(java.nio.ByteOrder.LITTLE_ENDIAN)
        at(bytes, 0)
    }

    long read(ColumnReader r) { of(r.binary) }

    static long micros(long nanos, int day) {
        if (nanos % 1000L != 0L) throw new UnsupportedOperationException("a TIMESTAMP (INT96) of $nanos nanoseconds into its day: finer than the microseconds Xolve computes with")
        Math.addExact(Math.multiplyExact((long) day - EPOCH, TimeFn.DAY), nanos.intdiv(1000L) as long)
    }
}
