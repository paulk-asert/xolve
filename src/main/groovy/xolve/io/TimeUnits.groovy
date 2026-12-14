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
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Type

/**
 * The units Parquet files keep TIMESTAMPs in, as microseconds, which is what Xolve computes with.
 * Milliseconds are multiplied up. Nanoseconds (pandas writes them) are read if they are whole
 * microseconds, which they nearly always are; one that isn't stops the query, rather than being cut short.
 */
@CompileStatic
enum TimeUnits {
    MILLIS, MICROS, NANOS

    /** whether a TIMESTAMP column is one WITH TIME ZONE, a moment at UTC; an INT96 is too */
    static boolean isInstant(Type t) {
        Int96.isOne(t) || (of(t) != null && ((LogicalTypeAnnotation.TimestampLogicalTypeAnnotation) t.logicalTypeAnnotation).adjustedToUTC)
    }

    /** a column's unit, or null if it isn't a TIMESTAMP in an INT64 */
    static TimeUnits of(Type t) {
        if (!t.primitive || t.asPrimitiveType().primitiveTypeName != PrimitiveType.PrimitiveTypeName.INT64) return null
        def a = t.logicalTypeAnnotation
        if (!(a instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation)) return null
        valueOf(((LogicalTypeAnnotation.TimestampLogicalTypeAnnotation) a).unit.name())
    }

    long micros(long v) {
        if (this == MICROS) return v
        if (this == MILLIS) return Math.multiplyExact(v, 1000L)
        if (v % 1000L != 0L) throw new UnsupportedOperationException("a TIMESTAMP of $v nanoseconds: finer than the microseconds Xolve computes with")
        v.intdiv(1000L) as long
    }

    /** a file's statistic, as a bound: rounded outwards */
    long bound(long v, boolean least) {
        if (this != NANOS) return micros(v)
        least ? Math.floorDiv(v, 1000L) : -Math.floorDiv(-v, 1000L)
    }
}
