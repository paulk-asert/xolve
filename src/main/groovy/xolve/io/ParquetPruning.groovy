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
import org.apache.parquet.column.statistics.Statistics
import org.apache.parquet.hadoop.metadata.BlockMetaData
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import xolve.expr.*

/**
 * Whether a row group can hold a row a filter keeps, from the footer's statistics alone: Parquet's
 * row-group pruning, as ORC's SearchArguments do for stripes (§5q). Sound, never exact: a row group
 * is skipped only if no row in it can make the filter TRUE, so pruning never changes an answer.
 * <p>
 * Each node is analysed as two flags, "some row may be TRUE" and "some row may be FALSE" (a NULL is
 * neither), so AND, OR and NOT combine in SQL's three-valued logic; anything not understood is "may be
 * either". Comparisons follow the kernels: INT with INT exactly, otherwise in the wider of float and
 * double (conversions are monotonic, so a converted min and max still bound the converted values),
 * IEEE or total order. NaN is not in Parquet's min/max, so a float column may always hold one:
 * {@code x != 5} is TRUE for NaN, and in total order NaN is above everything. -0.0 and 0.0 compare
 * equal, as in the kernels. A NaN min or max (older writers) means the statistics are not used.
 */
@CompileStatic
class ParquetPruning {
    @CompileStatic
    private static class Maybe {
        final boolean isTrue, isFalse
        Maybe(boolean t, boolean f) { isTrue = t; isFalse = f }
        static final Maybe EITHER = new Maybe(true, true)
        static final Maybe NEITHER = new Maybe(false, false)   // every row NULL
    }

    /** a column's statistics in one row group, in the kernels' types */
    @CompileStatic
    private static class ColumnStats {
        String type          // 'int', 'long' (a BIGINT, a TIMESTAMP's microseconds, or a DECIMAL's units), 'float', 'double', 'string'
        Number min, max      // null if the chunk has no non-null value
        byte[] smin, smax    // a string column's, as UTF-8 bytes (null if no non-null value)
        long nulls = -1      // -1: unknown
        long rows
    }

    /**
     * Whether some row of this row group may make the filter TRUE. The filter's columns are the file's,
     * by name, unless {@code sources} says where the file has each (tables read by field id): then the
     * statistics of a column the file doesn't have, or of an INT read as BIGINT, aren't used.
     */
    static boolean mayMatch(Expr filter, BlockMetaData block, Map<String, FieldIdFormat.Source> sources = null) {
        Map<String, ColumnStats> stats = [:]
        if (sources != null) {
            sources.each { String name, FieldIdFormat.Source source ->
                def c = source.constant ? null : block.columns.find { it.path.size() == 1 && it.path.toDotString() == source.fileColumn }
                def s = c == null || source.widenedTo == 'bigint' ? null : columnStats(c, block.rowCount)
                if (s == null) return
                if (source.widenedTo == 'double') s.type = 'double'    // compared as the widened values are
                stats[name] = s
            }
            return analyse(filter, stats).isTrue
        }
        for (ColumnChunkMetaData c : block.columns) {
            if (c.path.size() != 1) continue
            def s = columnStats(c, block.rowCount)
            if (s != null) stats[c.path.toDotString()] = s
        }
        analyse(filter, stats).isTrue
    }

    private static ColumnStats columnStats(ColumnChunkMetaData c, long rows) {
        def units = DecimalUnits.of(c.primitiveType)
        if (DecimalUnits.isDecimal(c.primitiveType)) return units == null ? null : decimalStats(units, c.statistics, rows)
        String type
        switch (c.primitiveType.primitiveTypeName) {
            case PrimitiveTypeName.INT32: type = 'int'; break
            case PrimitiveTypeName.INT64:
                // a TIMESTAMP, or a BIGINT (not an unsigned one, whose order is another)
                def a = c.primitiveType.logicalTypeAnnotation
                boolean bigint = a == null || (a instanceof org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation && ((org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation) a).signed)
                if (TimeUnits.of(c.primitiveType) == null && !bigint) return null
                type = 'long'; break
            case PrimitiveTypeName.FLOAT: type = 'float'; break
            case PrimitiveTypeName.DOUBLE: type = 'double'; break
            case PrimitiveTypeName.BINARY:
                // strings: parquet-java orders their statistics by unsigned bytes, and drops those an older
                // writer ordered differently
                if (!(c.primitiveType.logicalTypeAnnotation instanceof org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation)) return null
                type = 'string'; break
            default: return null
        }
        Statistics s = c.statistics
        if (s == null || s.empty) return null
        def cs = new ColumnStats(type: type, rows: rows)
        if (s.numNullsSet) cs.nulls = s.numNulls
        if (type == 'string') {
            if (s.hasNonNullValue()) {
                cs.smin = ((org.apache.parquet.io.api.Binary) s.genericGetMin()).bytes
                cs.smax = ((org.apache.parquet.io.api.Binary) s.genericGetMax()).bytes
            } else if (cs.nulls != rows) {
                return null
            }
            return cs
        }
        if (s.hasNonNullValue()) {
            cs.min = (Number) s.genericGetMin()
            cs.max = (Number) s.genericGetMax()
            if (type == 'long') {
                def unit = TimeUnits.of(c.primitiveType)
                if (unit != null) {
                    cs.min = unit.bound(cs.min.longValue(), true)
                    cs.max = unit.bound(cs.max.longValue(), false)
                }
            }
            if (isNaN(cs.min) || isNaN(cs.max)) return null
        } else if (cs.nulls != rows) {
            return null   // no min/max, but not all NULL either: nothing to go on
        }
        cs
    }

    /** a DECIMAL's, as the whole units filters compare */
    private static ColumnStats decimalStats(DecimalUnits units, Statistics s, long rows) {
        if (s == null || s.empty) return null
        def cs = new ColumnStats(type: 'long', rows: rows)
        if (s.numNullsSet) cs.nulls = s.numNulls
        if (!s.hasNonNullValue()) return cs.nulls == rows ? cs : null
        cs.min = units.bound(s, true)
        cs.max = units.bound(s, false)
        cs.min == null || cs.max == null ? null : cs
    }

    private static boolean isNaN(Number n) { n instanceof Float || n instanceof Double ? Double.isNaN(n.doubleValue()) : false }

    private static Maybe analyse(Expr e, Map<String, ColumnStats> stats) {
        switch (e) {
            case PredLit:
                def v = ((PredLit) e).value
                return v == null ? Maybe.NEITHER : new Maybe(v, !v)
            case Logic:
                def g = (Logic) e
                def l = analyse(g.left, stats), r = analyse(g.right, stats)
                return g.op == 'and' ? new Maybe(l.isTrue && r.isTrue, l.isFalse || r.isFalse)
                        : new Maybe(l.isTrue || r.isTrue, l.isFalse && r.isFalse)
            case Not:
                def x = analyse(((Not) e).operand, stats)
                return new Maybe(x.isFalse, x.isTrue)
            case IsNull:
                def n = (IsNull) e
                def s = column(n.operand, stats)
                if (s == null || s.nulls < 0) return Maybe.EITHER
                boolean someNull = s.nulls > 0, someValue = s.nulls < s.rows
                return n.negated ? new Maybe(someValue, someNull) : new Maybe(someNull, someValue)
            case Cmp:
                return compare((Cmp) e, stats)
            case StrPred:
                return strings((StrPred) e, stats)
            case SpatialRelate:
                return spatial((SpatialRelate) e, stats)
        }
        Maybe.EITHER
    }

    /**
     * A string predicate against a column's min and max (unsigned bytes, the matcher's order): TRUE
     * needs a value in range, FALSE a value other than the one tested. LIKE is judged by its literal
     * prefix: a value with that prefix lies between the prefix and the prefix followed by 0xFF bytes.
     */
    private static Maybe strings(StrPred p, Map<String, ColumnStats> stats) {
        def s = stats[p.column]
        if (s == null || s.type != 'string') return Maybe.EITHER
        if (p.op in ['isnull', 'isnotnull']) {
            if (s.nulls < 0) return Maybe.EITHER
            boolean someNull = s.nulls > 0, someValue = s.nulls < s.rows
            return p.op == 'isnotnull' ? new Maybe(someValue, someNull) : new Maybe(someNull, someValue)
        }
        if (s.smin == null) return s.nulls == s.rows ? Maybe.NEITHER : Maybe.EITHER   // every row NULL: the predicate is NULL
        byte[] lo = s.smin, hi = s.smax
        boolean single = Arrays.equals(lo, hi)
        switch (p.op) {
            case '==':
            case 'in':
                boolean may = p.values.any { String v -> inRange(bytes(v), lo, hi) }
                boolean mayNot = !(single && p.values.any { Arrays.equals(bytes(it), lo) })
                return new Maybe(may, mayNot)
            case '!=':
                byte[] v = bytes(p.values[0])
                return new Maybe(!(single && Arrays.equals(v, lo)), inRange(v, lo, hi))
            case '<': byte[] v = bytes(p.values[0]); return new Maybe(StringMatcher.compare(lo, v) < 0, StringMatcher.compare(hi, v) >= 0)
            case '<=': byte[] v = bytes(p.values[0]); return new Maybe(StringMatcher.compare(lo, v) <= 0, StringMatcher.compare(hi, v) > 0)
            case '>': byte[] v = bytes(p.values[0]); return new Maybe(StringMatcher.compare(hi, v) > 0, StringMatcher.compare(lo, v) <= 0)
            case '>=': byte[] v = bytes(p.values[0]); return new Maybe(StringMatcher.compare(hi, v) >= 0, StringMatcher.compare(lo, v) < 0)
            case 'like':
                byte[] prefix = bytes(StringMatcher.likePrefix(p.values[0]))
                if (prefix.length == 0) return Maybe.EITHER
                // values starting with the prefix sort from the prefix up to (not past) the prefix's successor
                boolean below = StringMatcher.compare(hi, prefix) < 0
                boolean above = StringMatcher.compare(truncate(lo, prefix.length), prefix) > 0
                return new Maybe(!(below || above), true)
        }
        Maybe.EITHER
    }

    private static byte[] bytes(String s) { s.getBytes(java.nio.charset.StandardCharsets.UTF_8) }

    private static boolean inRange(byte[] v, byte[] lo, byte[] hi) {
        StringMatcher.compare(lo, v) <= 0 && StringMatcher.compare(v, hi) <= 0
    }

    private static byte[] truncate(byte[] b, int n) { b.length <= n ? b : Arrays.copyOf(b, n) }

    /**
     * A point against a shape (§5y): TRUE needs the point in or on the shape, so not if the box the x
     * and y columns span misses the shape's bounding box; and some predicates never hold for a point.
     * NaN coordinates (outside min/max) are outside every shape, so they can't make it TRUE either.
     */
    private static Maybe spatial(SpatialRelate r, Map<String, ColumnStats> stats) {
        boolean never = r.op in ['overlaps', 'crosses'] || (r.op == 'touches' && r.shape.point) ||
                (r.op in ['contains', 'equals'] && !r.shape.point)
        ColumnStats x = coordinate(r.x, stats), y = coordinate(r.y, stats)
        if (x == null || y == null) return never ? new Maybe(false, true) : Maybe.EITHER
        if (x.min == null || y.min == null) {
            boolean allNull = (x.min == null && x.nulls == x.rows) || (y.min == null && y.nulls == y.rows)
            return allNull ? Maybe.NEITHER : Maybe.EITHER
        }
        if (never) return new Maybe(false, true)
        // the bounds as the kernel converts the values (a cast to float rounds, monotonically)
        String xt = castType(r.x), yt = castType(r.y)
        double xlo = conv(x.min, xt), xhi = conv(x.max, xt), ylo = conv(y.min, yt), yhi = conv(y.max, yt)
        double[] box = r.shape.box
        boolean apart = xhi < box[0] || xlo > box[2] || yhi < box[1] || ylo > box[3]
        apart ? new Maybe(false, true) : Maybe.EITHER
    }

    /** a bare column, or a cast of one to a floating type */
    private static ColumnStats coordinate(Expr e, Map<String, ColumnStats> stats) {
        if (e instanceof Col) return stats[((Col) e).name]
        if (e instanceof Cast && ((Cast) e).operand instanceof Col && ((Cast) e).type in ['float', 'double']) {
            return stats[((Col) ((Cast) e).operand).name]
        }
        null
    }

    /** the type a spatial kernel reads a coordinate in: double, unless cast to float first */
    private static String castType(Expr e) {
        e instanceof Cast && ((Cast) e).type == 'float' ? 'float' : 'double'
    }

    /** the statistics of a bare column (or a cast of one: conversions are monotonic), else null */
    private static ColumnStats column(Expr e, Map<String, ColumnStats> stats) {
        if (e instanceof Col) return stats[((Col) e).name]
        null
    }

    private static Maybe compare(Cmp c, Map<String, ColumnStats> stats) {
        Expr colSide = c.left, litSide = c.right
        String op = c.op
        if (c.left instanceof Lit && !(c.right instanceof Lit)) { colSide = c.right; litSide = c.left; op = flip(op) }
        // x != x, x == x (DataFusion's NaN widening): true only for NaN
        if (c.left instanceof Col && c.right instanceof Col && ((Col) c.left).name == ((Col) c.right).name) {
            def s = stats[((Col) c.left).name]
            if (s == null || s.nulls < 0) return Maybe.EITHER
            boolean values = s.nulls < s.rows, nan = values && !(s.type in ['int', 'long'])
            if (op == '!=' && !c.totalOrder) return new Maybe(nan, values)
            if (op == '==' && !c.totalOrder) return new Maybe(values, nan)
            return Maybe.EITHER
        }
        ColumnStats s = null
        String colType = null
        if (colSide instanceof Col) { s = stats[((Col) colSide).name]; colType = s?.type }
        else if (colSide instanceof Cast && ((Cast) colSide).operand instanceof Col) {
            s = stats[((Col) ((Cast) colSide).operand).name]
            colType = s == null ? null : ((Cast) colSide).type   // compared in the cast's type
            if (colType == 'int' && s?.type != 'int') return Maybe.EITHER   // float to int truncates: not handled
        }
        if (s == null || !(litSide instanceof Lit)) return Maybe.EITHER
        def lit = (Lit) litSide
        if (lit.value == null) return Maybe.NEITHER                       // x op NULL is NULL
        if (s.min == null) return s.nulls == s.rows ? Maybe.NEITHER : Maybe.EITHER
        String litType = lit.type ?: 'float'
        if (s.type == 'long' || litType == 'long') {
            // 64-bit whole numbers on both sides, or nothing to say
            if (s.type != 'long' || !(litType in ['int', 'long']) || !(colSide instanceof Col)) return Maybe.EITHER
            long v = lit.value.longValue()
            int low = Long.compare(s.min.longValue(), v), high = Long.compare(s.max.longValue(), v)
            switch (op) {
                case '>': return new Maybe(high > 0, low <= 0)
                case '>=': return new Maybe(high >= 0, low < 0)
                case '<': return new Maybe(low < 0, high >= 0)
                case '<=': return new Maybe(low <= 0, high > 0)
                case '==': return new Maybe(low <= 0 && high >= 0, !(low == 0 && high == 0))
                case '!=': return new Maybe(!(low == 0 && high == 0), low <= 0 && high >= 0)
            }
            return Maybe.EITHER
        }
        // the kernels' comparison type: INT with INT exactly, else the wider floating type
        String type = colType == 'int' && litType == 'int' ? 'long' : colType == 'double' || litType == 'double' ? 'double' : 'float'
        double lo = conv(s.min, type), hi = conv(s.max, type), l = conv(lit.inDouble(), type)
        if (Double.isNaN(l)) return Maybe.EITHER
        boolean t, f
        switch (op) {
            case '>': t = hi > l; f = lo <= l; break
            case '>=': t = hi >= l; f = lo < l; break
            case '<': t = lo < l; f = hi >= l; break
            case '<=': t = lo <= l; f = hi > l; break
            case '==': t = lo <= l && l <= hi; f = !(lo == l && hi == l); break
            case '!=': t = !(lo == l && hi == l); f = lo <= l && l <= hi; break
            default: return Maybe.EITHER
        }
        // a float column may hold NaN, which min/max leave out
        if (s.type != 'int') {
            boolean nanTrue = c.totalOrder ? op in ['>', '>=', '!='] : op == '!='
            if (nanTrue) t = true else f = true
        }
        new Maybe(t, f)
    }

    /** a value in the comparison type, as the kernel converts it: (float) for float, exact for long */
    private static double conv(Object v, String type) {
        Number n = (Number) v
        switch (type) {
            case 'float': return (double) n.floatValue()
            case 'double': return n.doubleValue()
            default: return (double) n.longValue()   // INT32 values and INT literals: exact in a double
        }
    }

    private static String flip(String op) {
        switch (op) {
            case '>': return '<'
            case '>=': return '<='
            case '<': return '>'
            case '<=': return '>='
            default: return op
        }
    }
}
