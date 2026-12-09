package org.apache.xolve.io

import groovy.transform.CompileStatic
import org.apache.parquet.column.statistics.Statistics
import org.apache.parquet.hadoop.metadata.BlockMetaData
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.xolve.expr.*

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
        String type          // 'int', 'float', 'double'
        Number min, max      // null if the chunk has no non-null value
        long nulls = -1      // -1: unknown
        long rows
    }

    /** whether some row of this row group may make the filter TRUE */
    static boolean mayMatch(Expr filter, BlockMetaData block) {
        Map<String, ColumnStats> stats = [:]
        for (ColumnChunkMetaData c : block.columns) {
            if (c.path.size() != 1) continue
            def s = columnStats(c, block.rowCount)
            if (s != null) stats[c.path.toDotString()] = s
        }
        analyse(filter, stats).isTrue
    }

    private static ColumnStats columnStats(ColumnChunkMetaData c, long rows) {
        String type
        switch (c.primitiveType.primitiveTypeName) {
            case PrimitiveTypeName.INT32: type = 'int'; break
            case PrimitiveTypeName.FLOAT: type = 'float'; break
            case PrimitiveTypeName.DOUBLE: type = 'double'; break
            default: return null
        }
        Statistics s = c.statistics
        if (s == null || s.empty) return null
        def cs = new ColumnStats(type: type, rows: rows)
        if (s.numNullsSet) cs.nulls = s.numNulls
        if (s.hasNonNullValue()) {
            cs.min = (Number) s.genericGetMin()
            cs.max = (Number) s.genericGetMax()
            if (isNaN(cs.min) || isNaN(cs.max)) return null
        } else if (cs.nulls != rows) {
            return null   // no min/max, but not all NULL either: nothing to go on
        }
        cs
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
        }
        Maybe.EITHER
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
            boolean values = s.nulls < s.rows, nan = values && s.type != 'int'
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
        // the kernels' comparison type: INT with INT exactly, else the wider floating type
        String type = colType == 'int' && litType == 'int' ? 'long' : colType == 'double' || litType == 'double' ? 'double' : 'float'
        double lo = conv(s.min, type), hi = conv(s.max, type), l = conv(lit.value, type)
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
