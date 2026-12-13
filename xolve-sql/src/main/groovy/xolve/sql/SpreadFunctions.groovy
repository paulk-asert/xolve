package xolve.sql

import groovy.transform.CompileStatic
import org.apache.calcite.sql.SqlAggFunction
import org.apache.calcite.sql.SqlFunctionCategory
import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.SqlOperator
import org.apache.calcite.sql.SqlOperatorTable
import org.apache.calcite.sql.SqlSyntax
import org.apache.calcite.sql.fun.SqlStdOperatorTable
import org.apache.calcite.sql.type.OperandTypes
import org.apache.calcite.sql.type.ReturnTypes
import org.apache.calcite.sql.type.SqlTypeTransforms
import org.apache.calcite.sql.util.SqlOperatorTables
import org.apache.calcite.sql.validate.SqlNameMatcher
import org.apache.calcite.util.Optionality

/**
 * STDDEV, VARIANCE and their _SAMP and _POP forms, as DOUBLE. Calcite's own have their argument's type, so
 * the standard deviation of an INTEGER column would be a whole number, where every other engine's isn't.
 */
@CompileStatic
class SpreadFunctions {
    private static final Map<String, SqlKind> KINDS = [STDDEV: SqlKind.STDDEV_SAMP, STDDEV_SAMP: SqlKind.STDDEV_SAMP, STDDEV_POP: SqlKind.STDDEV_POP,
                                                       VARIANCE: SqlKind.VAR_SAMP, VAR_SAMP: SqlKind.VAR_SAMP, VAR_POP: SqlKind.VAR_POP]

    static final SqlOperatorTable TABLE = SqlOperatorTables.of(KINDS.collect { String name, SqlKind kind -> (SqlOperator) new Spread(name, kind) })

    /** the standard's functions without Calcite's version of these */
    static final SqlOperatorTable STANDARD = new Without()

    @CompileStatic
    private static class Spread extends SqlAggFunction {
        Spread(String name, SqlKind kind) {
            // NULL for no values, and the _SAMP forms for one
            super(name, null, kind, ReturnTypes.DOUBLE.andThen(SqlTypeTransforms.FORCE_NULLABLE), null, OperandTypes.NUMERIC,
                    SqlFunctionCategory.NUMERIC, false, false, Optionality.FORBIDDEN)
        }
    }

    @CompileStatic
    private static class Without implements SqlOperatorTable {
        void lookupOperatorOverloads(SqlIdentifier name, SqlFunctionCategory category, SqlSyntax syntax, List<SqlOperator> found, SqlNameMatcher matcher) {
            if (name.isSimple() && KINDS.containsKey(name.getSimple().toUpperCase(Locale.ROOT))) return
            SqlStdOperatorTable.instance().lookupOperatorOverloads(name, category, syntax, found, matcher)
        }

        List<SqlOperator> getOperatorList() { SqlStdOperatorTable.instance().operatorList.findAll { !KINDS.containsKey(it.name) } }
    }
}
