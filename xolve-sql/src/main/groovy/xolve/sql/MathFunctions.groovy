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
package xolve.sql

import groovy.transform.CompileStatic
import org.apache.calcite.sql.SqlFunction
import org.apache.calcite.sql.SqlFunctionCategory
import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.SqlOperator
import org.apache.calcite.sql.SqlOperatorTable
import org.apache.calcite.sql.SqlSyntax
import org.apache.calcite.sql.fun.SqlLibraryOperators
import org.apache.calcite.sql.fun.SqlStdOperatorTable
import org.apache.calcite.sql.type.OperandTypes
import org.apache.calcite.sql.type.ReturnTypes
import org.apache.calcite.sql.type.SqlTypeTransforms
import org.apache.calcite.sql.util.SqlOperatorTables
import org.apache.calcite.sql.validate.SqlNameMatcher

/**
 * Functions of numbers beside the standard's: GREATEST and LEAST (NULL if any argument is, as SQL:2023 has
 * them; Calcite makes a CASE of them, so they take dates, times and strings too), TRUNC (the standard's is called TRUNCATE), TANH, and MOD of any numbers, where Calcite's takes whole ones.
 * SQRT is the standard's, but stays itself: Calcite makes {@code POWER(x, 0.5)} of its own, which may drift on a device,
 * where a square root doesn't. {@code XOLVE_LOG(base, x)} has a name of its own, since engines put LOG's base first or last.
 */
@CompileStatic
class MathFunctions {
    static final SqlFunction MOD = new SqlFunction('MOD', SqlKind.MOD, ReturnTypes.LEAST_RESTRICTIVE.andThen(SqlTypeTransforms.TO_NULLABLE), null,
            OperandTypes.NUMERIC_NUMERIC, SqlFunctionCategory.NUMERIC)
    static final SqlFunction TRUNC = new SqlFunction('TRUNC', SqlKind.OTHER_FUNCTION, ReturnTypes.ARG0_NULLABLE, null,
            OperandTypes.NUMERIC.or(OperandTypes.NUMERIC_INT32), SqlFunctionCategory.NUMERIC)
    static final SqlFunction LOG = new SqlFunction('XOLVE_LOG', SqlKind.OTHER_FUNCTION, ReturnTypes.DOUBLE_NULLABLE, null,
            OperandTypes.NUMERIC_NUMERIC, SqlFunctionCategory.NUMERIC)

    static final SqlFunction SQRT = new SqlFunction('SQRT', SqlKind.OTHER_FUNCTION, ReturnTypes.DOUBLE_NULLABLE, null,
            OperandTypes.NUMERIC, SqlFunctionCategory.NUMERIC)

    static final SqlOperatorTable TABLE = SqlOperatorTables.of(MOD, TRUNC, LOG, SQRT, SqlLibraryOperators.TANH, SqlLibraryOperators.GREATEST, SqlLibraryOperators.LEAST)

    /** the standard's functions, but those Xolve SQL has its own of: MOD and SQRT here, and {@link SpreadFunctions} */
    static final SqlOperatorTable STANDARD = new Without((['MOD', 'SQRT'] + SpreadFunctions.KINDS.keySet()) as Set<String>)

    @CompileStatic
    private static class Without implements SqlOperatorTable {
        private final Set<String> names

        Without(Set<String> names) { this.names = names }

        void lookupOperatorOverloads(SqlIdentifier name, SqlFunctionCategory category, SqlSyntax syntax, List<SqlOperator> found, SqlNameMatcher matcher) {
            if (name.isSimple() && name.getSimple().toUpperCase(Locale.ROOT) in names) return
            SqlStdOperatorTable.instance().lookupOperatorOverloads(name, category, syntax, found, matcher)
        }

        List<SqlOperator> getOperatorList() { SqlStdOperatorTable.instance().operatorList.findAll { !(it.name in names) } }
    }
}
