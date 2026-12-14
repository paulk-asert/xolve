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
import org.apache.calcite.sql.SqlAggFunction
import org.apache.calcite.sql.SqlFunctionCategory
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.SqlOperator
import org.apache.calcite.sql.SqlOperatorTable
import org.apache.calcite.sql.type.OperandTypes
import org.apache.calcite.sql.type.ReturnTypes
import org.apache.calcite.sql.type.SqlTypeTransforms
import org.apache.calcite.sql.util.SqlOperatorTables
import org.apache.calcite.util.Optionality

/**
 * STDDEV, VARIANCE and their _SAMP and _POP forms, as DOUBLE. Calcite's own have their argument's type, so
 * the standard deviation of an INTEGER column would be a whole number, where every other engine's isn't. ({@link MathFunctions#STANDARD} leaves those out.)
 */
@CompileStatic
class SpreadFunctions {
    static final Map<String, SqlKind> KINDS = [STDDEV: SqlKind.STDDEV_SAMP, STDDEV_SAMP: SqlKind.STDDEV_SAMP, STDDEV_POP: SqlKind.STDDEV_POP,
                                                       VARIANCE: SqlKind.VAR_SAMP, VAR_SAMP: SqlKind.VAR_SAMP, VAR_POP: SqlKind.VAR_POP]

    static final SqlOperatorTable TABLE = SqlOperatorTables.of(KINDS.collect { String name, SqlKind kind -> (SqlOperator) new Spread(name, kind) })

    @CompileStatic
    private static class Spread extends SqlAggFunction {
        Spread(String name, SqlKind kind) {
            // NULL for no values, and the _SAMP forms for one
            super(name, null, kind, ReturnTypes.DOUBLE.andThen(SqlTypeTransforms.FORCE_NULLABLE), null, OperandTypes.NUMERIC,
                    SqlFunctionCategory.NUMERIC, false, false, Optionality.FORBIDDEN)
        }
    }
}
