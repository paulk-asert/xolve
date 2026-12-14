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
package xolve.ossie

import groovy.transform.CompileStatic
import org.apache.calcite.avatica.util.Quoting
import org.apache.calcite.config.Lex
import org.apache.calcite.rel.core.Project
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.schema.impl.AbstractTable
import org.apache.calcite.sql.parser.SqlParser
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.calcite.tools.Frameworks
import xolve.expr.Expr
import xolve.expr.RowEvaluator
import xolve.sql.RexToXolve
import xolve.sql.DateFunctions
import xolve.sql.MathFunctions
import xolve.sql.XolveSql
import org.apache.calcite.sql.util.SqlOperatorTables

/**
 * Metrics from their parts: expressions over aggregates that came from several queries, for each
 * group. They are typed by Calcite and evaluated by Xolve's {@link RowEvaluator}, as Xolve SQL does what
 * follows a GROUP BY, so a metric means the same whether one query computes it or several. Integers
 * are computed in double, as everywhere in Xolve, and one past 2^53 is refused.
 */
@CompileStatic
class Combine {
    private final List<String> parts
    private final List<Expr> expressions = []
    private final List<SqlTypeName> types = []

    /** @param metrics each metric in SQL over the parts' names
     *  @param now what CURRENT_TIMESTAMP is in them, and CURRENT_DATE the day of */
    Combine(Map<String, SqlTypeName> parts, List<String> metrics, java.time.LocalDateTime now, String zone = java.time.ZoneId.systemDefault().id) {
        this.zone = zone
        this.parts = parts.keySet().toList()
        def computed = parts.collectEntries { String n, SqlTypeName t -> [n, t in SqlTypeName.NUMERIC_TYPES ? SqlTypeName.DOUBLE : t] } as Map<String, SqlTypeName>
        metrics.each { String m ->
            if (parts.containsKey(m)) {                         // a part as it is keeps its value and type
                expressions << null
                types << null
                return
            }
            def p = project(computed, m, now)
            def rex = new RexToXolve(this.parts, p.cluster.rexBuilder)
            rex.zone = zone
            expressions << rex.output(p.projects[0])
            types << project(parts, m, now).rowType.fieldList[0].type.sqlTypeName
        }
        this.metrics = metrics
    }

    private final List<String> metrics
    /** the session's time zone */
    private final String zone

    List<Object> evaluate(Map<String, Object> values) {
        Map<String, Object> row = null
        (0..<metrics.size()).collect { int i ->
            if (expressions[i] == null) return values[metrics[i]]
            if (row == null) row = values.collectEntries { String k, Object v -> [k, v instanceof Number ? ((Number) v).doubleValue() : v] } as Map<String, Object>
            XolveSql.coerce(RowEvaluator.eval(expressions[i], row), types[i], zone)
        } as List<Object>
    }

    private static Project project(Map<String, SqlTypeName> columns, String expression, java.time.LocalDateTime now) {
        def schema = Frameworks.createRootSchema(true)
        schema.add('PARTS', new AbstractTable() {
            RelDataType getRowType(RelDataTypeFactory types) {
                def b = types.builder()
                columns.each { String n, SqlTypeName t -> b.add(n, types.createTypeWithNullability(types.createSqlType(t), true)) }
                b.build()
            }
        })
        def planner = new xolve.sql.Utf8Planner(Frameworks.newConfigBuilder().defaultSchema(schema).typeSystem(XolveSql.TYPES)
                .operatorTable(SqlOperatorTables.chain(MathFunctions.STANDARD, MathFunctions.TABLE, DateFunctions.TABLE))
                .parserConfig(SqlParser.config().withLex(Lex.JAVA).withQuoting(Quoting.DOUBLE_QUOTE).withCaseSensitive(false)).build())
        try {
            return (Project) XolveSql.withCurrentTime(planner.rel(planner.validate(XolveSql.times(planner.parse("SELECT $expression AS m FROM PARTS".toString())))).project(), now)
        } finally {
            planner.close()
        }
    }
}
