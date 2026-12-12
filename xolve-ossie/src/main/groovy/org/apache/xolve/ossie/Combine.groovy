package org.apache.xolve.ossie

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
import org.apache.xolve.expr.Expr
import org.apache.xolve.expr.RowEvaluator
import org.apache.xolve.sql.RexToXolve
import org.apache.xolve.sql.XolveSql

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

    /** @param metrics each metric in SQL over the parts' names */
    Combine(Map<String, SqlTypeName> parts, List<String> metrics) {
        this.parts = parts.keySet().toList()
        def computed = parts.collectEntries { String n, SqlTypeName t -> [n, t in SqlTypeName.NUMERIC_TYPES ? SqlTypeName.DOUBLE : t] } as Map<String, SqlTypeName>
        metrics.each { String m ->
            if (parts.containsKey(m)) {                         // a part as it is keeps its value and type
                expressions << null
                types << null
                return
            }
            def p = project(computed, m)
            expressions << new RexToXolve(this.parts, p.cluster.rexBuilder).translate(p.projects[0]).expr
            types << project(parts, m).rowType.fieldList[0].type.sqlTypeName
        }
        this.metrics = metrics
    }

    private final List<String> metrics

    List<Object> evaluate(Map<String, Object> values) {
        Map<String, Object> row = null
        (0..<metrics.size()).collect { int i ->
            if (expressions[i] == null) return values[metrics[i]]
            if (row == null) row = values.collectEntries { String k, Object v -> [k, v instanceof Number ? ((Number) v).doubleValue() : v] } as Map<String, Object>
            XolveSql.coerce(RowEvaluator.eval(expressions[i], row), types[i])
        } as List<Object>
    }

    private static Project project(Map<String, SqlTypeName> columns, String expression) {
        def schema = Frameworks.createRootSchema(true)
        schema.add('PARTS', new AbstractTable() {
            RelDataType getRowType(RelDataTypeFactory types) {
                def b = types.builder()
                columns.each { String n, SqlTypeName t -> b.add(n, types.createTypeWithNullability(types.createSqlType(t), true)) }
                b.build()
            }
        })
        def planner = Frameworks.getPlanner(Frameworks.newConfigBuilder().defaultSchema(schema)
                .parserConfig(SqlParser.config().withLex(Lex.JAVA).withQuoting(Quoting.DOUBLE_QUOTE).withCaseSensitive(false)).build())
        try {
            return (Project) planner.rel(planner.validate(planner.parse("SELECT $expression AS m FROM PARTS".toString()))).project()
        } finally {
            planner.close()
        }
    }
}
