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
package xolve.wayang

import groovy.transform.CompileStatic
import org.apache.calcite.config.Lex
import org.apache.calcite.sql.parser.SqlParser
import xolve.sql.XolveSql

import java.nio.file.Path

/**
 * What one Wayang execution stage on the Xolve platform adds up to: a Parquet file, filters, a
 * select list and a GROUP BY, collected operator by operator, as the JDBC platform collects SQL
 * clauses. Like the JDBC platform, the stage becomes one SQL statement; Xolve's Calcite front end
 * ({@link XolveSql}) plans it and runs it as one fused Xolve query.
 * <p>
 * Wayang's operators carry Java lambdas, which Xolve can't look into, plus, optionally, SQL text
 * (a predicate's {@code withSqlImplementation}, a key's, a reduction's). The SQL text is what Xolve
 * reads; an operator without it stays on another platform. Maps have no SQL text in Wayang, so this
 * platform adopts a convention: a map's {@code TransformationDescriptor.withSqlImplementation(table,
 * "expr AS name, ...")} is its select list.
 */
@CompileStatic
class XolveStage implements Serializable {
    String file
    List<String> columns
    final List<String> filters = []
    /** the select list of a map, or null */
    String select
    String groupBy
    String aggregates

    /** the stage as one statement over the table {@code t} */
    String toSql() {
        String base = "SELECT ${select ?: (columns ? columns.collect { quote(it) }.join(', ') : '*')} FROM t" +
                (filters ? " WHERE ${filters.collect { "($it)" }.join(' AND ')}" : '')
        groupBy ? "SELECT $groupBy, $aggregates FROM ($base) AS s GROUP BY $groupBy".toString() : base
    }

    XolveSql.Plan plan() {
        new XolveSql().table('t', Path.of(file)).plan(toSql())
    }

    String toString() { toSql() }

    private static String quote(String name) { '"' + name + '"' }

    // ---- what the mappings accept: SQL text that parses (it is validated when the stage is planned)

    private static final SqlParser.Config PARSER = SqlParser.config().withLex(Lex.JAVA)
            .withQuoting(org.apache.calcite.avatica.util.Quoting.DOUBLE_QUOTE).withCaseSensitive(false)

    static boolean expression(String text) { parses(text == null ? null : "SELECT 1 FROM t WHERE $text".toString()) }

    static boolean selectList(String text) { parses(text == null ? null : "SELECT $text FROM t".toString()) }

    static boolean aggregation(String key, String aggregates) {
        parses(key == null || aggregates == null ? null : "SELECT $key, $aggregates FROM t GROUP BY $key".toString())
    }

    private static boolean parses(String sql) {
        if (sql == null) return false
        try {
            SqlParser.create(sql, PARSER).parseQuery()
            true
        } catch (Exception ignored) {
            false
        }
    }
}
