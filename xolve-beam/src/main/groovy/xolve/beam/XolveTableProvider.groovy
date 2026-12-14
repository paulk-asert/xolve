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
package xolve.beam

import groovy.transform.CompileStatic
import org.apache.beam.sdk.extensions.sql.impl.BeamTableStatistics
import org.apache.beam.sdk.extensions.sql.meta.BaseBeamTable
import org.apache.beam.sdk.extensions.sql.meta.BeamSqlTable
import org.apache.beam.sdk.extensions.sql.meta.BeamSqlTableFilter
import org.apache.beam.sdk.extensions.sql.meta.ProjectSupport
import org.apache.beam.sdk.extensions.sql.meta.Table
import org.apache.beam.sdk.extensions.sql.meta.provider.InMemoryMetaTableProvider
import org.apache.beam.sdk.options.PipelineOptions
import org.apache.beam.sdk.schemas.Schema
import org.apache.beam.sdk.values.PBegin
import org.apache.beam.sdk.values.PCollection
import org.apache.beam.sdk.values.POutput
import org.apache.beam.sdk.values.Row
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rel.rel2sql.SqlImplementor
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rel.type.RelDataTypeSystem
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexBuilder
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexNode
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexUtil
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlIdentifier
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlNode
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.dialect.CalciteSqlDialect
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParserPos
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.type.SqlTypeFactoryImpl
import xolve.sql.ParquetTable
import xolve.sql.XolveSql

import java.nio.file.Path
import java.util.function.IntFunction

/**
 * Parquet tables for Beam SQL, read by Xolve. Beam's planner offers each table the query's filters
 * (as Calcite RexNodes) and the columns it needs; the table takes what Xolve can evaluate, and
 * Beam runs everything else (computed expressions, aggregates, joins) itself, on its runner:
 * <pre>
 *   def tables = new XolveTableProvider().table('sales', '/data/sales')
 *   pipeline.apply(SqlTransform.query('SELECT ...').withDefaultTableProvider('xolve', tables))
 * </pre>
 * Beam SQL uses its own, relocated copy of Calcite, so its RexNodes can't be handed to Xolve's
 * translator directly: a filter is rendered back to SQL text, checked by Xolve's front end, and the
 * scan runs as one Xolve query per Parquet file ({@link XolveRead}).
 */
@CompileStatic
class XolveTableProvider extends InMemoryMetaTableProvider {
    /** what Beam's planner pushed into each table, for demos and tests */
    static final List<String> pushdowns = Collections.synchronizedList([])

    private final Map<String, Table> tables = new LinkedHashMap<>()

    String getTableType() { 'xolve' }

    void createTable(Table table) { tables[table.name] = table }

    void dropTable(String name) { tables.remove(name) }

    Map<String, Table> getTables() { tables }

    XolveTableProvider table(String name, String location) {
        def t = new ParquetTable(xolve.io.XolvePaths.of(location))
        Schema schema = Rows.tableSchema(t.getRowType(new org.apache.calcite.jdbc.JavaTypeFactoryImpl()))
        createTable(Table.builder().name(name).type('xolve').schema(schema).location(location).build())
        this
    }

    BeamSqlTable buildBeamSqlTable(Table table) { new XolveBeamTable(table) }

    @CompileStatic
    static class XolveBeamTable extends BaseBeamTable {
        final Schema schema
        final String name, location
        final double rows

        XolveBeamTable(Table t) {
            this.schema = t.schema
            this.name = t.name
            this.location = t.location
            this.rows = new ParquetTable(xolve.io.XolvePaths.of(location)).statistic.rowCount
        }

        Schema getSchema() { schema }

        PCollection.IsBounded isBounded() { PCollection.IsBounded.BOUNDED }

        BeamTableStatistics getTableStatistics(PipelineOptions options) { BeamTableStatistics.createBoundedTableStatistics(rows) }

        ProjectSupport supportsProjects() { ProjectSupport.WITH_FIELD_REORDERING }

        /** each filter Beam offers: rendered to SQL, kept if Xolve's front end can plan it */
        BeamSqlTableFilter constructFilter(List<RexNode> filters) {
            List<String> taken = []
            List<RexNode> left = []
            def check = new XolveSql().table('t', xolve.io.XolvePaths.of(location))
            filters.each { RexNode f ->
                String text = render(f)
                boolean ok = text != null && accepts(check, text)
                if (ok) taken << text else left << f
                pushdowns << "${ok ? 'pushed into Xolve' : 'left to Beam'}: ${text ?: f}".toString()
            }
            new XolveFilter(taken, left)
        }

        PCollection<Row> buildIOReader(PBegin begin) { read(begin, null, null) }

        PCollection<Row> buildIOReader(PBegin begin, BeamSqlTableFilter filter, List<String> fields) {
            read(begin, filter instanceof XolveFilter ? ((XolveFilter) filter).taken : null, fields)
        }

        private PCollection<Row> read(PBegin begin, List<String> conditions, List<String> fields) {
            String select = fields ? fields.collect { '"' + it + '"' }.join(', ') : '*'
            String sql = "SELECT $select FROM t" + (conditions ? " WHERE ${conditions.collect { "($it)" }.join(' AND ')}" : '')
            pushdowns << "scan: $sql".toString()
            begin.apply("Xolve scan of $name", XolveRead.query(sql).table('t', location))
        }

        POutput buildIOWriter(PCollection<Row> input) {
            throw new UnsupportedOperationException('Xolve tables are read only')
        }

        private String render(RexNode f) {
            try {
                def builder = new RexBuilder(new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT))
                def context = new SqlImplementor.SimpleContext(CalciteSqlDialect.DEFAULT,
                        { int i -> new SqlIdentifier(schema.getField(i).name, SqlParserPos.ZERO) as SqlNode } as IntFunction<SqlNode>)
                context.toSql(null, RexUtil.expandSearch(builder, null, f)).toSqlString(CalciteSqlDialect.DEFAULT).sql
            } catch (Exception ignored) {
                null
            }
        }

        private static boolean accepts(XolveSql check, String condition) {
            try {
                check.plan("SELECT * FROM t WHERE $condition".toString())
                true
            } catch (Exception ignored) {
                false
            }
        }
    }

    /** the filters Xolve evaluates (as SQL), and those it leaves to Beam */
    @CompileStatic
    static class XolveFilter implements BeamSqlTableFilter {
        final List<String> taken
        final List<RexNode> left

        XolveFilter(List<String> taken, List<RexNode> left) { this.taken = taken; this.left = left }

        List<RexNode> getNotSupported() { left }

        int numSupported() { taken.size() }

        String toString() { "XolveFilter${taken}" }
    }
}
