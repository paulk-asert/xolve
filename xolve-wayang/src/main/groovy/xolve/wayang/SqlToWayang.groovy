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
import org.apache.calcite.rel.RelNode
import org.apache.calcite.rel.core.Aggregate
import org.apache.calcite.rel.core.AggregateCall
import org.apache.calcite.rel.core.Filter
import org.apache.calcite.rel.core.Project
import org.apache.calcite.rel.core.TableScan
import org.apache.calcite.rel.rel2sql.SqlImplementor
import org.apache.calcite.rex.RexBuilder
import org.apache.calcite.rex.RexInputRef
import org.apache.calcite.rex.RexNode
import org.apache.calcite.rex.RexUtil
import org.apache.calcite.sql.SqlIdentifier
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.SqlNode
import org.apache.calcite.sql.dialect.CalciteSqlDialect
import org.apache.calcite.sql.parser.SqlParserPos
import org.apache.wayang.basic.data.Record
import org.apache.wayang.basic.operators.FilterOperator
import org.apache.wayang.basic.operators.LocalCallbackSink
import org.apache.wayang.basic.operators.MapOperator
import org.apache.wayang.basic.operators.ParquetSource
import org.apache.wayang.basic.operators.ReduceByOperator
import org.apache.wayang.core.function.FunctionDescriptor
import org.apache.wayang.core.function.PredicateDescriptor
import org.apache.wayang.core.function.ReduceDescriptor
import org.apache.wayang.core.function.TransformationDescriptor
import org.apache.wayang.core.plan.wayangplan.Operator
import org.apache.wayang.core.plan.wayangplan.WayangPlan
import org.apache.wayang.core.types.DataSetType
import xolve.expr.*
import xolve.io.ParquetFormat
import xolve.sql.ParquetTable
import xolve.sql.RexToXolve
import xolve.sql.XolveSql

import java.util.function.IntFunction

/**
 * SQL to a Wayang plan, through Xolve's Calcite front end. Every function in the plan carries both
 * implementations Wayang needs to choose a platform:
 * <ul>
 *   <li>a Java lambda: the expression evaluated a row at a time by {@link RowEvaluator}, with the
 *   same semantics as Xolve's kernels, for Wayang's Java (or any row-based) platform</li>
 *   <li>its SQL text ({@code withSqlImplementation}), rendered by Calcite, which the Xolve platform
 *   (and Wayang's JDBC platforms) read</li>
 * </ul>
 * Shape: one Parquet file, [WHERE], [SELECT expressions], [GROUP BY one key with SUM, COUNT, MIN, MAX,
 * AVG]. The aggregates are decomposed the Wayang way: a map emits the key and each aggregate's input
 * (1 or 0 for a COUNT), ReduceBy combines them pairwise, and a final map (a lambda only, so it
 * stays on Java) produces AVGs and the output order.
 */
@CompileStatic
class SqlToWayang {
    final XolveSql sql

    SqlToWayang(XolveSql sql) { this.sql = sql }

    static class Translated {
        WayangPlan plan
        List<String> columns
        List<String> describe = []
    }

    Translated translate(String query, Collection<Record> sink) {
        RelNode node = sql.rel(query)
        List<Integer> permutation = null
        if (node instanceof Project && ((Project) node).input instanceof Aggregate) {
            def top = (Project) node
            if (!top.projects.every { it instanceof RexInputRef }) throw new RexToXolve.Refused('expressions over aggregates (Wayang bridge)')
            permutation = top.projects.collect { ((RexInputRef) it).index }
            node = top.input
        }
        Aggregate agg = node instanceof Aggregate ? (Aggregate) node : null
        if (agg) node = agg.input
        Project project = node instanceof Project ? (Project) node : null
        if (project) node = project.input
        Filter filter = node instanceof Filter ? (Filter) node : null
        if (filter) node = filter.input
        if (!(node instanceof TableScan)) throw new RexToXolve.Refused("${node.relTypeName} (Wayang bridge: scan, filter, project, aggregate)")

        def scan = (TableScan) node
        String tableName = scan.table.qualifiedName.last()
        def any = sql.tables[tableName] ?: sql.tables.find { k, v -> k.equalsIgnoreCase(tableName) }?.value
        // Wayang reads the table with its own Parquet source
        if (!(any instanceof ParquetTable)) throw new RexToXolve.Refused("Wayang's ParquetSource reads Parquet; $tableName is ${any?.format?.name}")
        ParquetTable table = (ParquetTable) any
        // a table format's files are read by field id, which Wayang's source doesn't do
        if (!(table.format instanceof ParquetFormat)) throw new RexToXolve.Refused("Wayang's ParquetSource reads columns by name; $tableName needs them by field id")
        if (table.files.size() != 1) throw new RexToXolve.Refused("Wayang's ParquetSource reads one file; $tableName has ${table.files.size()}")
        List<String> columns = scan.rowType.fieldNames
        // its rows hold a DECIMAL as it is, which the expressions here, in floating point or whole units, don't read
        // nor a TIMESTAMP WITH TIME ZONE
        Set<String> unread = xolve.sql.FileTable.scales(scan.rowType).keySet() + scan.rowType.fieldList.findAll { it.type.sqlTypeName == org.apache.calcite.sql.type.SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE }*.name
        if (unread) {
            def read = org.apache.calcite.plan.RelOptUtil.InputFinder.bits(
                    (project ? project.projects : (0..<columns.size()).collect { scan.cluster.rexBuilder.makeInputRef(scan, it) as RexNode }) as List<RexNode>, filter?.condition)
            def one = read.asList().collect { int i -> columns[i] }.find { it in unread }
            if (one != null) throw new RexToXolve.Refused("$one is a ${scan.rowType.getField(one, true, false).type} (Wayang bridge)")
        }
        RexBuilder rexBuilder = scan.cluster.rexBuilder
        def rex = new RexToXolve(columns, rexBuilder)
        def t = new Translated()

        List<String> source = columns.findAll { !(it in unread) }
        Operator tip = ParquetSource.create(table.files[0].toUri().toString(), source as String[])
        t.describe << "ParquetSource ${table.files[0].fileName} $columns".toString()

        if (filter) {
            Expr condition = rex.predicate(filter.condition)
            Map<String, Integer> index = indexOf(source)
            String text = render(filter.condition, columns, rexBuilder)
            def predicate = new PredicateDescriptor<Record>(
                    { Record r -> RowEvaluator.eval(condition, row(r, index)) == Boolean.TRUE } as FunctionDescriptor.SerializablePredicate<Record>,
                    Record).withSqlImplementation(text)
            tip = connect(tip, new FilterOperator<Record>(predicate))
            t.describe << "Filter $text".toString()
        }

        // the expressions of the projection, at the scan's level (a Project's are folded in)
        List<RexNode> projected = project ? project.projects : (0..<columns.size()).collect { rexBuilder.makeInputRef(scan, it) as RexNode }
        List<String> projectedNames = project ? project.rowType.fieldNames : columns

        if (!agg) {
            if (project) {
                tip = connect(tip, map(projected, projectedNames, columns, source, rex, rexBuilder))
                t.describe << "Map ${select(projected, projectedNames, columns, rexBuilder)}".toString()
            }
            t.columns = projectedNames
        } else {
            if (agg.groupSet.cardinality() != 1) throw new RexToXolve.Refused('GROUP BY one column (Wayang bridge)')
            int key = agg.groupSet.asList()[0]
            // the map before the ReduceBy: key, then each aggregate's input(s)
            List<RexNode> inputs = [projected[key]]
            List<String> names = ['k']
            List<String> reduce = []     // per input after the key: SUM, MIN or MAX
            List<List<Object>> finals = []   // per aggregate: [kind, input column(s)]
            agg.aggCallList.eachWithIndex { AggregateCall call, int i ->
                if (call.distinct || call.filterArg >= 0) throw new RexToXolve.Refused("$call (Wayang bridge)")
                RexNode arg = call.argList ? projected[call.argList[0]] : null
                switch (call.aggregation.kind) {
                    case SqlKind.SUM:
                    case SqlKind.SUM0:
                    case SqlKind.MIN:
                    case SqlKind.MAX:
                        inputs << arg; names << "v$i".toString()
                        reduce << (call.aggregation.kind in [SqlKind.MIN, SqlKind.MAX] ? call.aggregation.kind.name() : 'SUM')
                        finals << ([call.aggregation.kind.name(), names.size() - 1] as List<Object>)
                        break
                    case SqlKind.COUNT:
                        inputs << countOf(arg, rexBuilder); names << "c$i".toString(); reduce << 'SUM'
                        finals << (['COUNT', names.size() - 1] as List<Object>)
                        break
                    case SqlKind.AVG:
                        inputs << arg; names << "v$i".toString(); reduce << 'SUM'
                        inputs << countOf(arg, rexBuilder); names << "c$i".toString(); reduce << 'SUM'
                        finals << (['AVG', names.size() - 2, names.size() - 1] as List<Object>)
                        break
                    default:
                        throw new RexToXolve.Refused("aggregate ${call.aggregation.name} (Wayang bridge)")
                }
            }
            tip = connect(tip, map(inputs, names, columns, source, rex, rexBuilder))
            t.describe << "Map ${select(inputs, names, columns, rexBuilder)}".toString()

            def keyFn = new TransformationDescriptor<Record, Object>(
                    { Record r -> r.getField(0) } as FunctionDescriptor.SerializableFunction<Record, Object>, Record, Object)
                    .withSqlImplementation('t', 'k')
            String reduceSql = (1..<names.size()).collect { int c -> "${reduce[c - 1]}(${names[c]}) AS ${names[c]}" }.join(', ')
            List<String> ops = new ArrayList<>(reduce)
            def combine = new ReduceDescriptor<Record>({ Record a, Record b ->
                Object[] v = new Object[a.size()]
                v[0] = a.getField(0)
                for (int c = 1; c < v.length; c++) v[c] = combine(ops[c - 1], a.getField(c), b.getField(c))
                new Record(v)
            } as FunctionDescriptor.SerializableBinaryOperator<Record>, Record).withSqlImplementation(reduceSql)
            tip = connect(tip, new ReduceByOperator<Record, Object>(keyFn, combine, DataSetType.createDefault(Record)))
            t.describe << "ReduceBy k: $reduceSql".toString()

            // the output: key, then the aggregates (AVG = sum / count), in the query's order: a lambda only
            List<Integer> perm = permutation
            def finish = new TransformationDescriptor<Record, Record>({ Record r ->
                List<Object> out = [r.getField(0)]
                finals.each { List<Object> f -> out << result(f, r) }
                new Record(perm == null ? out : perm.collect { out[it] })
            } as FunctionDescriptor.SerializableFunction<Record, Record>, Record, Record)
            tip = connect(tip, new MapOperator<Record, Record>(finish))
            t.describe << 'Map (Java lambda only): AVG = sum / count, output order'
            t.columns = permutation == null ? agg.rowType.fieldNames : (permutation.collect { agg.rowType.fieldNames[it] } as List<String>)
        }
        def out = LocalCallbackSink.createCollectingSink(sink, Record)
        connect(tip, out)
        t.plan = new WayangPlan(out)
        t
    }

    /** a map evaluating expressions over the table's columns with the kernels' semantics ({@code source}: those in its rows), plus its select list as SQL */
    private static MapOperator<Record, Record> map(List<RexNode> exprs, List<String> names, List<String> columns, List<String> source,
                                                   RexToXolve rex, RexBuilder rexBuilder) {
        List<Expr> translated = exprs.collect { rex.output(it) }
        Map<String, Integer> index = indexOf(source)
        def fn = new TransformationDescriptor<Record, Record>({ Record r ->
            def row = row(r, index)
            new Record(translated.collect { Expr e -> e instanceof Col ? row.get(((Col) e).name) : RowEvaluator.eval(e, row) })
        } as FunctionDescriptor.SerializableFunction<Record, Record>, Record, Record)
                .withSqlImplementation('t', select(exprs, names, columns, rexBuilder))
        new MapOperator<Record, Record>(fn)
    }

    private static String select(List<RexNode> exprs, List<String> names, List<String> columns, RexBuilder rexBuilder) {
        (0..<exprs.size()).collect { int i -> "${render(exprs[i], columns, rexBuilder)} AS \"${names[i]}\"" }.join(', ')
    }

    /** 1 for a row a COUNT counts, 0 for one it doesn't (a NULL argument) */
    private static RexNode countOf(RexNode arg, RexBuilder b) {
        def one = b.makeExactLiteral(BigDecimal.ONE), zero = b.makeExactLiteral(BigDecimal.ZERO)
        arg == null ? one : b.makeCall(org.apache.calcite.sql.fun.SqlStdOperatorTable.CASE, b.makeCall(
                org.apache.calcite.sql.fun.SqlStdOperatorTable.IS_NULL, arg), zero, one)
    }

    /** SQL text for an expression over the scan's columns, as Calcite renders it */
    static String render(RexNode node, List<String> columns, RexBuilder rexBuilder) {
        def context = new SqlImplementor.SimpleContext(CalciteSqlDialect.DEFAULT,
                { int i -> new SqlIdentifier(columns[i], SqlParserPos.ZERO) as SqlNode } as IntFunction<SqlNode>)
        context.toSql(null, RexUtil.expandSearch(rexBuilder, null, node)).toSqlString(CalciteSqlDialect.DEFAULT).sql
    }

    private static Map<String, Integer> indexOf(List<String> columns) {
        Map<String, Integer> index = [:]
        columns.eachWithIndex { String c, int i -> index[c] = i }
        index
    }

    private static RowEvaluator.Row row(Record r, Map<String, Integer> index) {
        { String c -> r.getField(index[c]) } as RowEvaluator.Row
    }

    private static Object combine(String op, Object a, Object b) {
        if (a == null) return b
        if (b == null) return a
        Number x = (Number) a, y = (Number) b
        boolean integral = !(x instanceof Float || x instanceof Double || y instanceof Float || y instanceof Double)
        switch (op) {
            case 'MIN': return integral ? (Object) Math.min(x.longValue(), y.longValue()) : Math.min(x.doubleValue(), y.doubleValue())
            case 'MAX': return integral ? (Object) Math.max(x.longValue(), y.longValue()) : Math.max(x.doubleValue(), y.doubleValue())
            default: return integral ? (Object) (x.longValue() + y.longValue()) : (Object) (x.doubleValue() + y.doubleValue())
        }
    }

    private static Object result(List<Object> f, Record r) {
        switch ((String) f[0]) {
            case 'COUNT': return r.getField((int) f[1]) == null ? 0L : ((Number) r.getField((int) f[1])).longValue()
            case 'AVG':
                def s = r.getField((int) f[1]), n = r.getField((int) f[2])
                return s == null || n == null || ((Number) n).longValue() == 0 ? null : (Object) (((Number) s).doubleValue() / ((Number) n).doubleValue())
            default: return r.getField((int) f[1])
        }
    }

    private static Operator connect(Operator from, Operator to) {
        from.connectTo(0, to, 0)
        to
    }
}
