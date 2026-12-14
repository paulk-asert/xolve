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
import org.apache.beam.sdk.coders.KvCoder
import org.apache.beam.sdk.coders.RowCoder
import org.apache.beam.sdk.schemas.Schema
import org.apache.beam.sdk.transforms.Combine
import org.apache.beam.sdk.transforms.Create
import org.apache.beam.sdk.transforms.DoFn
import org.apache.beam.sdk.transforms.PTransform
import org.apache.beam.sdk.transforms.ParDo
import org.apache.beam.sdk.transforms.SerializableFunction
import org.apache.beam.sdk.values.KV
import org.apache.beam.sdk.values.PBegin
import org.apache.beam.sdk.values.PCollection
import org.apache.beam.sdk.values.Row
import org.apache.calcite.rel.RelNode
import org.apache.calcite.rel.core.Aggregate
import org.apache.calcite.rel.core.AggregateCall
import org.apache.calcite.rel.core.Filter
import org.apache.calcite.rel.core.Project
import org.apache.calcite.rel.core.RelFactories
import org.apache.calcite.rel.core.Sort
import org.apache.calcite.rel.rel2sql.RelToSqlConverter
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rex.RexInputRef
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.dialect.CalciteSqlDialect
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.calcite.tools.RelBuilder
import xolve.Query
import xolve.sql.RexToXolve
import xolve.sql.XolveSql

import java.nio.file.Path
import java.util.function.Consumer

/**
 * A SQL query over Parquet files as a Beam transform, run by Xolve on whichever runner executes
 * the pipeline (Direct, Flink, Spark...):
 * <pre>
 *   PCollection&lt;Row&gt; rows = pipeline.apply(XolveRead.query('SELECT region, SUM(price * qty) AS revenue
 *       FROM sales WHERE price &gt; 20 GROUP BY region').table('sales', '/data/sales'))
 * </pre>
 * Each Parquet file is one element, so the work spreads over the runner's workers. A worker runs
 * the query on its files with Xolve's Calcite front end: scan, filter, projection and aggregation
 * fused into generated kernels, on the GPU or the CPU. For a GROUP BY the query is split the way
 * distributed engines split it: each worker computes partial aggregates (an AVG becomes a SUM and a
 * COUNT), {@code Combine.perKey} merges them, and a last step finishes AVGs and orders the output.
 * <p>
 * Supported: [WHERE] [SELECT expressions] [GROUP BY ... with SUM, COUNT, MIN, MAX, AVG]. HAVING,
 * ORDER BY and LIMIT over a distributed result are refused, as are other aggregates.
 */
@CompileStatic
class XolveRead extends PTransform<PBegin, PCollection<Row>> {
    final String sql
    String tableName
    String location
    String backend = 'auto'

    private XolveRead(String sql) { this.sql = sql }

    static XolveRead query(String sql) { new XolveRead(sql) }

    XolveRead table(String name, String location) { this.tableName = name; this.location = location; this }

    /** cpu, gpu or auto (the default: TornadoVM when the worker's JVM has it) */
    XolveRead backend(String name) { this.backend = name; this }

    /** how the query was split, for demos and tests */
    String describe

    /** where workers' kernels ran ("tornado in <thread>"), for demos and tests */
    static final Set<String> ranOn = java.util.concurrent.ConcurrentHashMap.newKeySet()

    PCollection<Row> expand(PBegin begin) {
        def engine = new XolveSql().table(tableName, xolve.io.XolvePaths.of(location))
        List<String> files = engine.tables[tableName].files.collect { xolve.io.XolvePaths.string(it) }
        RelNode rel = engine.rel(sql)

        List<Integer> permutation = null
        RelNode node = rel
        if (node instanceof Project && ((Project) node).input instanceof Aggregate &&
                ((Project) node).projects.every { it instanceof RexInputRef }) {
            permutation = ((Project) node).projects.collect { ((RexInputRef) it).index }
            node = ((Project) node).input
        }
        if (!(node instanceof Aggregate)) {
            checkNoAggregate(rel)
            engine.plan(sql)      // refuse now, while the pipeline is built, not in a worker
            Schema schema = Rows.schema(rel.rowType, null)
            describe = "per file: $sql".toString()
            return begin.apply('Parquet files', Create.of(files))
                    .apply('Xolve per file', ParDo.of(new PerFile(tableName, sql, schema, backend)))
                    .setRowSchema(schema)
        }

        def agg = (Aggregate) node
        if (agg.groupSets.size() != 1) throw new RexToXolve.Refused('GROUPING SETS')
        def partial = partial(agg)
        String partialSql = new RelToSqlConverter(CalciteSqlDialect.DEFAULT).visitRoot(partial.rel).asStatement()
                .toSqlString(CalciteSqlDialect.DEFAULT).sql
        engine.plan(partialSql)   // refuse now, while the pipeline is built, not in a worker
        int keys = agg.groupSet.cardinality()
        Schema partialSchema = Rows.schema(partial.rel.rowType, partial.types)
        Schema keySchema = Rows.subSchema(partialSchema, 0, keys)
        Schema valueSchema = Rows.subSchema(partialSchema, keys, partialSchema.fieldCount)
        Schema outSchema = Rows.permute(Rows.schema(agg.rowType, partial.outputTypes), permutation)
        describe = "per file: $partialSql\nthen Combine.perKey: ${partial.ops}, then ${partial.finals}".toString()

        PCollection<Row> partials = begin.apply('Parquet files', Create.of(files))
                .apply('Xolve partial aggregate per file', ParDo.of(new PerFile(tableName, partialSql, partialSchema, backend)))
                .setRowSchema(partialSchema)
        partials.apply('Key by group', ParDo.of(new KeyBy(keys, keySchema, valueSchema)))
                .setCoder(KvCoder.of(RowCoder.of(keySchema), RowCoder.of(valueSchema)))
                .apply('Merge partials', Combine.<Row, Row> perKey(new Merge(partial.ops, valueSchema)))
                .apply('Finish', ParDo.of(new Finish(partial.finals, keys, outSchema, permutation)))
                .setRowSchema(outSchema)
    }

    private static void checkNoAggregate(RelNode rel) {
        if (rel instanceof Aggregate) throw new RexToXolve.Refused('an aggregate below other operators (HAVING, expressions over aggregates)')
        if (rel instanceof Sort) throw new RexToXolve.Refused('ORDER BY / LIMIT over a distributed result (sort in the pipeline)')
        rel.inputs.each { checkNoAggregate(it) }
    }

    /** the aggregate as partial aggregates, and how to merge and finish them */
    static class Partial {
        RelNode rel
        /** per partial value column: SUM, MIN or MAX (how partials merge) */
        List<String> ops = []
        /** Beam types of the partial columns after the keys (null = from SQL) */
        List<Schema.FieldType> types = []
        /** per output aggregate: [kind, partial column, (count column)] */
        List<List<Object>> finals = []
        List<Schema.FieldType> outputTypes = []
    }

    private static Partial partial(Aggregate agg) {
        RelBuilder b = RelFactories.LOGICAL_BUILDER.create(agg.cluster, null)
        b.push(agg.input)
        def p = new Partial()
        List<RelBuilder.AggCall> calls = []
        int keys = agg.groupSet.cardinality()
        agg.groupSet.asList().each { int k -> p.types << (Schema.FieldType) null; p.outputTypes << (Schema.FieldType) null }
        agg.aggCallList.eachWithIndex { AggregateCall call, int i ->
            if (call.distinct || call.filterArg >= 0) throw new RexToXolve.Refused("$call")
            def arg = call.argList ? b.field(call.argList[0]) : null
            boolean integral = arg != null && arg.type.sqlTypeName in [SqlTypeName.INTEGER, SqlTypeName.BIGINT, SqlTypeName.SMALLINT, SqlTypeName.TINYINT]
            Schema.FieldType valueType = integral ? Schema.FieldType.INT64 : Schema.FieldType.DOUBLE
            int column = keys + calls.size()
            switch (call.aggregation.kind) {
                case SqlKind.SUM:
                case SqlKind.SUM0:
                    calls << b.sum(false, "s$i".toString(), arg); p.ops << 'SUM'; p.types << valueType
                    p.finals << (['VALUE', column] as List<Object>); p.outputTypes << valueType
                    break
                case SqlKind.MIN:
                case SqlKind.MAX:
                    boolean min = call.aggregation.kind == SqlKind.MIN
                    calls << (min ? b.min("m$i".toString(), arg) : b.max("m$i".toString(), arg))
                    p.ops << (min ? 'MIN' : 'MAX'); p.types << valueType
                    p.finals << (['VALUE', column] as List<Object>); p.outputTypes << valueType
                    break
                case SqlKind.COUNT:
                    calls << (arg == null ? b.countStar("c$i".toString()) : b.count(false, "c$i".toString(), arg))
                    p.ops << 'SUM'; p.types << Schema.FieldType.INT64
                    p.finals << (['VALUE', column] as List<Object>); p.outputTypes << Schema.FieldType.INT64
                    break
                case SqlKind.AVG:
                    calls << b.sum(false, "s$i".toString(), arg) << b.count(false, "c$i".toString(), arg)
                    p.ops << 'SUM' << 'SUM'; p.types << Schema.FieldType.DOUBLE << Schema.FieldType.INT64
                    p.finals << (['AVG', column, column + 1] as List<Object>); p.outputTypes << Schema.FieldType.DOUBLE
                    break
                default:
                    throw new RexToXolve.Refused("aggregate ${call.aggregation.name} (distributed)")
            }
        }
        p.rel = b.aggregate(b.groupKey(agg.groupSet), calls as Iterable<RelBuilder.AggCall>).build()
        p
    }

    // ---- the pipeline's functions

    /** runs the (partial) query on one Parquet file and emits its rows */
    @CompileStatic
    static class PerFile extends DoFn<String, Row> {
        final String table, sql, backend
        final Schema schema

        PerFile(String table, String sql, Schema schema, String backend) {
            this.table = table; this.sql = sql; this.schema = schema; this.backend = backend
        }

        @ProcessElement
        void processElement(@Element String file, OutputReceiver<Row> out) {
            def plan = new XolveSql().table(table, xolve.io.XolvePaths.of(file)).plan(sql)
            def profile = XolveSql.run(plan, Query.backend(backend), { Object[] values -> out.output(Rows.row(schema, values)) } as Consumer<Object[]>)
            profile.each { String line ->
                def m = line =~ /on (tornado|cpu)/
                if (m.find()) ranOn << "${m.group(1)} in ${Thread.currentThread().name.replaceAll(/[ (]?\(?\d+\/\d+\)?.*/, '')}".toString()
            }
        }
    }

    @CompileStatic
    static class KeyBy extends DoFn<Row, KV<Row, Row>> {
        final int keys
        final Schema keySchema, valueSchema

        KeyBy(int keys, Schema keySchema, Schema valueSchema) { this.keys = keys; this.keySchema = keySchema; this.valueSchema = valueSchema }

        @ProcessElement
        void processElement(@Element Row r, OutputReceiver<KV<Row, Row>> out) {
            List<Object> values = r.values
            out.output(KV.of(Row.withSchema(keySchema).addValues(values.subList(0, keys)).build(),
                    Row.withSchema(valueSchema).addValues(values.subList(keys, values.size())).build()))
        }
    }

    /** merges partial aggregates: SUMs add, MINs and MAXs compare, NULLs (empty partials) are skipped */
    @CompileStatic
    static class Merge implements SerializableFunction<Iterable<Row>, Row> {
        final List<String> ops
        final Schema schema

        Merge(List<String> ops, Schema schema) { this.ops = ops; this.schema = schema }

        Row apply(Iterable<Row> rows) {
            Object[] acc = new Object[ops.size()]
            for (Row r : rows) {
                for (int c = 0; c < acc.length; c++) acc[c] = merge(ops[c], acc[c], r.getValue(c))
            }
            Row.withSchema(schema).addValues(acc).build()
        }

        private static Object merge(String op, Object a, Object b) {
            if (a == null) return b
            if (b == null) return a
            if (a instanceof Long) {
                long x = (Long) a, y = ((Number) b).longValue()
                return op == 'SUM' ? x + y : op == 'MIN' ? Math.min(x, y) : Math.max(x, y)
            }
            double x = ((Number) a).doubleValue(), y = ((Number) b).doubleValue()
            op == 'SUM' ? x + y : op == 'MIN' ? Math.min(x, y) : Math.max(x, y)
        }
    }

    @CompileStatic
    static class Finish extends DoFn<KV<Row, Row>, Row> {
        final List<List<Object>> finals
        final int keys
        final Schema schema
        final List<Integer> permutation

        Finish(List<List<Object>> finals, int keys, Schema schema, List<Integer> permutation) {
            this.finals = finals; this.keys = keys; this.schema = schema; this.permutation = permutation
        }

        @ProcessElement
        void processElement(@Element KV<Row, Row> kv, OutputReceiver<Row> out) {
            List<Object> row = new ArrayList<>(kv.key.values)
            List<Object> partials = kv.value.values
            finals.each { List<Object> f ->
                if (f[0] == 'AVG') {
                    def s = partials[(int) f[1] - keys], n = partials[(int) f[2] - keys]
                    row << (s == null || n == null || ((Number) n).longValue() == 0 ? null : (Object) (((Number) s).doubleValue() / ((Number) n).doubleValue()))
                } else {
                    row << partials[(int) f[1] - keys]
                }
            }
            List<Object> ordered = permutation == null ? row : permutation.collect { int i -> row[i] }
            out.output(Rows.row(schema, ordered as Object[]))
        }
    }
}
