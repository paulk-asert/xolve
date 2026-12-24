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
package xolve.jitsql

import ai.beestream.jitsql.calcite.JitsqlCalcite
import ai.beestream.jitsql.columnar.Catalog
import ai.beestream.jitsql.columnar.SqlType
import ai.beestream.jitsql.columnar.TableDef
import ai.beestream.jitsql.runtime.Engine
import ai.beestream.jitsql.runtime.Options
import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Field
import org.apache.calcite.plan.RelOptUtil
import org.apache.calcite.rel.RelCollations
import org.apache.calcite.rel.RelNode
import org.apache.calcite.rel.core.Aggregate
import org.apache.calcite.rel.core.AggregateCall
import org.apache.calcite.rel.logical.LogicalAggregate
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.sql.SqlAggFunction
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.fun.SqlStdOperatorTable
import org.apache.calcite.sql.type.SqlTypeName
import xolve.ops.HashAggregate
import xolve.ops.Operator
import xolve.sql.AggregateEngine
import xolve.sql.FileTable
import xolve.sql.ParquetTable

import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.util.function.Supplier

/**
 * jitSQL (beestream-ai/jitSQL) for the GROUP BYs of Xolve SQL that it can work out exactly: over whole
 * numbers, decimals, dates and strings in local Parquet files, with filters and inner, semi and anti joins.
 * <pre>
 *   new XolveSql().table('sales', path).aggregates(new JitsqlEngine())
 * </pre>
 * jitSQL adds in whole numbers, and Xolve divides and rounds what comes out as it does its own sums,
 * so the answers are the same to the last bit. A query is prepared once, and again if its files change.
 */
@CompileStatic
class JitsqlEngine implements AggregateEngine, AutoCloseable {
    /** prepared queries kept, and engines (a set of tables and the columns read of them) */
    private static final int QUERIES = 64, ENGINES = 8
    /** a query that has given more groups than this is Xolve's from then on: jitSQL makes objects of each */
    static final int MOST_GROUPS = 250_000
    /** how long a query that found no room on the GPU is Xolve's, before jitSQL may try it again */
    static final long PAUSE_MS = 10_000

    final Engine.Mode mode
    private final Options options
    private final Map<List<Object>, Opened> engines = new LinkedHashMap<>(16, 0.75f, true)
    private final Map<List<Object>, Path> links = [:]

    /**
     * {@code mode}: CPU reads the files for each query, STREAMED does so for the GPU, and the RESIDENT ones keep the columns a query has read in memory.
     * A query that finds no room on the GPU is Xolve's, and jitSQL's again if there is room later: {@code -Dtornado.device.memory=8GB} gives it more than TornadoVM's 4 GB.
     */
    JitsqlEngine(Object mode = Engine.Mode.CPU, Options options = Options.defaults()) {
        this.mode = mode instanceof Engine.Mode ? (Engine.Mode) mode : Engine.Mode.valueOf(mode.toString().toUpperCase(Locale.ROOT))
        this.options = options
    }

    String getName() { 'jitSQL' }

    Work take(Request request) {
        def gate = Gate.of(request.aggregate)
        Map<String, FileTable> tables = gate.read.keySet().collectEntries { String t -> [t, request.tables[t] ?: request.tables.find { k, v -> k.equalsIgnoreCase(t) }?.value] } as Map<String, FileTable>
        def stamps = tables.collect { String name, FileTable t -> [name, stamp(name, t)] } as List<Object>
        def sums = new Sums(request)
        def plan = JitsqlCalcite.normalize(sums.aggregate)
        Prepared query = opened(gate, tables, stamps).query(plan)
        query.failed?.refuse()
        if (query.groups > MOST_GROUPS) throw Gate.no(String.format(Locale.ROOT, '%,d groups the last time', query.groups))
        new Work() {
            String describe() { "jitSQL ($mode) does the GROUP BY and what is under it".toString() }

            Operator run(BufferAllocator allocator) { new ResultScan(JitsqlEngine.this.name + "[$mode]", request.fields, allocator, { sums.rows(query.rows()) } as Supplier<List<Object[]>>) }
        }
    }

    /** the files of a table as they are now: jitSQL keeps what it has read of their footers */
    private static List<Object> stamp(String name, FileTable t) {
        // a table format's has deletes, or columns by id, that only its own scan knows of
        if (t == null || t.class != ParquetTable) throw Gate.no("$name isn't a table of plain Parquet files")
        t.files.collect { Path f ->
            if (f.fileSystem != FileSystems.default) throw Gate.no("$f isn't a local file")
            def a = Files.readAttributes(f, BasicFileAttributes)
            [f.toAbsolutePath().toString(), a.size(), a.lastModifiedTime().toMillis(), a.fileKey()]
        } as List<Object>
    }

    private synchronized Opened opened(Gate gate, Map<String, FileTable> tables, List<Object> stamps) {
        def catalog = new Catalog()
        tables.keySet().each { String t ->
            def def_ = TableDef.table(t)
            gate.columns(t).each { String c, RelDataType type -> def_.col(c, sqlType(type)) }
            catalog.add(def_.build())
        }
        List<Object> key = [stamps, catalog.tables().toList()] as List<Object>
        def found = engines.get(key)
        if (found == null) {
            found = new Opened(new Engine(catalog, linked(tables, stamps), options), mode)
            engines.put(key, found)
            if (engines.size() > ENGINES) {
                def eldest = engines.entrySet().iterator()
                eldest.next().value.close()             // a query it is running fails, and Xolve runs that one
                eldest.remove()
            }
        }
        found
    }

    /** jitSQL reads a directory of a table's name, with files of any name: links to the table's, in their order */
    private Path linked(Map<String, FileTable> tables, List<Object> stamps) {
        links.computeIfAbsent(stamps) {
            def root = Files.createTempDirectory('xolve-jitsql')
            tables.each { String name, FileTable t ->
                def dir = Files.createDirectory(root.resolve(name))
                t.files.eachWithIndex { Path f, int i -> Files.createSymbolicLink(dir.resolve(String.format('%08d.parquet', i)), f.toAbsolutePath()) }
            }
            root
        }
    }

    private static SqlType sqlType(RelDataType t) {
        switch (t.sqlTypeName) {
            case SqlTypeName.DECIMAL: return SqlType.decimal(t.scale)
            case SqlTypeName.DATE: return SqlType.DATE
            case SqlTypeName.VARCHAR: case SqlTypeName.CHAR: return SqlType.STRING
            default:
                if (t.sqlTypeName in Gate.WHOLE) return SqlType.INTEGER
                throw Gate.no("a column of type $t")
        }
    }

    synchronized void close() {
        engines.values()*.close()
        engines.clear()
        links.values().each { Path root ->
            Files.walk(root).withCloseable { paths -> paths.sorted(Comparator.reverseOrder()).toList() }.each { Path p -> Files.deleteIfExists(p) }
        }
        links.clear()
    }

    /** an engine over some tables' columns, and the queries prepared on it */
    @CompileStatic
    private static final class Opened implements AutoCloseable {
        private final Engine engine
        private final Engine.Mode mode
        private final Map<String, Object> queries = new LinkedHashMap<String, Object>(16, 0.75f, true) {
            protected boolean removeEldestEntry(Map.Entry<String, Object> e) { this.size() > JitsqlEngine.QUERIES }
        }
        /** the columns a run has found repeating, so no join's build key again */
        private final Set<String> repeats = java.util.concurrent.ConcurrentHashMap.newKeySet()

        Opened(Engine engine, Engine.Mode mode) { this.engine = engine; this.mode = mode }

        synchronized Prepared query(RelNode plan) {
            String key = RelOptUtil.toString(plan)
            def found = queries.get(key)
            if (found == null || found instanceof Failure && ((Failure) found).over()) {
                List<String> refused = []
                def rows = JitsqlCalcite.prepareWhole(engine, mode, plan, repeats, refused, false)
                found = rows == null ? new Failure(refused.join('; '), '') : new Prepared(rows)
                queries.put(key, found)
            }
            if (found instanceof Failure) ((Failure) found).refuse()
            (Prepared) found
        }

        void close() { engine.close() }
    }

    /** a query jitSQL has compiled, and how many groups it gave when it last ran */
    @CompileStatic
    private static final class Prepared {
        private final Supplier<List<Object[]>> query
        volatile int groups
        /** the last run's failure, if it failed: whether it may be run again, and when, is for that to say */
        volatile Failure failed

        Prepared(Supplier<List<Object[]>> query) { this.query = query }

        /** one run at a time, as jitSQL has it too: whoever waited for a run that failed doesn't start another */
        synchronized List<Object[]> rows() {
            failed?.refuse()
            try {
                def rows = query.get()
                failed = null
                groups = rows.size()
                rows
            } catch (RuntimeException e) {
                failed = new Failure(e.message ?: e.toString(), 'failed the last time: ')
                throw e
            }
        }
    }

    /**
     * Why jitSQL didn't run a query. For most reasons it never will: a join whose keys weren't unique would fail every time. Room on the GPU comes and goes,
     * so a query that found none is tried again, but not at once. jitSQL gives up on a run at its first batch that fails, with another perhaps still on its way
     * through the GPU, and that one adds its sums to the totals of whatever run is on by then. (And one that never fits then fails now and then, not each time.)
     */
    @CompileStatic
    private static final class Failure {
        private final String why
        private final boolean room
        private final long at = System.nanoTime()

        Failure(String message, String before) {
            room = message =~ /Unable to allocate \d+ bytes/                       // TornadoOutOfMemoryException's: a refusal has only its message
            why = before + message.readLines()[0].replaceAll(/\x1b\[\d*m/, '')      // (TornadoVM colours some)
        }

        boolean over() { room && System.nanoTime() - at >= PAUSE_MS * 1_000_000L }

        void refuse() { if (!over()) throw Gate.no(why) }
    }

    /**
     * The aggregate as jitSQL is asked for it, and its rows as Xolve has them. An AVG is asked for as a
     * SUM and a COUNT: jitSQL's own is rounded to 16 digits before it is a DOUBLE.
     */
    @CompileStatic
    private static final class Sums {
        final Aggregate aggregate
        private final Request request
        private final int keys
        /** by aggregate: where its value is in jitSQL's row; and its COUNT, for an AVG */
        private final int[] at, counts

        Sums(Request request) {
            this.request = request
            def a = request.aggregate
            keys = a.groupSet.cardinality()
            at = new int[request.aggs.size()]
            counts = new int[at.length]
            List<AggregateCall> calls = []
            Map<String, Integer> places = [:]
            def place = { SqlAggFunction f, List<Integer> args ->
                places.computeIfAbsent("$f.name$args".toString()) {
                    calls << AggregateCall.create(f, false, false, false, [], args, -1, null, RelCollations.EMPTY, keys, a.input, null, null)
                    keys + calls.size() - 1
                }
            }
            a.aggCallList.eachWithIndex { AggregateCall c, int i ->
                def kind = c.aggregation.kind
                def fn = kind == SqlKind.COUNT ? SqlStdOperatorTable.COUNT : kind == SqlKind.MIN ? SqlStdOperatorTable.MIN : kind == SqlKind.MAX ? SqlStdOperatorTable.MAX : SqlStdOperatorTable.SUM
                at[i] = (int) place.call(fn, c.argList)
                if (kind == SqlKind.AVG) counts[i] = (int) place.call(SqlStdOperatorTable.COUNT, c.argList)
            }
            aggregate = LogicalAggregate.create(a.input, [], a.groupSet, null, calls)
        }

        /** each value a Long, a Double or a String (or NULL), as the request's fields have it */
        List<Object[]> rows(List<Object[]> from) {
            List<Object[]> out = new ArrayList<>(from.size())
            HashAggregate.Fn[] fns = request.aggs*.fn as HashAggregate.Fn[]
            Integer[] scales = request.scales as Integer[]
            for (Object[] row : from) {
                Object[] to = new Object[keys + at.length]
                for (int k = 0; k < keys; k++) to[k] = key(row[k], scales[k])
                for (int i = 0; i < at.length; i++) {
                    Object v = row[at[i]]
                    if (v == null) continue
                    switch (fns[i]) {
                        case HashAggregate.Fn.SUM: to[keys + i] = units(v, scales[keys + i]).doubleValue(); break
                        case HashAggregate.Fn.AVG: to[keys + i] = units(v, scales[keys + i]).doubleValue() / ((Number) row[counts[i]]).doubleValue(); break
                        case HashAggregate.Fn.COUNT: case HashAggregate.Fn.COUNT_STAR: to[keys + i] = key(v, null); break       // of a decimal, but none itself
                        default: to[keys + i] = key(v, scales[keys + i])
                    }
                }
                out << to
            }
            out
        }

        private static Object key(Object v, Integer scale) {
            if (v instanceof java.time.LocalDate) return ((java.time.LocalDate) v).toEpochDay()
            v instanceof Number ? (Object) units(v, scale).longValueExact() : v
        }

        private static BigDecimal units(Object v, Integer scale) {
            def d = v instanceof BigDecimal ? (BigDecimal) v : v instanceof BigInteger ? new BigDecimal((BigInteger) v) : BigDecimal.valueOf(((Number) v).longValue())
            scale == null ? d : d.movePointRight(scale)
        }
    }
}
