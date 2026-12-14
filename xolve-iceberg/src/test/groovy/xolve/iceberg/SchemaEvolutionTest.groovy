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
package xolve.iceberg

import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.DataFiles
import org.apache.iceberg.PartitionKey
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Schema
import org.apache.iceberg.Table
import org.apache.iceberg.TableProperties
import org.apache.iceberg.data.GenericRecord
import org.apache.iceberg.data.IcebergGenerics
import org.apache.iceberg.data.parquet.GenericParquetWriter
import org.apache.iceberg.expressions.Literal
import org.apache.iceberg.hadoop.HadoopTables
import org.apache.iceberg.mapping.MappingUtil
import org.apache.iceberg.mapping.NameMappingParser
import org.apache.iceberg.parquet.Parquet
import org.apache.iceberg.types.Types
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.exec.CpuBackend
import xolve.expr.TimeFn
import xolve.io.TableCache
import xolve.sql.RexToXolve
import xolve.sql.XolveSql

import java.nio.file.Path
import java.time.LocalDate
import java.time.LocalDateTime

import static org.junit.jupiter.api.Assertions.assertThrows
import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * Tables whose schema changed between appends, every cell against Iceberg's own generic reader: what
 * reading columns by field id, rather than by name, is for.
 */
class SchemaEvolutionTest {
    @TempDir
    Path dir

    static final Schema START = new Schema(
            Types.NestedField.required(1, 'id', Types.IntegerType.get()),
            Types.NestedField.optional(2, 'a', Types.IntegerType.get()),
            Types.NestedField.optional(3, 'b', Types.IntegerType.get()),
            Types.NestedField.optional(4, 'x', Types.FloatType.get()),
            Types.NestedField.optional(5, 's', Types.StringType.get()),
            Types.NestedField.optional(6, 'd', Types.DateType.get()))

    @AfterEach
    void noCache() { TableCache.disable() }

    Table create(String name, int version = 2, Schema schema = START, PartitionSpec spec = PartitionSpec.unpartitioned()) {
        new HadoopTables(new Configuration()).create(schema, spec, [(TableProperties.FORMAT_VERSION): "$version".toString()], dir.resolve(name).toString())
    }

    /** one data file of n rows in the table's current schema, every third value NULL where it may be; only {@code written}'s columns in the file */
    static void append(Table t, int from, int n, Schema written = t.schema(), Map<String, Object> fixed = [:]) {
        def random = new Random(from)
        def records = (0..<n).collect { int i ->
            def r = GenericRecord.create(t.schema())
            t.schema().columns().each { f -> r.setField(f.name(), fixed.containsKey(f.name()) ? fixed[f.name()] : value(f, from + i, random)) }
            r
        }
        def out = t.io().newOutputFile("${t.location()}/data/${UUID.randomUUID()}.parquet")
        def key = new PartitionKey(t.spec(), t.schema())
        if (t.spec().partitioned) key.partition(new org.apache.iceberg.data.InternalRecordWrapper(t.schema().asStruct()).wrap(records[0]))
        def writer = Parquet.writeData(out).schema(written).withSpec(t.spec()).withPartition(t.spec().partitioned ? key : null)
                .createWriterFunc { Schema s, type -> GenericParquetWriter.create(s, type) }.overwrite().build()
        writer.withCloseable { w ->
            records.each { r ->
                def row = GenericRecord.create(written)
                written.columns().each { f -> row.setField(f.name(), r.getField(f.name())) }
                w.write(row)
            }
        }
        t.newAppend().appendFile(writer.toDataFile()).commit()
    }

    static Object value(Types.NestedField f, int i, Random random) {
        if (f.name() == 'id') return i
        if (f.optional && random.nextInt(3) == 0) return null
        switch (f.type().typeId().name()) {
            case 'INTEGER': return random.nextInt(50) + f.fieldId() * 1000
            case 'LONG': return random.nextInt(50) + (1L << 40)
            case 'FLOAT': return (float) (random.nextInt(1000) / 8f + f.fieldId())
            case 'DOUBLE': return random.nextDouble() * 1000
            case 'STRING': return "s${f.fieldId()}-${random.nextInt(6)}".toString()
            case 'DATE': return LocalDate.of(2026, 1, 1).plusDays(random.nextInt(300))
            case 'DECIMAL': def d = (Types.DecimalType) f.type(); return BigDecimal.valueOf(random.nextInt(1_999_999) - 999_999L, d.scale())
            case 'TIMESTAMP':
                def at = LocalDateTime.of(2026, 1, 1, 0, 0).plus((long) (random.nextDouble() * 1e13d), java.time.temporal.ChronoUnit.MICROS)
                return ((Types.TimestampType) f.type()).shouldAdjustToUTC() ? at.atOffset(java.time.ZoneOffset.UTC) : at
        }
    }

    static Object plain(Object v) {
        v instanceof org.apache.arrow.vector.util.Text || v instanceof CharSequence ? v.toString()
                : v instanceof LocalDate ? (int) v.toEpochDay() : v instanceof java.time.OffsetDateTime ? v.toInstant() : v
    }

    /** the rows as Iceberg reads them (from files with deletes, it adds a _pos column) */
    static List<Map<String, Object>> iceberg(Table t, Long snapshot = null) {
        def read = IcebergGenerics.read(t)
        if (snapshot != null) read = read.useSnapshot(snapshot)
        read.build().withCloseable { rows -> rows.collect { r -> r.struct().fields().findAll { it.name() != '_pos' }.collectEntries { f -> [f.name(), plain(r.getField(f.name()))] } } }.sort { it.id }
    }

    static List<Map<String, Object>> xolve(Query q) {
        q.execute(new CpuBackend()).rows.collect { Map r -> r.collectEntries { k, v -> [k, plain(v)] } }.sort { it.id }
    }

    /** every cell of the table, as Iceberg reads it; and again twice with a cache, filled then used */
    static void same(Table t, Long snapshot = null) {
        def expected = iceberg(t, snapshot)
        assert expected
        def check = {
            def actual = xolve(XolveIceberg.load(t.location()).query(null, snapshot))
            assert actual.size() == expected.size()
            expected.eachWithIndex { e, int i -> assert actual[i] == e }
        }
        check()
        TableCache.shared() ?: TableCache.enable('200MB')
        check()
        long hits = TableCache.shared().hits, misses = TableCache.shared().misses
        check()
        assert TableCache.shared().hits > hits && TableCache.shared().misses == misses    // all of it from the cache
    }

    /** the changes a table sees in its life, rows appended after each, and all of it read after each */
    @Test
    void everyCellAsIcebergReadsItThroughEveryChange() {
        def t = create('evolving')
        int n = 0
        def step = { Closure change ->
            if (change) { def u = t.updateSchema(); change(u); u.commit() }
            append(t, n, 5_000)
            n += 5_000
            same(t)
        }
        step(null)
        step { it.renameColumn('a', 'alpha') }
        step { it.deleteColumn('b') }
        step { it.addColumn('b', Types.IntegerType.get()) }                  // a new column under an old one's name
        step { it.renameColumn('alpha', 'b2').moveFirst('s') }
        step { it.renameColumn('b', 'b2').renameColumn('b2', 'b') }          // two columns swap names
        step { it.updateColumn('b', Types.LongType.get()).updateColumn('x', Types.DoubleType.get()) }
        step { it.deleteColumn('s').addColumn('s', Types.IntegerType.get()) }   // and in another type
        assert XolveIceberg.load(t.location()).plan().files.size() == 8
    }

    @Test
    void aDroppedColumnsValuesDontComeBackUnderItsName() {
        def t = create('readded')
        append(t, 0, 2_000)
        t.updateSchema().deleteColumn('x').commit()
        t.updateSchema().addColumn('x', Types.FloatType.get()).commit()
        def table = XolveIceberg.load(t.location())
        assert table.query('x >= 0').aggregate([], count()).execute(new CpuBackend()).rows[0]?.count in [null, 0L, 0]
        assert table.query().aggregate([], count()).execute(new CpuBackend()).rows[0].count == 2_000
        append(t, 2_000, 2_000)
        same(t)
    }

    @Test
    void anOlderSnapshotIsReadInItsOwnSchema() {
        def t = create('travel')
        append(t, 0, 3_000)
        long first = t.currentSnapshot().snapshotId()
        t.updateSchema().renameColumn('a', 'alpha').deleteColumn('b').commit()
        append(t, 3_000, 3_000)
        same(t)
        same(t, first)
        // a filter names the snapshot's columns, for pruning too
        def got = xolve(XolveIceberg.load(t.location()).query('b > 3020', first))
        assert got && got == iceberg(t, first).findAll { it.b != null && it.b > 3020 }
    }

    @Test
    void filtersAndGroupsOverColumnsSomeFilesDontHave() {
        def t = create('queries')
        append(t, 0, 4_000)
        t.updateSchema().renameColumn('a', 'alpha').addColumn('tag', Types.StringType.get()).addColumn('k', Types.IntegerType.get())
                .updateColumn('x', Types.DoubleType.get()).updateColumn('b', Types.LongType.get()).commit()
        append(t, 4_000, 4_000)
        def rows = iceberg(t)
        def sql = new XolveSql().table('t', XolveIceberg.load(t.location()).sqlTable())
        def run = { String q -> sql.execute(q, new CpuBackend()).rows.collect { r -> r.collect { plain(it) } } }

        def groups = { String c -> rows.groupBy { it[c] }.collectEntries { k, v -> [k, v.size() as long] } }
        ['tag', 'k', 'alpha'].each { String c ->
            assert run("SELECT $c, COUNT(*) FROM t GROUP BY $c").collectEntries { [it[0], it[1] as long] } == groups(c), c
        }
        assert run('SELECT COUNT(*) FROM t')[0][0] == 8_000
        assert run("SELECT COUNT(*) FROM t WHERE tag = 's8-1'")[0][0] == rows.count { it.tag == 's8-1' }
        def tagId = t.schema().findField('tag').fieldId()
        assert rows.count { it.tag == "s$tagId-1" } > 0
        assert run("SELECT COUNT(*) FROM t WHERE tag = 's$tagId-1'")[0][0] == rows.count { it.tag == "s$tagId-1" }
        assert run('SELECT COUNT(*) FROM t WHERE tag IS NULL')[0][0] == rows.count { it.tag == null }
        assert run('SELECT COUNT(*) FROM t WHERE k IS NOT NULL AND alpha > 2020')[0][0] == rows.count { it.k != null && it.alpha != null && it.alpha > 2020 }
        // 4.1 isn't a FLOAT: a widened column is compared as a DOUBLE
        assert run('SELECT COUNT(*) FROM t WHERE x > 4.1')[0][0] == rows.count { it.x != null && it.x > 4.1d }
        double total = rows.sum { it.x ?: 0d }
        assert Math.abs((double) run('SELECT SUM(x) FROM t')[0][0] - total) <= 1e-9 * total
    }

    @Test
    void statisticsPruneRowGroupsByTheRightColumn() {
        def t = create('pruned')
        append(t, 0, 2_000, t.schema(), [a: 1, b: 100])
        t.updateSchema().renameColumn('a', 'c').commit()
        t.updateSchema().renameColumn('b', 'a').commit()
        t.updateSchema().renameColumn('c', 'b').commit()
        // by the old names' statistics, a = 100 would rule the file out
        def q = { String f -> xolve(XolveIceberg.load(t.location()).query(f)).size() }
        assert q('a == 100') == 2_000 && q('a == 1') == 0 && q('b == 1') == 2_000
        // and a GROUP BY takes its slots from the right column's range
        def groups = { String k -> XolveIceberg.load(t.location()).query().aggregate([k], count()).execute(new CpuBackend()).rows }
        assert groups('a').collect { [it.a, it.count as int] } == [[100, 2_000]] && groups('b').collect { [it.b, it.count as int] } == [[1, 2_000]]
        // x is FLOAT 0.1 in the file and DOUBLE in the table: 0.1f is more than 0.1
        def w = create('widened')
        append(w, 0, 100, w.schema(), [x: 0.1f])
        w.updateSchema().updateColumn('x', Types.DoubleType.get()).commit()
        def sql = new XolveSql().table('w', XolveIceberg.load(w.location()).sqlTable())
        assert sql.execute('SELECT COUNT(*) FROM w WHERE x > CAST(0.1 AS DOUBLE)', new CpuBackend()).rows[0][0] == 100
        // an untyped 0.1 is a FLOAT in Xolve's own syntax, for the statistics as for the kernels
        def n = { String f -> xolve(XolveIceberg.load(w.location()).query(f)).size() }
        assert n('x == 0.1') == 100 && n('x <= 0.1') == 100 && n('x > 0.1') == 0 && n('x > 0.09') == 100
    }

    @Test
    void oldRowsHaveAColumnsInitialDefault() {
        def t = create('defaults', 3)
        append(t, 0, 3_000)
        t.updateSchema()
                .addColumn('di', Types.IntegerType.get(), Literal.of(7))
                .addColumn('dl', Types.LongType.get(), Literal.of(1L << 40))
                .addColumn('df', Types.FloatType.get(), Literal.of(1.5f))
                .addColumn('dd', Types.DoubleType.get(), Literal.of(2.25d))
                .addColumn('ds', Types.StringType.get(), Literal.of('none'))
                .addRequiredColumn('dt', Types.DateType.get(), Literal.of('2026-12-13').to(Types.DateType.get()))
                .commit()
        append(t, 3_000, 3_000)
        assert iceberg(t)[0].subMap(['di', 'dl', 'ds']) == [di: 7, dl: 1L << 40, ds: 'none']
        same(t)
        def rows = iceberg(t)
        def grouped = XolveIceberg.load(t.location()).query().aggregate(['di'], count()).execute(new CpuBackend()).rows
        assert grouped.collectEntries { [it.di, it.count as long] } == rows.groupBy { it.di }.collectEntries { k, v -> [k, v.size() as long] }
        assert xolve(XolveIceberg.load(t.location()).query("ds == 'none'")).size() == rows.count { it.ds == 'none' }
    }

    @Test
    void aPartitionColumnLeftOutOfTheFileComesFromTheMetadata() {
        def spec = PartitionSpec.builderFor(START).identity('a').identity('s').bucket('b', 4).build()
        def t = create('partitioned', 2, START, spec)
        def without = new Schema(START.columns().findAll { !(it.name() in ['a', 's']) })
        append(t, 0, 1_000, without, [a: 5, s: 'five', b: 1])
        append(t, 1_000, 1_000, without, [a: null, s: null, b: 1])
        append(t, 2_000, 1_000, t.schema(), [a: 6, s: 'six', b: 1])
        def rows = xolve(XolveIceberg.load(t.location()).query())
        assert rows.collect { [it.a, it.s] }.countBy { it } == [([5, 'five']): 1_000, ([null, null]): 1_000, ([6, 'six']): 1_000]
        same(t)
        // a bucket is not the column's value: a file without the column has NULL, not the bucket
        def noB = new Schema(START.columns().findAll { it.name() != 'b' })
        append(t, 3_000, 10, noB, [a: 7, s: 'seven', b: 1])
        assert xolve(XolveIceberg.load(t.location()).query('a == 7'))*.b == [null] * 10
        same(t)
    }

    @Test
    void filesWithoutFieldIdsNeedANameMapping() {
        def schema = new Schema(START.columns().findAll { it.name() != 'd' })     // Xolve doesn't write DATE columns
        def t = create('imported', 2, schema)
        append(t, 0, 1_000)
        def source = XolveIceberg.load(t.location()).query()
        // Xolve's own writer, like any writer that knows nothing of Iceberg, gives its columns no ids
        def file = source.write(dir.resolve('plain.parquet'), new CpuBackend()).files[0]
        def imported = create('imported2', 2, schema)
        imported.newAppend().appendFile(DataFiles.builder(PartitionSpec.unpartitioned()).withPath(file.toString())
                .withFileSizeInBytes(java.nio.file.Files.size(file)).withRecordCount(1_000).build()).commit()
        def e = assertThrows(RexToXolve.Refused) { XolveIceberg.load(imported.location()).plan() }
        assert e.message.contains('no field ids') && e.message.contains('name mapping'), e.message

        imported.updateProperties().set(TableProperties.DEFAULT_NAME_MAPPING, NameMappingParser.toJson(MappingUtil.create(imported.schema()))).commit()
        same(imported)
        imported.updateSchema().renameColumn('a', 'alpha').commit()              // Iceberg keeps the old name in the mapping
        append(imported, 1_000, 1_000)
        same(imported)
    }

    /** read, pruned by a partition of days and by statistics, with a default for older files */
    @Test
    void timestamps() {
        def schema = new Schema(Types.NestedField.required(1, 'id', Types.IntegerType.get()), Types.NestedField.optional(2, 'ts', Types.TimestampType.withoutZone()))
        def t = create('times', 3, schema, PartitionSpec.builderFor(schema).day('ts').build())
        (0..<6).each { int d -> append(t, d * 500, 500, t.schema(), [ts: LocalDateTime.of(2026, 3, 1 + d, 10, 20, 30, 123_456_000)]) }
        t.updateSchema().addColumn('later', Types.TimestampType.withoutZone(), 'added', Literal.of(TimeFn.micros(LocalDateTime.of(2020, 1, 2, 3, 4, 5, 6_000))).to(Types.TimestampType.withoutZone())).commit()
        append(t, 3_000, 500, t.schema(), [ts: LocalDateTime.of(2026, 3, 9, 0, 0)])
        same(t)
        def table = XolveIceberg.load(t.location())
        assert table.plan(xolve.expr.ExprParser.parse("ts >= timestamp('2026-03-03 00:00:00') && ts < timestamp('2026-03-05 00:00:00')")).files.size() == 2
        // a function of the timestamp too, as a range of it
        [["trunc(ts, 'day') == timestamp('2026-03-03 00:00:00')", 1], ["trunc(ts, 'month') == timestamp('2026-04-01 00:00:00')", 0], ['year(ts) == 2026', 7], ['year(ts) < 2026', 0]].each { String filter, int files ->
            assert table.plan(xolve.expr.ExprParser.parse(filter)).files.size() == files, filter
        }
        def sql = new XolveSql().table('t', table.sqlTable())
        def rows = iceberg(t)
        assert sql.execute("SELECT COUNT(*), MAX(ts), MIN(later) FROM t WHERE ts > TIMESTAMP '2026-03-04 00:00:00'", new CpuBackend()).rows ==
                [[rows.count { it.ts > LocalDateTime.of(2026, 3, 4, 0, 0) } as long, rows*.ts.max(), rows*.later.findAll { it != null }.min()]]
    }

    /** a timestamptz: a moment, whose partition of days is UTC's, with a default, in sessions of two time zones */
    @Test
    void moments() {
        def schema = new Schema(Types.NestedField.required(1, 'id', Types.IntegerType.get()), Types.NestedField.optional(2, 'ts', Types.TimestampType.withZone()))
        def t = create('moments', 3, schema, PartitionSpec.builderFor(schema).day('ts').build())
        (0..<6).each { int d -> append(t, d * 500, 500, t.schema(), [ts: java.time.OffsetDateTime.parse("2026-03-0${d + 4}T10:20:30.123456Z")]) }
        t.updateSchema().addColumn('later', Types.TimestampType.withZone(), 'added', Literal.of(TimeFn.micros(LocalDateTime.of(2020, 1, 2, 3, 4, 5, 6_000))).to(Types.TimestampType.withZone())).commit()
        append(t, 3_000, 500, t.schema(), [ts: java.time.OffsetDateTime.parse('2026-03-20T00:00:00Z')])
        same(t)
        def table = XolveIceberg.load(t.location()), rows = iceberg(t)
        ['UTC', 'America/New_York'].each { String zone ->
            def id = java.time.ZoneId.of(zone), sql = new XolveSql().timeZone(zone).table('t', table.sqlTable())
            def cut = LocalDateTime.of(2026, 3, 8, 12, 0).atZone(id).toInstant()
            assert sql.execute("SELECT COUNT(*), MAX(ts), MIN(later) FROM t WHERE ts < TIMESTAMP '2026-03-08 12:00:00'", new CpuBackend()).rows ==
                    [[rows.count { it.ts < cut } as long, rows*.ts.findAll { it < cut }.max().atZone(id).toOffsetDateTime(), rows.findAll { it.ts < cut }*.later.findAll { it != null }.min()?.atZone(id)?.toOffsetDateTime()]]
            assert sql.explain("SELECT id FROM t WHERE CAST(ts AS DATE) = DATE '2026-03-08'") =~ /[12] of 7/
            assert sql.execute("SELECT id FROM t WHERE CAST(ts AS DATE) = DATE '2026-03-08'", new CpuBackend()).rows.size() == rows.count { it.ts.atZone(id).toLocalDate() == LocalDate.of(2026, 3, 8) }
        }
    }

    /** given more digits (kept in other bytes then), a default for older files, a partition's value, and files ruled out by statistics */
    @Test
    void decimals() {
        def schema = new Schema(Types.NestedField.required(1, 'id', Types.IntegerType.get()), Types.NestedField.optional(2, 'p', Types.DecimalType.of(9, 2)),
                Types.NestedField.optional(3, 'q', Types.DecimalType.of(15, 4)), Types.NestedField.optional(4, 'r', Types.DecimalType.of(4, 2)))
        def t = create('decimals', 3, schema, PartitionSpec.builderFor(schema).identity('r').build())
        append(t, 0, 500, t.schema(), [r: 0.05G])
        append(t, 500, 500, t.schema().select('id', 'p', 'q'), [r: 0.10G])                 // r in the file's metadata alone
        t.updateSchema().updateColumn('p', Types.DecimalType.of(18, 2)).updateColumn('q', Types.DecimalType.of(30, 4))
                .addColumn('later', Types.DecimalType.of(6, 3), 'added', Literal.of(1.125G)).commit()
        append(t, 1_000, 500, t.schema(), [r: 0.05G, p: 5_000_000.25G])
        def rows = iceberg(t), table = XolveIceberg.load(t.location())
        assert rows.size() == 1_500 && rows*.later.contains(1.125G) && rows*.r.unique().size() == 2
        def sql = new XolveSql().table('t', table.sqlTable())
        def one = { String q -> sql.execute(q, new CpuBackend()).rows }
        assert one('SELECT id, p, q, r, later FROM t').toSorted { it[0] } == rows.collect { [it.id, it.p?.doubleValue(), it.q?.doubleValue(), it.r.doubleValue(), it.later?.doubleValue()] }
        assert one('SELECT SUM(p * (1 - r)), SUM(q), MAX(later) FROM t') == [[rows.findAll { it.p != null }.sum { it.p * (1 - it.r) }.doubleValue(), rows*.q.findAll { it != null }.sum().doubleValue(), rows*.later.findAll { it != null }.max().doubleValue()]]
        [['r = 0.1', 1, { it.r == 0.1G }], ['p > 4000000.005', 1, { it.p != null && it.p > 4_000_000.005G }], ['p < 4000000 AND r = 0.05', 1, { it.p != null && it.p < 4_000_000 && it.r == 0.05G }], ['later = 1.125', 3, { it.later == 1.125G }]].each { String where, int files, Closure keep ->
            assert one("SELECT id FROM t WHERE $where".toString())*.get(0).toSorted() == rows.findAll(keep)*.id, where
            if (files < 3) assert sql.explain("SELECT id FROM t WHERE $where".toString()).contains("$files of 3"), sql.explain("SELECT id FROM t WHERE $where".toString())
        }
        // in the DSL, whose numbers are floating point, only a query that reads one is refused
        assert table.query('id < 10').aggregate([], count()).execute(new CpuBackend()).rows[0].count == 10
        assert assertThrows(UnsupportedOperationException) { table.query().aggregate([], sum('p')).execute(new CpuBackend()) }.message.contains('DECIMAL(18,2)')
    }

    @Test
    void datesPrunePartitions() {
        def schema = new Schema(Types.NestedField.required(1, 'id', Types.IntegerType.get()), Types.NestedField.optional(2, 'd', Types.DateType.get()))
        def t = create('dates', 3, schema, PartitionSpec.builderFor(schema).month('d').build())
        (0..<12).each { int m -> append(t, m * 100, 100, t.schema(), [d: LocalDate.of(2025 + m.intdiv(6), 1 + m % 6, 15)]) }
        def table = XolveIceberg.load(t.location()), rows = iceberg(t)
        def sql = new XolveSql().table('t', table.sqlTable())
        [["d >= date('2026-05-01')", "d >= DATE '2026-05-01'", 2], ['year(d) == 2025', 'EXTRACT(YEAR FROM d) = 2025', 6], ["trunc(d, 'quarter') == date('2026-04-01')", "FLOOR(d TO QUARTER) = DATE '2026-04-01'", 3],
         ['month(d) == 2', 'EXTRACT(MONTH FROM d) = 2', 12]].each { String dsl, String where, int files ->
            assert table.plan(xolve.expr.ExprParser.parse(dsl)).files.size() == files, dsl
            def ids = table.query(dsl).execute(new CpuBackend()).rows*.id.sort()
            assert ids && ids == sql.execute("SELECT id FROM t WHERE $where".toString(), new CpuBackend()).rows.collect { it[0] }.sort()
            assert ids.size() == (files == 12 ? 200 : files * 100), dsl
        }
        assert rows.size() == 1_200
    }

    @Test
    void aColumnXolveCantDecodeIsRefusedOnlyIfItIsRead() {
        def t = create('binary')
        append(t, 0, 500)
        t.updateSchema().addColumn('at', Types.BinaryType.get()).commit()
        append(t, 500, 500)
        def table = XolveIceberg.load(t.location())
        assert table.query().aggregate([], count(), sum('x')).execute(new CpuBackend()).rows[0].count == 1_000
        assert table.query().aggregate([], count()).execute(new CpuBackend()).rows[0].count == 1_000
        def e = assertThrows(UnsupportedOperationException) { table.query().execute(new CpuBackend()) }
        assert e.message.contains("'at'") && e.message.contains('binary'), e.message
    }
}
