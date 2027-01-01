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
import org.apache.iceberg.PartitionKey
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Schema
import org.apache.iceberg.Table
import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.data.IcebergGenerics
import org.apache.iceberg.data.InternalRecordWrapper
import org.apache.iceberg.data.Record
import org.apache.iceberg.data.parquet.GenericParquetReaders
import org.apache.iceberg.exceptions.ForbiddenException
import org.apache.iceberg.hadoop.HadoopTables
import org.apache.iceberg.parquet.Parquet
import org.apache.iceberg.parquet.ParquetUtil
import org.apache.iceberg.types.Types
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.XolveSql

import java.nio.file.Path
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.OffsetDateTime
import java.util.function.Function

import static org.junit.jupiter.api.Assertions.assertThrows
import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * A query's rows written into a catalog's tables on S3, with the keys the catalog gives ({@link TestServers}), and read back by
 * Iceberg's own reader, which knows nothing of Xolve.
 */
class IcebergWriteTest {
    @TempDir
    Path dir
    TestServers.S3 s3
    TestServers.Rest rest
    IcebergCatalog lake
    List<Map<String, Object>> sales

    @BeforeEach
    void start() {
        s3 = new TestServers.S3()
        rest = new TestServers.Rest('s3://lake', s3)
        lake = IcebergCatalog.rest(rest.uri, [credential: 'me:secret', 'oauth2-server-uri': rest.uri + '/v1/oauth/tokens'])
        lake.catalog.createNamespace(Namespace.of('shop'), [:])
        SalesData.write(dir.resolve('sales'), 6000, 4, 42, 32L * 1024)
        sales = Query.parquet(dir.resolve('sales')).execute(new CpuBackend()).rows
    }

    @AfterEach
    void stop() { [lake, rest, s3]*.close() }

    private Query source() { Query.parquet(dir.resolve('sales')) }

    /** every row as Iceberg's own reader gives it */
    private static List<Map<String, Object>> read(Table table) {
        table.refresh()
        IcebergGenerics.read(table).build().withCloseable { it.collect { Record r -> table.schema().columns().collectEntries { [it.name(), r.getField(it.name())] } } }
    }

    private Set<String> dataObjects() { s3.objects.keySet().findAll { it.contains('/data/') } as Set }

    /** each data file the table's metadata names is an object of exactly that name, as other readers (Druid, Spark) ask for it */
    private void filesAreWhereTheMetadataSays(Table table) {
        table.refresh()
        def named = table.newScan().planFiles().collect { it.file().location() }
        // who wrote them: Hardwood, when this is run with it (testHardwood), for the columns it writes
        if (System.getProperty('xolve.parquet') == 'hardwood' && !table.schema().columns().any { it.type().typeId().name() in ['BINARY', 'BOOLEAN', 'FIXED'] }) {
            def by = named.collect { String at -> createdBy(table, at) }
            assert by.any { it.toLowerCase().contains('hardwood') }, by.unique().toString()      // not Iceberg's own, nor a writer's files past its first few
        }
        assert named && named.every { String at -> !at.substring(5).contains('//') && s3.objects.containsKey(at) } : named.findAll { !s3.objects.containsKey(it) }
    }

    private String createdBy(Table table, String at) {
        def copy = java.nio.file.Files.createTempFile(dir, 'copy', '.parquet')
        java.nio.file.Files.write(copy, table.io().newInputFile(at).newStream().withCloseable { it.readAllBytes() })
        org.apache.parquet.hadoop.ParquetFileReader.open(xolve.io.PathInputFiles.inputFile(copy)).withCloseable { it.footer.fileMetaData.createdBy }
    }

    @Test
    void aQueryMakesAPartitionedTable() {
        def q = source().filter('price > 20').project(region: 'region', category: 'category', v: 'price * 2', qty: 'qty')
        def done = lake.create('shop.big', q, partitionBy: ['region'], parallel: 3)
        def want = sales.findAll { (float) it.price > 20 }
        assert done.rows == want.size() && done.snapshotId != null
        def table = lake.load('shop.big').table
        assert table.spec().fields()*.name() == ['region']
        def back = read(table)
        assert back.size() == want.size()
        assert back.collect { [it.region, it.category, it.qty] }.sort() == want.collect { [it.region, it.category, it.qty] }.sort()
        assert Math.abs((double) back*.v.sum() - (double) want.sum { (float) it.price * 2f }) < 1e-3 * want.size()
        // a file a partition, or more, and each knows its partition and its columns' bounds
        def files = table.newScan().includeColumnStats().planFiles().collect { it.file() }
        assert files.collect { it.partition().get(0, Integer) }.toSet() == want*.region.toSet()
        assert files.every { it.lowerBounds() && it.nullValueCounts()[4] != null }
        // so a query of one region reads only its files, and Xolve reads them as Iceberg does
        def three = lake.load('shop.big').plan(xolve.expr.ExprParser.parse('region == 3'))
        assert three.files.size() == files.count { it.partition().get(0, Integer) == 3 } && three.total == files.size()
        filesAreWhereTheMetadataSays(table)
        def sql = new XolveSql().catalog('lake', lake)
        assert sql.execute('SELECT region, COUNT(*) AS n FROM lake.shop.big GROUP BY region ORDER BY region', new CpuBackend()).rows ==
                want.groupBy { it.region }.sort().collect { k, v -> [k, (long) v.size()] }
    }

    @Test
    void aQueryIsAppendedToATableThatIsThere() {
        def id = TableIdentifier.parse('shop.sales')
        lake.catalog.createTable(id, SalesTable.SCHEMA, SalesTable.SPEC)
        def table = lake.load('shop.sales').table
        SalesTable.append(table, SalesData.rows(500, 7, 0))
        // the query names its columns in another order, and leaves out an optional one (review)
        def q = source().batchSize(1000).project(tax: 'tax', id: 'id', category: 'category', region: 'region', qty: 'qty', price: 'price')
        def done = lake.append('shop.sales', q, rowsPerFile: 500, parallel: 2)
        assert done.rows == sales.size() && done.files.size() >= 32     // a new file when one has 500 rows, at the end of a batch
        def back = read(table)
        assert back.size() == 500 + sales.size()
        assert back.count { it.review == null } == sales.size() + SalesData.rows(500, 7, 0).count { it.review == null }
        assert back.findAll { it.id >= 0 }*.id.sort() == ((SalesData.rows(500, 7, 0)*.id) + sales*.id).sort()
        assert table.snapshots().size() == 2
        filesAreWhereTheMetadataSays(table)
        // and the aggregate of what Xolve wrote, a GROUP BY, which isn't split, into a table with no partitions
        lake.create('shop.byregion', source().aggregate(['region'], sum('price', 'revenue'), count(null, 'n')))
        filesAreWhereTheMetadataSays(lake.load('shop.byregion').table)
        assert read(lake.load('shop.byregion').table).collect { [it.region, it.n] }.sort() ==
                sales.groupBy { it.region }.collect { k, v -> [k, (long) v.size()] }.sort()
    }

    @Test
    void whatDoesNotFitIsRefusedAndLeavesNothing() {
        lake.catalog.createTable(TableIdentifier.parse('shop.sales'), SalesTable.SCHEMA, SalesTable.SPEC)
        def before = dataObjects()
        def refusal = { Query q -> assertThrows(Exception) { lake.append('shop.sales', q) }.message }
        assert refusal(source().project(id: 'price', region: 'region', price: 'price', tax: 'tax', category: 'category')).contains('id is float in the query and int in the table')
        assert refusal(source().project(id: 'id', region: 'region', price: 'price', tax: 'tax')).contains('requires category')
        assert refusal(source().project(id: 'id', region: 'region', price: 'price', tax: 'tax', category: 'category', extra: 'qty')).contains('no column extra')
        // a NULL where the table wants a value is found as the rows are written: what was written already goes
        def withNulls = source().project(id: 'id', region: 'region', price: 'qty', tax: 'tax', category: 'category')
        assert sales.any { it.qty == null }
        assert assertThrows(Exception) { lake.append('shop.sales', withNulls, parallel: 4) }.message.contains('NULL in price')
        assert dataObjects() == before
        assert lake.load('shop.sales').table.currentSnapshot() == null
    }

    @Test
    void aKeyThatMayOnlyReadWritesNothing() {
        lake.catalog.createTable(TableIdentifier.parse('shop.sales'), SalesTable.SCHEMA, SalesTable.SPEC)
        rest.readOnly << 'shop.sales'
        def q = source().project(id: 'id', region: 'region', price: 'price', tax: 'tax', category: 'category')
        assertThrows(Exception) { lake.append('shop.sales', q) }
        assert s3.refusals.any { it.contains('may only read') }
        assert dataObjects().isEmpty() && lake.load('shop.sales').table.currentSnapshot() == null
    }

    @Test
    void aCommitThatIsRefusedLeavesNoFiles() {
        lake.catalog.createTable(TableIdentifier.parse('shop.sales'), SalesTable.SCHEMA, SalesTable.SPEC)
        rest.noCommits << 'shop.sales'
        def q = source().project(id: 'id', region: 'region', price: 'price', tax: 'tax', category: 'category')
        def e = assertThrows(ForbiddenException) { lake.append('shop.sales', q) }
        assert e.message.contains('you may not change shop.sales')
        assert dataObjects().isEmpty()
        assert lake.load('shop.sales').table.currentSnapshot() == null
    }

    @Test
    void stringPartitionsAndFieldIds() {
        def done = lake.create('shop.bycategory', source().filter('region < 2').project(category: 'category', review: 'review', id: 'id'), partitionBy: ['category'])
        def table = lake.load('shop.bycategory').table
        def files = table.newScan().planFiles().collect { it.file() }
        assert files*.partition()*.get(0, String).toSet() == sales.findAll { it.region < 2 }*.category.toSet()
        // the files' columns carry the table's ids, and their bounds are the table's to prune by
        def file = files.first()
        def footer = ParquetUtil.fileMetrics(table.io().newInputFile(file.location()), org.apache.iceberg.MetricsConfig.forTable(table))
        assert footer.valueCounts().keySet() == table.schema().columns()*.fieldId() as Set
        assert read(table).size() == done.rows
    }

    /**
     * Every kind of transform, of every type: each file's rows are of its partition, as Iceberg's own transforms have it.
     * By the hour there are hundreds of files open at once, more than fit if each has buffers of its own.
     */
    @Test
    void partitionsByTransforms() {
        def schema = new Schema(Types.NestedField.required(1, 'id', Types.IntegerType.get()), Types.NestedField.optional(2, 's', Types.StringType.get()),
                Types.NestedField.optional(3, 'd', Types.DateType.get()), Types.NestedField.optional(4, 'ts', Types.TimestampType.withoutZone()),
                Types.NestedField.optional(5, 'at', Types.TimestampType.withZone()), Types.NestedField.optional(6, 'n', Types.LongType.get()))
        def t = new HadoopTables(new Configuration()).create(schema, PartitionSpec.unpartitioned(), [:], dir.resolve('source').toString())
        SchemaEvolutionTest.append(t, 0, 1_000)                 // a third of the values NULL
        // and moments before 1970, whose day is the one before, not the one after
        SchemaEvolutionTest.append(t, 1_000, 3, schema, [d: LocalDate.of(1969, 12, 31), ts: LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000), at: OffsetDateTime.parse('1969-12-31T00:00:00Z'), n: -1L])
        def want = SchemaEvolutionTest.iceberg(t)
        int i = 0
        [['day(ts)'], ['months(ts)', 'bucket(4, id)'], ['year(d)', 'truncate(2, s)'], ['month(d)'], ['day(d)'], ['hour(at)'], ['days(at)', 'bucket(3, s)'], ['bucket(5, n)', 's'],
         ['truncate(1000, n)'], ['Bucket( 7 , ts )'], ['year(at)', 'truncate(10, id)']].each { List<String> by ->
            String name = "shop.t${i++}"
            def done = lake.create(name, XolveIceberg.load(t.location()).query(), partitionBy: by, parallel: 2)
            assert done.rows == 1_003
            def table = lake.load(name).table
            assert SchemaEvolutionTest.iceberg(table) == want
            checkPartitions(table)
            filesAreWhereTheMetadataSays(table)
            assert SchemaEvolutionTest.xolve(lake.load(name).query()) == want
        }
        def days = lake.load('shop.t0'), planned = days.plan(xolve.expr.ExprParser.parse("ts >= timestamp('2026-02-03 00:00:00') && ts < timestamp('2026-02-04 00:00:00')"))
        assert planned.total > 100 && planned.files.size() == 1
        // and one more append, to the table that is there
        lake.append('shop.t0', XolveIceberg.load(t.location()).query('id < 100'))
        days = lake.load('shop.t0')
        checkPartitions(days.table)
        assert SchemaEvolutionTest.iceberg(days.table).size() == 1_103
    }

    /** reads each file and has Iceberg make its rows' partition */
    private static void checkPartitions(Table table) {
        def key = new PartitionKey(table.spec(), table.schema())
        def wrapper = new InternalRecordWrapper(table.schema().asStruct())
        table.newScan().planFiles().withCloseable { it.toList() }.each { task ->
            def file = task.file()
            int rows = 0
            Parquet.read(table.io().newInputFile(file.location())).project(table.schema()).createReaderFunc({ GenericParquetReaders.buildReader(table.schema(), it) } as Function).build().withCloseable { records ->
                records.each { Record r ->
                    key.partition(wrapper.wrap(r))
                    table.spec().fields().size().times { int p -> assert key.get(p, Object)?.toString() == file.partition().get(p, Object)?.toString() }
                    rows++
                }
            }
            assert rows == file.recordCount() && rows > 0
        }
    }

    @Test
    void aPartitionFieldThatWasDropped() {
        def schema = new Schema(Types.NestedField.required(1, 'id', Types.IntegerType.get()), Types.NestedField.optional(2, 'category', Types.StringType.get()))
        def id = TableIdentifier.parse('shop.v1')
        def table = lake.catalog.createTable(id, schema, PartitionSpec.builderFor(schema).identity('category').bucket('id', 4).build(), ['format-version': '1'])
        table.updateSpec().removeField('category').commit()
        assert lake.load('shop.v1').table.spec().fields()*.transform()*.isVoid() == [true, false]       // format v1 keeps it, always NULL
        lake.append('shop.v1', source().project(id: 'id'))
        assert read(table)*.id.sort() == sales*.id.sort()
        checkPartitions(table)
    }

    @Test
    void partitionsThatMakeNoSense() {
        def q = source().project(id: 'id', price: 'price', category: 'category')
        def refusal = { List by -> assertThrows(Exception) { lake.create('shop.no', q, partitionBy: by) }.message }
        assert refusal(['week(id)']).contains('week(id): a table is partitioned by')
        assert refusal(['bucket(id)']).contains('bucket takes a number and a column')
        assert refusal(['bucket(id, 4)']).contains('bucket takes a number and a column')
        assert refusal(['day(category)']) && refusal(['bucket(4, price)']) && refusal(['day(nothing)']) && refusal(['nothing'])
        assert !lake.tables(['shop']).contains('no')
    }
}
