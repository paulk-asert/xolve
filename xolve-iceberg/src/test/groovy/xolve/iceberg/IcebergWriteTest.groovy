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

import org.apache.iceberg.Table
import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.data.IcebergGenerics
import org.apache.iceberg.data.Record
import org.apache.iceberg.exceptions.ForbiddenException
import org.apache.iceberg.parquet.ParquetUtil
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.XolveSql

import java.nio.file.Path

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
        assert named && named.every { String at -> !at.substring(5).contains('//') && s3.objects.containsKey(at) } : named.findAll { !s3.objects.containsKey(it) }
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
}
