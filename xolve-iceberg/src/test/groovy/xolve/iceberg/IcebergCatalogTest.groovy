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
import org.apache.iceberg.exceptions.ForbiddenException
import org.apache.iceberg.exceptions.NotAuthorizedException
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.XolveSql

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows

/**
 * Tables found through an Iceberg REST catalog, and read with the credentials it gives for each: the servers are
 * {@link TestServers}', so there are no real credentials, and any wrong, expired or borrowed one is refused.
 */
class IcebergCatalogTest {
    @TempDir
    Path dir
    TestServers.S3 s3
    TestServers.Rest rest
    IcebergCatalog lake
    XolveSql sql

    @BeforeEach
    void start() {
        s3 = new TestServers.S3()
        rest = new TestServers.Rest('s3://lake', s3)
        lake = connect(rest)
        sql = new XolveSql().catalog('lake', lake)
    }

    @AfterEach
    void stop() { [lake, rest, s3]*.close() }

    private static IcebergCatalog connect(TestServers.Rest to) {
        IcebergCatalog.rest(to.uri, [credential: 'me:secret', 'oauth2-server-uri': to.uri + '/v1/oauth/tokens'])
    }

    /** a table of {@code rows} sales, written with Iceberg's writer through the catalog, so with its credentials too */
    private Table sales(IcebergCatalog at, String namespace, String name, int rows, int seed = 1) {
        def ns = Namespace.of(namespace.split(/\./))
        (1..ns.length()).each {
            def level = Namespace.of(ns.levels().take(it) as String[])
            if (!at.catalog.namespaceExists(level)) at.catalog.createNamespace(level, [:])
        }
        at.catalog.createTable(TableIdentifier.of(ns, name), SalesTable.SCHEMA, SalesTable.SPEC)
        // as it is once made: the key a new table comes with is its own
        def table = at.load("$namespace.$name").table
        SalesTable.append(table, SalesData.rows(rows, seed, 0))
        table
    }

    private List<List<Object>> rows(String q) { sql.execute(q, new CpuBackend()).rows }

    @Test
    void tablesOnS3AreReadWithTheirOwnKeys() {
        sales(lake, 'shop', 'sales', 2000)
        sales(lake, 'shop.eu', 'sales', 500, 2)
        def all = SalesData.rows(2000, 1, 0).toList(), eu = SalesData.rows(500, 2, 0).toList()
        s3.readWith.clear()
        rest.given.clear()

        assert rows('SELECT COUNT(*), SUM(id) FROM lake.shop.sales WHERE region IN (2, 5)') ==
                [[all.count { it.region in [2, 5] } as long, all.findAll { it.region in [2, 5] }*.id.sum() as long]]
        assert rows('SELECT COUNT(*) FROM lake.shop.eu.sales') == [[500L]]
        // both at once, by the same names in the files: nothing of one is taken for the other's
        assert rows('SELECT COUNT(*), SUM(a.region), SUM(b.region) FROM lake.shop.sales a JOIN lake.shop.eu.sales b ON a.id = b.id') ==
                [[500L, all.take(500)*.region.sum() as long, eu*.region.sum() as long]]
        assert lake.load('shop.sales').query('region == 3').execute(new CpuBackend()).rows.size() == all.count { it.region == 3 }

        assert s3.refusals == []
        assert s3.readWith.toSet().every { String k -> rest.given.values().flatten()*.id.contains(k) }
        // one the settings have, with no prefix: what servers gave before Iceberg 1.7
        rest.withPrefix = false
        assert lake.load('shop.eu.sales').query().execute(new CpuBackend()).rows.size() == 500
        assert s3.refusals == []
    }

    @Test
    void aKeyOfOneTableDoesNotOpenAnother() {
        def mine = sales(lake, 'shop', 'sales', 50)
        def other = sales(lake, 'shop', 'secrets', 50)
        String theirs = other.currentSnapshot().manifestListLocation()
        // one that says what it is for isn't tried elsewhere, and nor is any other that this machine may have
        assert assertThrows(ForbiddenException) { mine.io().newInputFile(theirs) }.message.contains('none for s3://lake/shop/secrets/')
        // nor anywhere else this machine might read: another store, or its own disk
        def elsewhere = ['gs://elsewhere/a.parquet', 'abfss://box@account.dfs.core.windows.net/a.parquet', 'file:///etc/hosts', '/etc/hosts', 's3a://other/a.parquet']
        elsewhere.each { String place -> assert assertThrows(ForbiddenException) { mine.io().newInputFile(place) }.message.contains("none for $place") }
        assert s3.refusals == []
        // one that doesn't say is refused by the store
        rest.withPrefix = false
        def io = lake.load('shop.sales').table.io()
        // (a key that doesn't say where it is for is tried on S3 elsewhere too, and the store says no; it is never this machine's)
        elsewhere.findAll { !it.startsWith('s3') }.each { String place -> assertThrows(ForbiddenException) { io.newInputFile(place) } }
        def file = io.newInputFile(theirs)
        assertThrows(Exception) { file.newStream().withCloseable { it.read() } }
        assert s3.refusals && s3.refusals.every { it.contains('is for s3://lake/shop/sales/, not s3://lake/shop/secrets/') }
    }

    /** a table opened once, and read for longer than its key lasts */
    @Test
    void keysAreRenewedBeforeTheyExpire() {
        sales(lake, 'shop', 'sales', 400)
        rest.lifetime = 1500L
        def table = lake.load('shop.sales')
        rest.given.clear()
        s3.readWith.clear()
        long end = System.currentTimeMillis() + 4000L
        int reads = 0
        while (System.currentTimeMillis() < end) {
            assert table.query('id < 100').execute(new CpuBackend()).rows.size() == 100
            reads++
            Thread.sleep(50)
        }
        assert s3.refusals == []
        int renewed = rest.given['shop.sales'].size()
        assert renewed in 2..5 : "$renewed new keys in $reads reads"
        assert s3.readWith.unique(false).size() == renewed + 1
    }

    @Test
    void aKeyThatCannotBeRenewedSaysWhy() {
        sales(lake, 'shop', 'sales', 40)
        rest.lifetime = 600L
        def table = lake.load('shop.sales')
        assert table.query().execute(new CpuBackend()).rows.size() == 40
        rest.forbidden << 'shop.sales'
        Thread.sleep(700)
        def e = assertThrows(Throwable) { table.query().execute(new CpuBackend()) }
        def causes = []
        for (def c = e; c != null; c = c.cause) causes << c
        assert causes.any { it instanceof ForbiddenException && it.message.contains('you may not read shop.sales') }
    }

    /** each query asks the catalog, which may say no, or have a new snapshot; a table that is as it was isn't read again to plan it */
    @Test
    void eachQueryHasTheTableAsItIs() {
        def table = sales(lake, 'shop', 'sales', 100)
        String count = 'SELECT COUNT(*) FROM lake.shop.sales'
        assert rows(count) == [[100L]]
        def first = lake.table(['shop'], 'sales')
        assert lake.table(['shop'], 'sales').is(first)
        SalesTable.append(table, SalesData.rows(30, 9, 100))
        assert rows(count) == [[130L]]
        assert !lake.table(['shop'], 'sales').is(first)
        rest.loaded.clear()
        assert rows('SELECT COUNT(*) FROM lake.shop.sales a JOIN lake.shop.sales b ON a.id = b.id') == [[130L]]
        assert rest.loaded == ['shop.sales']
        rest.forbidden << 'shop.sales'
        assert assertThrows(Exception) { rows(count) }.with { e -> (0..9).inject([e]) { l, i -> l.last()?.cause ? l + [l.last().cause] : l } }.any { it instanceof ForbiddenException }
    }

    @Test
    void namesAreListedAndSignInIsNeeded() {
        sales(lake, 'shop', 'sales', 10)
        sales(lake, 'shop.eu', 'orders', 10)
        assert lake.namespaces([]) == ['shop'] && lake.namespaces(['shop']) == ['eu'] && lake.namespaces(['none']) == []
        assert lake.tables(['shop']) == ['sales'] && lake.tables(['shop', 'eu']) == ['orders'] && lake.tables([]) == []
        assert lake.table(['shop'], 'none') == null && lake.table([], 'sales') == null
        sql.use('lake', 'shop')
        assert rows('SELECT COUNT(*) FROM Sales') == [[10L]]
        // who may not list can still name what they may read
        rest.lists = false
        assert lake.namespaces([]) == null && lake.tables(['shop']) == null
        assert rows('SELECT COUNT(*) FROM lake.shop.eu.orders') == [[10L]] && rows('SELECT COUNT(*) FROM sales') == [[10L]]
        assert assertThrows(Exception) { rows('SELECT COUNT(*) FROM lake.shop.none') }.message.contains('none')
        assertThrows(NotAuthorizedException) { IcebergCatalog.rest(rest.uri, [credential: 'me:wrong', 'oauth2-server-uri': rest.uri + '/v1/oauth/tokens']) }
    }

    /** a catalog whose tables are on the local disk, and which gives no keys */
    @Test
    void tablesOnTheLocalDisk() {
        ["file://${dir.toRealPath()}/a b", "${dir.toRealPath()}/plain"].each { String warehouse ->
            def local = new TestServers.Rest(warehouse)
            def at = connect(local)
            try {
                sales(at, 'shop', 'sales', 300)
                def q = new XolveSql().catalog('disk', at).use('disk', 'shop')
                assert q.execute('SELECT COUNT(*) FROM sales WHERE region = 1', new CpuBackend()).rows == [[SalesData.rows(300, 1, 0).count { it.region == 1 } as long]]
            } finally {
                [at, local]*.close()
            }
        }
        assert s3.readWith == []
    }
}
