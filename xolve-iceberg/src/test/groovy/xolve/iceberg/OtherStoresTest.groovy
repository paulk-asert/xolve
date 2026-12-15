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
import org.apache.iceberg.exceptions.ForbiddenException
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

/**
 * A catalog's tables on Google Cloud Storage and on Azure, read and written with the tokens the catalog gives for each
 * ({@link TestServers}: a GCS that wants the token as a bearer, an Azure that wants an SAS token's signature), as
 * {@link IcebergCatalogTest} and {@link IcebergWriteTest} do on S3.
 */
abstract class OtherStoresTest {
    @TempDir
    Path dir
    TestServers.Store store
    TestServers.Rest rest
    IcebergCatalog lake

    abstract TestServers.Store newStore()

    /** where the catalog's tables are */
    abstract String warehouse()

    @BeforeEach
    void start() {
        store = newStore()
        rest = new TestServers.Rest(warehouse(), store)
        lake = IcebergCatalog.rest(rest.uri, [credential: 'me:secret', 'oauth2-server-uri': rest.uri + '/v1/oauth/tokens'])
        lake.catalog.createNamespace(Namespace.of('shop'), [:])
    }

    @AfterEach
    void stop() {
        [lake, rest, store]*.close()
        if (store.hasProperty('unknown')) assert store.unknown == [] : "requests the test server has no answer to: ${store.unknown.unique()}"
    }

    private Table sales(String name, int rows, int seed = 1) {
        lake.catalog.createTable(TableIdentifier.of(Namespace.of('shop'), name), SalesTable.SCHEMA, SalesTable.SPEC)
        def table = lake.load("shop.$name").table
        SalesTable.append(table, SalesData.rows(rows, seed, 0))
        table
    }

    @Test
    void tablesAreReadAndWrittenWithTheirOwnTokens() {
        sales('sales', 3000)
        def all = SalesData.rows(3000, 1, 0).toList()
        def sql = new XolveSql().catalog('lake', lake)
        assert sql.execute('SELECT COUNT(*), SUM(id) FROM lake.shop.sales WHERE region IN (2, 5)', new CpuBackend()).rows ==
                [[all.count { it.region in [2, 5] } as long, all.findAll { it.region in [2, 5] }*.id.sum() as long]]
        // a query's rows back into a new table, read by Iceberg's own reader
        SalesData.write(dir.resolve('local'), 2000, 2)
        def made = lake.create('shop.dear', Query.parquet(dir.resolve('local')).filter('price > 100').project(region: 'region', price: 'price'), partitionBy: ['region'])
        def dear = lake.load('shop.dear').table
        assert IcebergGenerics.read(dear).build().withCloseable { it.size() } == made.rows
        assert store.refusals == []
        assert store.readWith && store.readWith.toSet().every { String k -> rest.given.values().flatten()*.id.contains(k) }
    }

    @Test
    void aTokenOfOneTableDoesNotOpenAnother() {
        def mine = sales('sales', 50)
        def other = sales('secrets', 50)
        String theirs = other.currentSnapshot().manifestListLocation()
        assert assertThrows(ForbiddenException) { mine.io().newInputFile(theirs) }.message.contains('none for')
        nearMisses(mine.location()).each { String place ->
            assert assertThrows(ForbiddenException) { mine.io().newInputFile(place) }.message.contains("none for $place")
        }
        assert store.refusals == []
        // a token among the table's settings, which doesn't say where it is for, is refused by the store
        rest.withPrefix = false
        def file = lake.load('shop.sales').table.io().newInputFile(theirs)
        assertThrows(Exception) { file.newStream().withCloseable { it.read() } }
        assert store.refusals && store.refusals.every { it.contains('/shop/sales/, not ') }
    }

    /** places that look like the table's, and aren't */
    abstract List<String> nearMisses(String location)

    @Test
    void tokensAreRenewedAndOneThatOnlyReadsWritesNothing() {
        sales('sales', 400)
        rest.lifetime = 1500L
        def table = lake.load('shop.sales')
        rest.given.clear()
        long end = System.currentTimeMillis() + 3500L
        while (System.currentTimeMillis() < end) {
            assert table.query('id < 100').execute(new CpuBackend()).rows.size() == 100
            Thread.sleep(50)
        }
        assert store.refusals == [] && rest.given['shop.sales'].size() in 2..4
        rest.lifetime = 3_600_000L
        lake.catalog.createTable(TableIdentifier.parse('shop.kept'), SalesTable.SCHEMA, SalesTable.SPEC)
        rest.readOnly << 'shop.kept'
        SalesData.write(dir.resolve('local'), 500, 1)
        assertThrows(Exception) { lake.append('shop.kept', Query.parquet(dir.resolve('local')).project(id: 'id', region: 'region', price: 'price', tax: 'tax', category: 'category')) }
        assert store.refusals.any { it.contains('may only read') }
        assert lake.load('shop.kept').table.currentSnapshot() == null
        assert !store.objects.keySet().any { it.contains('/shop/kept/data/') }
    }

    static class GcsTest extends OtherStoresTest {
        TestServers.Store newStore() { new TestServers.Gcs() }

        String warehouse() { 'gs://lake' }

        List<String> nearMisses(String location) {
            ['gs://lake-other/shop/sales/x.parquet', 'gs://other/shop/sales/x.parquet', 's3://lake/shop/sales/x.parquet', '/etc/hosts']
        }
    }

    static class AzureTest extends OtherStoresTest {
        TestServers.Store newStore() { new TestServers.Azure() }

        String warehouse() { 'abfss://lake@lakeacct.dfs.core.windows.net' }

        /**
         * Which token goes with which place, among the forms a catalog gives (Polaris gives all three): never one for
         * another account, as it would be sent to that account's server; and the Blob endpoint for an ADLS name.
         */
        @Test
        void aTokenIsOnlyForItsAccount() {
            Map<String, String> given = ['adls.sas-token.lakeacct.dfs.core.windows.net': 'sig=host', 'adls.sas-token.lakeacct': 'sig=name',
                                         'adls.sas-token': 'sig=bare', 'adls.account-name': 'lakeacct',
                                         'adls.sas-token-expires-at-ms.lakeacct.dfs.core.windows.net': '1797000000000']
            def mine = PathFileIO.Place.of('abfss://lake@lakeacct.dfs.core.windows.net/shop/sales/a.parquet')
            assert mine.settings(given) == [container: 'lake', account_name: 'lakeacct', endpoint: 'https://lakeacct.blob.core.windows.net',
                                            sas_token: 'sig=host', 'xolve.expires': 1797000000000L]
            assert mine.key == '/shop/sales/a.parquet' && mine.system == 'lake@lakeacct.dfs.core.windows.net'
            assert mine.settings(given.findAll { !it.key.endsWith('.windows.net') }).sas_token == 'sig=name'
            assert mine.settings(['adls.sas-token': '?sig=bare', 'adls.account-name': 'lakeacct']).sas_token == 'sig=bare'
            // another account: no token at all, so nothing is sent
            ['abfss://lake@otheracct.dfs.core.windows.net/x', 'wasbs://lake@otheracct.blob.core.windows.net/x'].each {
                assert PathFileIO.Place.of(it).settings(given) == null : it
            }
            assert PathFileIO.Place.of('abfss://lake@otheracct.dfs.core.windows.net/x').settings(['adls.sas-token': 'sig=bare']) == null
            // a container name alone, with no account, isn't a place a token can be for
            assert PathFileIO.Place.of('abfss://lake/x') == null
            // nor is anything said of a token in what is refused
            def io = new PathFileIO()
            io.initialize(given)
            assert !assertThrows(ForbiddenException) { io.newInputFile('abfss://lake@otheracct.dfs.core.windows.net/x') }.message.contains('sig=')
        }

        /** two accounts, each with a container of the same name, and tokens for both that don't say where they are for: each file is its own account's */
        @Test
        void containersOfTheSameNameInTwoAccounts() {
            def other = new TestServers.Azure('otheracct')
            try {
                Map<String, String> settings = [:]
                [store, other].eachWithIndex { TestServers.Azure s, int i ->
                    def key = s.key(100 + i, "abfss://lake@${s.account}.dfs.core.windows.net/".toString(), System.currentTimeMillis() + 60_000L, true)
                    s.objects["abfss://lake@${s.account}.dfs.core.windows.net/t/a.parquet".toString()] = "in ${s.account}".getBytes('UTF-8')
                    settings.putAll(s.settings(key).findAll { it.key.contains(s.account) })
                    settings.putAll(s.config(''))
                }
                def io = new PathFileIO()
                io.initialize(settings)
                ['lakeacct', 'otheracct'].each { String account ->
                    def read = io.newInputFile("abfss://lake@${account}.dfs.core.windows.net/t/a.parquet").newStream().withCloseable { new String(it.bytes, 'UTF-8') }
                    assert read == "in $account"
                }
                assert store.refusals == [] && other.refusals == []
                io.close()
            } finally {
                other.close()
            }
        }

        /** the same container in another account, another container in the same account, and the Blob name for another account */
        List<String> nearMisses(String location) {
            ['abfss://lake@otheracct.dfs.core.windows.net/shop/sales/x.parquet', 'abfss://other@lakeacct.dfs.core.windows.net/shop/sales/x.parquet',
             'wasbs://lake@otheracct.blob.core.windows.net/shop/sales/x.parquet', 'abfss://lake@lakeacct.dfs.core.windows.net/shop/salesx/x.parquet',
             'gs://lake/shop/sales/x.parquet']
        }
    }
}
