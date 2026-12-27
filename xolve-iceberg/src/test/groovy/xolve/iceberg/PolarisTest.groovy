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

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.exceptions.ForbiddenException
import org.junit.jupiter.api.Assumptions
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.apache.iceberg.data.IcebergGenerics
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.XolveSql

import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

import static org.junit.jupiter.api.Assertions.assertThrows

/**
 * A running Apache Polaris, with an S3 server for its tables (DESIGN.md §5m says how to start them, with made-up credentials):
 * -Dxolve.polaris=http://127.0.0.1:18181 -Dxolve.polaris.s3=http://127.0.0.1:19000. The bucket is xolve-lake.
 */
class PolarisTest {
    static final String POLARIS = System.getProperty('xolve.polaris'), S3 = System.getProperty('xolve.polaris.s3')
    static final String ROOT = System.getProperty('xolve.polaris.root', 'root:s3cr3t')
    private final HttpClient http = HttpClient.newHttpClient()
    @TempDir
    java.nio.file.Path dir
    private String token

    @BeforeEach
    void running() {
        Assumptions.assumeTrue(POLARIS != null && S3 != null, 'no -Dxolve.polaris and -Dxolve.polaris.s3')
        def (id, secret) = ROOT.split(':')
        def r = http.send(HttpRequest.newBuilder(URI.create("$POLARIS/api/catalog/v1/oauth/tokens")).header('Content-Type', 'application/x-www-form-urlencoded')
                .POST(HttpRequest.BodyPublishers.ofString("grant_type=client_credentials&client_id=$id&client_secret=$secret&scope=PRINCIPAL_ROLE:ALL")).build(), HttpResponse.BodyHandlers.ofString())
        assert r.statusCode() == 200 : r.body()
        token = new JsonSlurper().parseText(r.body()).access_token
    }

    /** Polaris's management API */
    private Object manage(String method, String path, Object body = null) {
        def r = http.send(HttpRequest.newBuilder(URI.create("$POLARIS/api/management/v1/$path")).header('Authorization', "Bearer $token").header('Content-Type', 'application/json')
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(JsonOutput.toJson(body))).build(), HttpResponse.BodyHandlers.ofString())
        assert r.statusCode() in 200..299 : "$method $path: ${r.statusCode()} ${r.body()}"
        r.body() ? new JsonSlurper().parseText(r.body()) : null
    }

    private static List<Throwable> causes(Throwable e) { e == null ? [] : [e] + causes(e.cause) }

    @Test
    void aReaderSeesWhatPolarisAllows() {
        String name = "lake${System.currentTimeMillis()}"
        manage('POST', 'catalogs', [catalog: [name: name, type: 'INTERNAL', properties: ['default-base-location': "s3://xolve-lake/$name".toString()],
                storageConfigInfo: [storageType: 'S3', allowedLocations: ["s3://xolve-lake/$name".toString()], endpoint: S3, pathStyleAccess: true, region: 'us-west-2']]])
        manage('PUT', "catalogs/$name/catalog-roles/catalog_admin/grants", [grant: [type: 'catalog', privilege: 'CATALOG_MANAGE_CONTENT']])
        def uri = "$POLARIS/api/catalog".toString()
        def admin = IcebergCatalog.polaris(uri, name, ROOT)
        admin.catalog.createNamespace(Namespace.of('shop'), [:])
        admin.catalog.createNamespace(Namespace.of('shop', 'eu'), [:])
        [['shop.sales', 5000, 1], ['shop.eu.sales', 700, 2], ['shop.salaries', 100, 3]].each { String table, int rows, int seed ->
            admin.catalog.createTable(TableIdentifier.parse(table), SalesTable.SCHEMA, SalesTable.SPEC)
            SalesTable.append(admin.load(table).table, SalesData.rows(rows, seed, 0))
        }
        def all = SalesData.rows(5000, 1, 0).toList()
        def sql = new XolveSql().catalog('lake', admin)
        def rows = { XolveSql on, String q -> on.execute(q, new CpuBackend()).rows }
        assert rows(sql, 'SELECT COUNT(*), SUM(id) FROM lake.shop.sales WHERE region IN (2, 5)') ==
                [[all.count { it.region in [2, 5] } as long, all.findAll { it.region in [2, 5] }*.id.sum() as long]]
        assert rows(sql, 'SELECT COUNT(*) FROM lake.shop.sales a JOIN lake.shop.eu.sales b ON a.id = b.id') == [[700L]]
        assert admin.tables(['shop']).toSet() == ['sales', 'salaries'] as Set && admin.namespaces(['shop']) == ['eu']

        // the files' credentials are Polaris's, for this table alone, and they expire
        def io = (PathFileIO) admin.load('shop.sales').table.io()
        def given = io.credentials()*.config() ? io.credentials()[0].config() : io.properties()
        assert given['s3.session-token'] && given['s3.access-key-id'] != 'polaris_root'
        println "given for ${io.credentials()*.prefix() ?: 'the table'}, until ${given['s3.session-token-expires-at-ms']}"
        def salaries = admin.load('shop.salaries').table.currentSnapshot().manifestListLocation()
        assertThrows(Exception) { io.newInputFile(salaries).newStream().withCloseable { it.read() } }

        // a client that may read one table
        def reader = manage('POST', 'principals', [principal: [name: "reader-$name".toString()]]).credentials
        manage('POST', 'principal-roles', [principalRole: [name: "readers-$name".toString()]])
        manage('PUT', "principals/reader-$name/principal-roles", [principalRole: [name: "readers-$name".toString()]])
        manage('POST', "catalogs/$name/catalog-roles", [catalogRole: [name: 'sales_reader']])
        manage('PUT', "catalogs/$name/catalog-roles/sales_reader/grants", [grant: [type: 'table', namespace: ['shop'], tableName: 'sales', privilege: 'TABLE_READ_DATA']])
        manage('PUT', "principal-roles/readers-$name/catalog-roles/$name", [catalogRole: [name: 'sales_reader']])
        def read = IcebergCatalog.polaris(uri, name, "$reader.clientId:$reader.clientSecret")
        assert read.load('shop.sales').query('region == 3').execute(new CpuBackend()).rows.size() == all.count { it.region == 3 }
        assert causes(assertThrows(Exception) { read.load('shop.salaries') }).any { it instanceof ForbiddenException }
        def theirs = new XolveSql().catalog('lake', read)
        assert rows(theirs, 'SELECT COUNT(*) FROM lake.shop.sales') == [[5000L]]
        assert causes(assertThrows(Exception) { rows(theirs, 'SELECT COUNT(*) FROM lake.shop.salaries') }).any { it instanceof ForbiddenException }
        // its keys read and don't write
        def table = read.load('shop.sales').table
        assertThrows(Exception) { table.io().newOutputFile(table.location() + '/data/mine.parquet').create().withCloseable { it.write(1) } }

        // a query's rows as a new table, written with Polaris's keys for it, read back by Iceberg's own reader
        SalesData.write(dir.resolve('local'), 3000, 2)
        def q = Query.parquet(dir.resolve('local')).filter('price > 50').project(region: 'region', category: 'category', price: 'price')
        def want = Query.parquet(dir.resolve('local')).filter('price > 50').execute(new CpuBackend()).rows
        def made = admin.create('shop.dear', q, partitionBy: ['region'])
        assert made.rows == want.size()
        def dear = admin.load('shop.dear').table
        assert IcebergGenerics.read(dear).build().withCloseable { it.collect { it.getField('price') } }.size() == want.size()
        assert rows(sql, 'SELECT COUNT(*) FROM lake.shop.dear WHERE region = 2') == [[want.count { it.region == 2 } as long]]
        // partitioned by a transform, and with rows since deleted by value
        admin.create('shop.buckets', q.copy(), partitionBy: ['bucket(4, category)', 'region'])
        assert admin.load('shop.buckets').table.spec().fields()*.transform()*.toString() == ['bucket[4]', 'identity']
        assert rows(sql, 'SELECT COUNT(*) FROM lake.shop.buckets') == [[want.size() as long]]
        def sold = admin.load('shop.sales').table
        def gone = all.findAll { it.region == 3 }.take(10)*.id
        EqualityDeletesTest.delete(sold, ['id'], gone.collect { [it] }, [region: 3])
        assert rows(sql, 'SELECT COUNT(*) FROM lake.shop.sales WHERE region = 3') == [[(all.count { it.region == 3 } - 10) as long]]
        assert rows(theirs, 'SELECT COUNT(*) FROM lake.shop.sales') == [[4990L]]
        table.refresh()
        // the reader may not add to a table it may read
        def snapshot = table.currentSnapshot().snapshotId()
        assertThrows(Exception) { read.append('shop.sales', Query.parquet(dir.resolve('local')).project(id: 'id', region: 'region', price: 'price', tax: 'tax', category: 'category')) }
        assert admin.load('shop.sales').table.currentSnapshot().snapshotId() == snapshot
        [admin, read]*.close()
    }
}
