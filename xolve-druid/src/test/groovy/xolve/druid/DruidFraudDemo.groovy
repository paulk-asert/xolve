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
package xolve.druid

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import org.apache.iceberg.Table
import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.catalog.TableIdentifier
import xolve.Query
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import xolve.exec.Backend
import xolve.iceberg.IcebergCatalog
import xolve.iceberg.IcebergWrites

import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path

/**
 * The fraud story with Apache Druid, through Apache Polaris: Xolve scores the transactions and writes hourly rows with
 * sketches into a Polaris table; Druid ingests the table through Polaris and answers the serving questions by merging the
 * sketches. Druid, Polaris and the S3 they share run on localhost with made-up keys (DESIGN.md §5zf).
 * Usage: DruidFraudDemo [rows=N] (per file; 4 files) [backend=cpu|gpu] [druid=URL] [polaris=URL] [s3=URL]
 */
class DruidFraudDemo {
    /** what a run did */
    static class Run {
        IcebergWrites.Appended written
        Table table
        long xolveMs, druidMs
    }

    static final Map<String, String> S3_KEYS = [key: 'polaris_root', secret: 'polaris_pass', region: 'us-west-2']

    static Run run(Path transactions, FraudModel model, String druidUri, String polaris, String s3, Backend backend) {
        String name = 'druid'
        String catalogUri = "$polaris/api/catalog"
        ensureCatalog(polaris, name, s3)
        def lake = IcebergCatalog.polaris(catalogUri, name, 'root:s3cr3t')
        def ns = Namespace.of('xolve')
        if (!lake.catalog.namespaceExists(ns)) lake.catalog.createNamespace(ns, [:])
        def id = TableIdentifier.of(ns, DruidFraudJob.TABLE)
        if (lake.catalog.tableExists(id)) lake.catalog.dropTable(id, false)       // Polaris purges only when configured to
        def run = new Run()
        long t = System.nanoTime()
        run.written = lake.create("xolve.$DruidFraudJob.TABLE", DruidFraudJob.hourly(model, transactions))
        run.xolveMs = (System.nanoTime() - t).intdiv(1_000_000L)
        run.table = lake.load("xolve.$DruidFraudJob.TABLE").table

        def druid = new DruidRest(druidUri)
        t = System.nanoTime()
        druid.ingest(DruidFraudJob.ingestion(catalogUri, [credential: 'root:s3cr3t', scope: 'PRINCIPAL_ROLE:ALL', warehouse: name,
                                                          'oauth2-server-uri': "$catalogUri/v1/oauth/tokens".toString()], 'xolve',
                [endpoint: s3] + S3_KEYS))
        druid.await(DruidFraudJob.TABLE, run.written.rows)
        run.druidMs = (System.nanoTime() - t).intdiv(1_000_000L)
        lake.close()
        run
    }

    /** a Polaris catalog on the S3 server's bucket xolve-lake, made if it isn't there */
    static void ensureCatalog(String polaris, String name, String s3) {
        def http = HttpClient.newHttpClient()
        def form = 'grant_type=client_credentials&client_id=root&client_secret=s3cr3t&scope=PRINCIPAL_ROLE:ALL'
        def token = new JsonSlurper().parseText(http.send(HttpRequest.newBuilder(URI.create("$polaris/api/catalog/v1/oauth/tokens"))
                .header('Content-Type', 'application/x-www-form-urlencoded').POST(HttpRequest.BodyPublishers.ofString(form)).build(),
                HttpResponse.BodyHandlers.ofString()).body()).access_token
        def call = { String method, String path, Object body ->
            http.send(HttpRequest.newBuilder(URI.create("$polaris/api/management/v1/$path")).header('Authorization', "Bearer $token")
                    .header('Content-Type', 'application/json').method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(JsonOutput.toJson(body))).build(),
                    HttpResponse.BodyHandlers.ofString())
        }
        if (call('GET', "catalogs/$name", null).statusCode() == 200) return
        def made = call('POST', 'catalogs', [catalog: [name: name, type: 'INTERNAL', properties: ['default-base-location': "s3://xolve-lake/$name".toString()],
                storageConfigInfo: [storageType: 'S3', allowedLocations: ["s3://xolve-lake/$name".toString()], endpoint: s3, pathStyleAccess: true, region: 'us-west-2']]])
        if (made.statusCode() >= 300) throw new IllegalStateException("Polaris: ${made.body()}")
        call('PUT', "catalogs/$name/catalog-roles/catalog_admin/grants", [grant: [type: 'catalog', privilege: 'CATALOG_MANAGE_CONTENT']])
    }

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '250000') as int
        String druidUri = opts.druid ?: 'http://127.0.0.1:8888', polaris = opts.polaris ?: 'http://127.0.0.1:18181', s3 = opts.s3 ?: 'http://127.0.0.1:19000'
        if (!DruidRest.up(druidUri)) throw new IllegalStateException("no Druid at $druidUri (see DESIGN.md §5zf)")
        def txDir = Path.of('build/druid-demo').toAbsolutePath().resolve("tx-$rows")
        if (!Files.exists(txDir)) TransactionData.write(txDir, rows, 4)
        def r = run(txDir, FraudModel.load(), druidUri, polaris, s3, Query.backend((String) (opts.backend ?: 'cpu')))
        printf 'Xolve: %,d transactions scored and aggregated into %,d hourly rows with sketches, written into Polaris table xolve.%s in %,d ms (%s)%n',
                4L * rows, r.written.rows, DruidFraudJob.TABLE, r.xolveMs, opts.backend ?: 'cpu'
        printf 'Druid: ingested the table through Polaris in %,d ms%n', r.druidMs

        def druid = new DruidRest(druidUri)
        [['Every hour, by region', '2026-12-15/P1D', 24], ['The night (00:00 to 05:59), by region', '2026-12-15T00:00:00Z/PT6H', 6]].each { List q ->
            def body = DruidFraudJob.byRegion((String) q[1])
            druid.query(body)                    // the first of a query shape warms Druid up
            long t = System.nanoTime()
            def events = druid.query(body)*.event
            println "\n${q[0]}: Druid ${(System.nanoTime() - t).intdiv(1_000_000L)} ms, merging ${q[2]} hourly sketches per region"
            println String.format('  %-9s %9s %8s %12s %9s %10s', 'region', 'txns', 'frauds', 'at risk', 'p99 score', 'distinct')
            events.each { Map e ->
                println String.format('  %-9s %,9d %,8.0f %,12.0f %9.3f %,10.0f', TransactionData.REGIONS[((Number) e.region).intValue()],
                        ((Number) e.txns).longValue(), (double) e.frauds, (double) e.at_risk, (double) e.p99, (double) e.distinct)
            }
        }
        // OpenDAL's Java binding starts threads that aren't daemons, which would keep the JVM running
        System.exit(0)
    }
}
