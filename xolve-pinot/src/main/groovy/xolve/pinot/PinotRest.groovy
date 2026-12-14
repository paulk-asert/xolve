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
package xolve.pinot

import groovy.json.JsonOutput
import groovy.json.JsonSlurper

import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path

/**
 * Just enough of Apache Pinot's REST APIs for Xolve's batch hand-over: the controller (schemas,
 * tables, ingesting a file) and the broker (SQL). No Pinot jars: the JDK's HTTP client and JSON.
 */
class PinotRest {
    final String controller, broker
    // HTTP/1.1: the JDK client otherwise asks a plain-http server to upgrade to HTTP/2 (h2c), and Pinot's
    // server (Grizzly) then times out reading the request's body
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()

    PinotRest(String controller = 'http://127.0.0.1:9000', String broker = 'http://127.0.0.1:8000') {
        this.controller = controller
        this.broker = broker
    }

    /** whether a controller answers (tests run against Pinot only when one does) */
    static boolean up(String controller = 'http://127.0.0.1:9000') {
        try {
            def r = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build().send(HttpRequest.newBuilder(URI.create("$controller/health")).GET().build(),
                    HttpResponse.BodyHandlers.ofString())
            r.statusCode() == 200
        } catch (IOException ignored) {
            false
        }
    }

    void addSchema(String json) { send('POST', "$controller/schemas?override=true&force=true", json) }

    /** creates a table; right after the table was dropped, Pinot refuses (409) until its clean-up is done, so wait for that */
    void addTable(String json) {
        for (int attempt = 0; ; attempt++) {
            try {
                send('POST', "$controller/tables", json)
                return
            } catch (IllegalStateException e) {
                if (attempt >= 60 || !e.message.contains('HTTP 409') || !e.message.contains('still exists')) throw e
                Thread.sleep(500)
            }
        }
    }

    /** drops a table and its schema if they exist (a test's clean start) */
    void drop(String table) {
        send('DELETE', "$controller/tables/$table?type=offline", null, true)
        send('DELETE', "$controller/schemas/$table", null, true)
    }

    /** a file into an offline table, through the controller (Pinot's way for small batches) */
    void ingest(String tableWithType, Path file, String inputFormat = 'parquet') {
        String config = URLEncoder.encode(JsonOutput.toJson([inputFormat: inputFormat]), 'UTF-8')
        String boundary = "xolve-${UUID.randomUUID()}"
        def body = new ByteArrayOutputStream()
        body.write("--$boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"${file.fileName}\"\r\n".getBytes('UTF-8'))
        body.write('Content-Type: application/octet-stream\r\n\r\n'.getBytes('UTF-8'))
        body.write(Files.readAllBytes(file))
        body.write("\r\n--$boundary--\r\n".getBytes('UTF-8'))
        def request = HttpRequest.newBuilder(URI.create("$controller/ingestFromFile?tableNameWithType=$tableWithType&batchConfigMapStr=$config"))
                .header('Content-Type', "multipart/form-data; boundary=$boundary")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body.toByteArray())).build()
        check(http.send(request, HttpResponse.BodyHandlers.ofString()), 'ingest')
    }

    /** SQL through the broker: the columns, the rows and the time Pinot took */
    Map query(String sql) {
        def r = send('POST', "$broker/query/sql", JsonOutput.toJson([sql: sql]))
        def json = (Map) new JsonSlurper().parseText(r)
        if (json.exceptions) throw new IllegalStateException("Pinot: ${json.exceptions}")
        def table = (Map) json.resultTable
        [columns: ((Map) table.dataSchema).columnNames, rows: table.rows, timeUsedMs: json.timeUsedMs]
    }

    private String send(String method, String url, String json, boolean allowMissing = false) {
        def b = HttpRequest.newBuilder(URI.create(url)).header('Content-Type', 'application/json')
        b.method(method, json == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(json))
        def r = http.send(b.build(), HttpResponse.BodyHandlers.ofString())
        if (allowMissing && r.statusCode() == 404) return r.body()
        check(r, "$method $url")
    }

    private static String check(HttpResponse<String> r, String what) {
        if (r.statusCode() >= 300) throw new IllegalStateException("Pinot $what: HTTP ${r.statusCode()}: ${r.body()?.take(500)}")
        r.body()
    }
}
