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

import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

/** Apache Druid over its HTTP APIs, through the router: ingestion tasks, SQL and native queries. No Druid jars. */
class DruidRest {
    final String router
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(5)).build()

    DruidRest(String router = 'http://127.0.0.1:8888') { this.router = router }

    static boolean up(String router = 'http://127.0.0.1:8888') {
        try {
            return new DruidRest(router).get('/status/health') == true
        } catch (Exception ignored) {
            return false
        }
    }

    Object get(String path) { call(HttpRequest.newBuilder(URI.create(router + path)).GET()) }

    Object post(String path, Object body) {
        call(HttpRequest.newBuilder(URI.create(router + path)).header('Content-Type', 'application/json').POST(HttpRequest.BodyPublishers.ofString(JsonOutput.toJson(body))))
    }

    private Object call(HttpRequest.Builder request) {
        def r = http.send(request.timeout(Duration.ofMinutes(5)).build(), HttpResponse.BodyHandlers.ofString())
        if (r.statusCode() >= 300) throw new IllegalStateException("Druid: ${r.statusCode()} ${r.body().take(2000)}")
        r.body() ? new JsonSlurper().parseText(r.body()) : null
    }

    /** an ingestion task run to its end: its id, or why it failed */
    String ingest(Map task, long timeoutMs = 600_000L) {
        String id = post('/druid/indexer/v1/task', task).task
        long end = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < end) {
            def status = get("/druid/indexer/v1/task/$id/status").status
            if (status.statusCode == 'SUCCESS') return id
            if (status.statusCode == 'FAILED') throw new IllegalStateException("Druid task $id failed: ${status.errorMsg}")
            Thread.sleep(500)
        }
        throw new IllegalStateException("Druid task $id still running after ${timeoutMs.intdiv(1000)} s")
    }

    /** rows of a SQL query, as lists */
    List<List<Object>> sql(String query) { (List<List<Object>>) post('/druid/v2/sql', [query: query, resultFormat: 'array']) }

    /** a native query's result */
    Object query(Map body) { post('/druid/v2', body) }

    /** waits until the datasource's segments are served and it has {@code rows} rows (as Druid counts its rolled-up rows) */
    void await(String dataSource, long rows, long timeoutMs = 120_000L) {
        long end = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < end) {
            try {
                if (((Number) sql("SELECT COUNT(*) FROM \"$dataSource\"")[0][0]).longValue() == rows) return
            } catch (IllegalStateException ignored) {
                // not there yet
            }
            Thread.sleep(500)
        }
        throw new IllegalStateException("$dataSource doesn't have $rows rows served after ${timeoutMs.intdiv(1000)} s")
    }
}
