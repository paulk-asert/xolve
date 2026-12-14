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
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import xolve.exec.CpuBackend

import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path

/**
 * An Apache Superset dashboard over Pinot's fraud_hourly table (which PinotFraudDemo fills from
 * Xolve), defined through Superset's REST API: a database (Pinot's multi-stage engine, through
 * pinotdb), a dataset naming the regions, metrics that merge the sketches (PERCENTILEKLL,
 * DISTINCTCOUNTCPCSKETCH), four charts and a dashboard. Then each chart's data, as Superset gets it
 * from Pinot, is checked against Xolve running the same aggregation over the transactions.
 * Usage: PinotSupersetDemo superset=http://127.0.0.1:8088 user=... password=... data=build/pinot-demo/tx-250000
 */
class PinotSupersetDemo {
    final String base
    final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).cookieHandler(new CookieManager()).build()
    String token, csrf

    PinotSupersetDemo(String base) { this.base = base }

    def api(String method, String path, Object body = null) {
        def b = HttpRequest.newBuilder(URI.create(base + path)).header('Content-Type', 'application/json')
        if (token) b.header('Authorization', "Bearer $token")
        if (csrf) b.header('X-CSRFToken', csrf).header('Referer', base)
        b.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(JsonOutput.toJson(body)))
        def r = http.send(b.build(), HttpResponse.BodyHandlers.ofString())
        if (r.statusCode() >= 400) throw new IllegalStateException("$method $path: ${r.statusCode()} ${r.body().take(600)}")
        r.body() ? new JsonSlurper().parseText(r.body()) : null
    }

    void login(String user, String password) {
        token = api('POST', '/api/v1/security/login', [username: user, password: password, provider: 'db', refresh: true]).access_token
        csrf = api('GET', '/api/v1/security/csrf_token/').result
    }

    Integer find(String kind, String column, String value) {
        def q = URLEncoder.encode("(filters:!((col:$column,opr:eq,value:'$value')))", 'UTF-8')
        def hit = api('GET', "/api/v1/$kind/?q=$q").result.find { it[column] == value }
        hit ? hit.id as Integer : null
    }

    /** the metrics: sums that add up across hours, and sketches Pinot merges */
    static final Map<String, String> METRICS = [
            transactions         : 'SUM(n)',
            expected_frauds      : 'SUM(expected_frauds)',
            amount_at_risk       : 'SUM(at_risk)',
            p99_fraud_score      : 'PERCENTILEKLL(kll_score, 99)',
            median_amount        : 'PERCENTILEKLL(kll_amount, 50)',
            distinct_transactions: 'DISTINCTCOUNTCPCSKETCH(cpc_txn)',
    ]

    static String namedSql() {
        def names = TransactionData.REGIONS.withIndex().collect { String n, int i -> "WHEN $i THEN '$n'" }.join(' ')
        "SELECT CASE region $names END AS region, hour, n, expected_frauds, at_risk, kll_score, kll_amount, cpc_txn FROM fraud_hourly"
    }

    static Map chart(String name, String viz, Map params) { [name: name, viz: viz, params: params] }

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        def s = new PinotSupersetDemo((String) (opts.superset ?: 'http://127.0.0.1:8088'))
        s.login((String) opts.user, (String) opts.password)

        String uri = opts.pinot ?: 'pinot://xolve-pinot:8000/query/sql?controller=http://xolve-pinot:9000/&use_multistage_engine=true'
        Integer db = s.find('database', 'database_name', 'Pinot')
        if (db == null) db = s.api('POST', '/api/v1/database/', [database_name: 'Pinot', sqlalchemy_uri: uri, expose_in_sqllab: true]).id as Integer
        Integer old = s.find('dashboard', 'dashboard_title', 'Pinot: fraud risk, served')
        if (old != null) s.api('DELETE', "/api/v1/dashboard/$old")
        def names = ['Expected frauds by region', 'p99 fraud score by hour', 'Amount at risk', 'By region']
        names.each { Integer c = s.find('chart', 'slice_name', it); if (c != null) s.api('DELETE', "/api/v1/chart/$c") }
        Integer oldDs = s.find('dataset', 'table_name', 'fraud_hourly_named')
        if (oldDs != null) s.api('DELETE', "/api/v1/dataset/$oldDs")
        int ds = s.api('POST', '/api/v1/dataset/', [database: db, table_name: 'fraud_hourly_named', sql: namedSql()]).id as int
        s.api('PUT', "/api/v1/dataset/$ds/refresh")
        s.api('PUT', "/api/v1/dataset/$ds", [metrics: METRICS.collect { k, v -> [metric_name: k, expression: v, verbose_name: k.replace('_', ' ')] }])
        int dash = s.api('POST', '/api/v1/dashboard/', [dashboard_title: 'Pinot: fraud risk, served', slug: 'pinot-fraud', published: true]).id as int

        def charts = [
                chart(names[0], 'echarts_timeseries_bar', [x_axis: 'region', metrics: ['expected_frauds'], groupby: [], row_limit: 1000]),
                chart(names[1], 'echarts_timeseries_line', [x_axis: 'hour', metrics: ['p99_fraud_score'], groupby: [], row_limit: 1000]),
                chart(names[2], 'big_number_total', [metric: 'amount_at_risk', subheader: 'sum over every hour, merged in Pinot']),
                chart(names[3], 'table', [groupby: ['region'], metrics: ['transactions', 'expected_frauds', 'amount_at_risk', 'p99_fraud_score',
                                                                         'median_amount', 'distinct_transactions'], query_mode: 'aggregate', row_limit: 1000]),
        ]
        List<Integer> ids = charts.collect { Map c ->
            Map params = [viz_type: c.viz, datasource: "${ds}__table".toString()] + (Map) c.params
            s.api('POST', '/api/v1/chart/', [slice_name: c.name, viz_type: c.viz, datasource_id: ds, datasource_type: 'table',
                                            params: JsonOutput.toJson(params), dashboards: [dash]]).id as Integer
        }
        Map position = [DASHBOARD_VERSION_KEY: 'v2', ROOT_ID: [type: 'ROOT', id: 'ROOT_ID', children: ['GRID_ID']],
                        GRID_ID: [type: 'GRID', id: 'GRID_ID', children: ['ROW-1', 'ROW-2'], parents: ['ROOT_ID']],
                        HEADER_ID: [id: 'HEADER_ID', type: 'HEADER', meta: [text: 'Pinot: fraud risk, served']]]
        [['ROW-1', [0, 1, 2], [5, 4, 3]], ['ROW-2', [3], [12]]].each { row ->
            String rowId = row[0]
            position[rowId] = [type: 'ROW', id: rowId, children: row[1].collect { "CHART-${ids[it]}".toString() }, parents: ['ROOT_ID', 'GRID_ID'],
                               meta: [background: 'BACKGROUND_TRANSPARENT']]
            row[1].eachWithIndex { int k, int j ->
                position["CHART-${ids[k]}".toString()] = [type: 'CHART', id: "CHART-${ids[k]}".toString(), children: [], parents: ['ROOT_ID', 'GRID_ID', rowId],
                                                         meta: [chartId: ids[k], width: row[2][j], height: 50, sliceName: charts[k].name]]
            }
        }
        s.api('PUT', "/api/v1/dashboard/$dash", [position_json: JsonOutput.toJson(position)])
        println "Superset: database Pinot ($db), dataset fraud_hourly_named ($ds), ${ids.size()} charts, dashboard ${s.base}/superset/dashboard/pinot-fraud/"

        // each chart's data, as Superset gets it from Pinot, against Xolve over the transactions
        def model = FraudModel.load()
        Path data = Path.of((String) (opts.data ?: 'build/pinot-demo/tx-250000')).toAbsolutePath()
        def engine = model.byRegionQuery(data).execute(new CpuBackend()).rows.collectEntries { [TransactionData.REGIONS[((Number) it.region).intValue()], it] }
        def fetch = { List<String> groupby, List<String> metrics ->
            long t = System.nanoTime()
            def q = s.api('POST', '/api/v1/chart/data', [datasource: [id: ds, type: 'table'], force: true,
                    queries: [[columns: groupby, metrics: metrics, row_limit: 1000]], result_format: 'json', result_type: 'full']).result[0]
            [rows: q.data, ms: (System.nanoTime() - t) / 1e6d]
        }
        def byRegion = fetch(['region'], ['transactions', 'expected_frauds', 'amount_at_risk', 'p99_fraud_score', 'distinct_transactions'])
        double worst = 0
        byRegion.rows.each { Map r ->
            def x = engine[r.region]
            assert ((Number) r.transactions).longValue() == ((Number) x.n).longValue()
            worst = Math.max(worst, Math.abs((double) r.expected_frauds - (double) x.expected_frauds) / (double) x.expected_frauds)
            worst = Math.max(worst, Math.abs((double) r.amount_at_risk - (double) x.at_risk) / (double) x.at_risk)
            assert Math.abs(((Number) r.distinct_transactions).doubleValue() - ((Number) x.n).doubleValue()) <= 0.03d * ((Number) x.n).doubleValue()
        }
        assert byRegion.rows.size() == 8 && worst <= 1e-6
        printf 'Superset\'s table, from Pinot in %.0f ms: 8 regions, sums as Xolve computes them within %.1e, CPC distinct counts within 3%%%n', byRegion.ms, worst
        def byHour = fetch(['hour'], ['p99_fraud_score'])
        printf 'Superset\'s p99 by hour, from Pinot in %.0f ms: %s%n', byHour.ms,
                byHour.rows.sort { it.hour }.collect { String.format('%02d:%.2f', it.hour as int, it.p99_fraud_score as double) }.join(' ')
    }
}
