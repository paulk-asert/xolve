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
package xolve.flight

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import xolve.ai.FraudModel
import xolve.exec.CpuBackend
import xolve.sql.XolveSql

import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Path

/**
 * An Apache Superset dashboard over Xolve, defined through Superset's REST API: a database
 * (xolve://host:port, the dialect over ADBC and Arrow Flight SQL), a virtual dataset holding the
 * fraud model's per-row scoring SQL, metrics over it, four charts and a dashboard. Then each chart's
 * data, as Superset computes it (its GROUP BY over the model's view, run by Xolve), is checked
 * against Xolve running the same aggregation directly.
 * Usage: SupersetDemo superset=http://127.0.0.1:8088 xolve=xolve://host.lima.internal:32010 data=/path/to/transactions
 */
class SupersetDemo {
    final String base
    final HttpClient http = HttpClient.newBuilder().cookieHandler(new CookieManager()).build()
    String token, csrf

    SupersetDemo(String base) { this.base = base }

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

    /** the id of the object of a kind with a name, or null */
    Integer find(String kind, String column, String value) {
        def q = URLEncoder.encode("(filters:!((col:$column,opr:eq,value:'$value')))", 'UTF-8')
        def hit = api('GET', "/api/v1/$kind/?q=$q").result.find { it[column] == value }
        hit ? hit.id as Integer : null
    }

    static final Map<String, String> METRICS = [
            transactions     : 'COUNT(*)',
            expected_frauds  : 'SUM(score)',
            actual_frauds    : 'SUM(fraud)',
            amount_at_risk   : 'SUM(amount * score)',
            model_fraud_rate : 'AVG(score)',
            actual_fraud_rate: 'AVG(CAST(fraud AS DOUBLE))',
    ]

    /** the model's per-row view: what the virtual dataset holds */
    static String scoredSql(FraudModel model) {
        """SELECT region, hour_of_day, amount, fraud, ${model.scoreSql()} AS score
           FROM (SELECT region, hour_of_day, amount, fraud, ${FraudModel.featuresSql()} FROM tx WHERE amount > 0) AS f""".stripIndent().trim()
    }

    static Map chart(String name, String viz, Map params) { [name: name, viz: viz, params: params] }

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        def s = new SupersetDemo((String) (opts.superset ?: 'http://127.0.0.1:8088'))
        s.login('admin', (String) (opts.password ?: 'xolve-local-only'))
        def model = FraudModel.load()

        // the database
        Integer db = s.find('database', 'database_name', 'Xolve')
        if (db == null) db = s.api('POST', '/api/v1/database/', [database_name: 'Xolve', sqlalchemy_uri: opts.xolve ?: 'xolve://host.lima.internal:32010',
                                                                  expose_in_sqllab: true]).id as Integer
        // a fresh dashboard, charts and dataset
        Integer old = s.find('dashboard', 'dashboard_title', 'Xolve: fraud scoring')
        if (old != null) s.api('DELETE', "/api/v1/dashboard/$old")
        ['Expected and actual frauds by region', 'Amount at risk', 'Fraud rate by hour: model and labels', 'Fraud by region'].each {
            Integer c = s.find('chart', 'slice_name', it)
            if (c != null) s.api('DELETE', "/api/v1/chart/$c")
        }
        Integer oldDs = s.find('dataset', 'table_name', 'fraud_scores')
        if (oldDs != null) s.api('DELETE', "/api/v1/dataset/$oldDs")
        int ds = s.api('POST', '/api/v1/dataset/', [database: db, table_name: 'fraud_scores', sql: scoredSql(model)]).id as int
        s.api('PUT', "/api/v1/dataset/$ds/refresh")
        s.api('PUT', "/api/v1/dataset/$ds", [metrics: METRICS.collect { k, v -> [metric_name: k, expression: v, verbose_name: k.replace('_', ' ')] }])
        int dash = s.api('POST', '/api/v1/dashboard/', [dashboard_title: 'Xolve: fraud scoring', slug: 'xolve-fraud', published: true]).id as int

        def charts = [
                chart('Expected and actual frauds by region', 'echarts_timeseries_bar',
                        [x_axis: 'region', metrics: ['expected_frauds', 'actual_frauds'], groupby: [], row_limit: 1000]),
                chart('Amount at risk', 'big_number_total', [metric: 'amount_at_risk', subheader: 'sum of amount x model score']),
                chart('Fraud rate by hour: model and labels', 'echarts_timeseries_line',
                        [x_axis: 'hour_of_day', metrics: ['model_fraud_rate', 'actual_fraud_rate'], groupby: [], row_limit: 1000]),
                chart('Fraud by region', 'table',
                        [groupby: ['region'], metrics: ['transactions', 'expected_frauds', 'actual_frauds', 'amount_at_risk'], query_mode: 'aggregate', row_limit: 1000]),
        ]
        List<Integer> ids = charts.collect { Map c ->
            Map params = [viz_type: c.viz, datasource: "${ds}__table".toString()] + (Map) c.params
            s.api('POST', '/api/v1/chart/', [slice_name: c.name, viz_type: c.viz, datasource_id: ds, datasource_type: 'table',
                                            params: JsonOutput.toJson(params), dashboards: [dash]]).id as Integer
        }
        // the layout: two rows of two
        Map position = [DASHBOARD_VERSION_KEY: 'v2', ROOT_ID: [type: 'ROOT', id: 'ROOT_ID', children: ['GRID_ID']],
                        GRID_ID: [type: 'GRID', id: 'GRID_ID', children: ['ROW-1', 'ROW-2'], parents: ['ROOT_ID']],
                        HEADER_ID: [id: 'HEADER_ID', type: 'HEADER', meta: [text: 'Xolve: fraud scoring']]]
        [['ROW-1', [0, 1], [8, 4]], ['ROW-2', [2, 3], [6, 6]]].each { row ->
            String rowId = row[0]
            position[rowId] = [type: 'ROW', id: rowId, children: row[1].collect { "CHART-${ids[it]}".toString() }, parents: ['ROOT_ID', 'GRID_ID'],
                               meta: [background: 'BACKGROUND_TRANSPARENT']]
            row[1].eachWithIndex { int k, int j ->
                position["CHART-${ids[k]}".toString()] = [type: 'CHART', id: "CHART-${ids[k]}".toString(), children: [], parents: ['ROOT_ID', 'GRID_ID', rowId],
                                                         meta: [chartId: ids[k], width: row[2][j], height: 50, sliceName: charts[k].name]]
            }
        }
        s.api('PUT', "/api/v1/dashboard/$dash", [position_json: JsonOutput.toJson(position)])
        println "Superset: database Xolve ($db), dataset fraud_scores ($ds), ${ids.size()} charts, dashboard ${s.base}/superset/dashboard/xolve-fraud/"

        // each chart's data as Superset computes it, against Xolve directly
        def engine = new XolveSql().table('tx', Path.of((String) opts.data))
        def check = { String title, List<String> groupby, List<String> metrics ->
            long t = System.nanoTime()
            def data = s.api('POST', '/api/v1/chart/data', [datasource: [id: ds, type: 'table'], force: true,
                    queries: [[columns: groupby, metrics: metrics, row_limit: 1000, orderby: groupby.collect { [it, true] }]],
                    result_format: 'json', result_type: 'full'])
            double ms = (System.nanoTime() - t) / 1e6d
            def q = data.result[0]
            String direct = "SELECT ${(groupby + metrics.collect { "${METRICS[it]} AS $it" }).join(', ')} FROM (${scoredSql(model)}) AS s" +
                    (groupby ? " GROUP BY ${groupby.join(', ')}" : '')
            def expected = engine.execute(direct, new CpuBackend()).rows
            def key = { List r -> groupby ? r[0] : 0 }
            Map e = expected.collectEntries { [key(it), it] }
            double worst = 0
            q.data.each { Map row ->
                def er = (List) e[groupby ? row[groupby[0]] : 0]
                metrics.eachWithIndex { String m, int i ->
                    double x = (er[groupby.size() + i] as Number).doubleValue(), y = (row[m] as Number).doubleValue()
                    worst = Math.max(worst, Math.abs(x - y) / Math.max(1d, Math.abs(x)))
                }
            }
            printf '  %-38s %2d rows from Superset in %,6.0f ms; the same as Xolve directly within %.1e%n', title, q.data.size(), ms, worst
            assert q.data.size() == expected.size() && worst <= 1e-6
            q.data
        }
        println 'Superset\'s chart data, run by Xolve:'
        def byRegion = check('expected and actual frauds by region', ['region'], ['expected_frauds', 'actual_frauds'])
        check('amount at risk', [], ['amount_at_risk'])
        def byHour = check('fraud rate by hour', ['hour_of_day'], ['model_fraud_rate', 'actual_fraud_rate'])
        check('the table', ['region'], ['transactions', 'expected_frauds', 'actual_frauds', 'amount_at_risk'])
        byRegion.sort { it.region }.each { printf '    region %d: expected %,.0f, actual %,.0f%n', it.region, it.expected_frauds as double, it.actual_frauds as double }
        def night = byHour.findAll { (it.hour_of_day as int) in [23, 0, 1, 2, 3, 4] }, day = byHour.findAll { (it.hour_of_day as int) in 10..17 }
        printf '    fraud rate at night (23:00-05:00): model %.1f%%, labels %.1f%%; by day (10:00-18:00): model %.1f%%, labels %.1f%%%n',
                100 * (night.sum { it.model_fraud_rate as double } as double) / night.size(), 100 * (night.sum { it.actual_fraud_rate as double } as double) / night.size(),
                100 * (day.sum { it.model_fraud_rate as double } as double) / day.size(), 100 * (day.sum { it.actual_fraud_rate as double } as double) / day.size()
    }
}
