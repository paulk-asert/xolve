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
package xolve.mcp

import io.modelcontextprotocol.client.McpClient
import io.modelcontextprotocol.client.McpSyncClient
import io.modelcontextprotocol.client.transport.ServerParameters
import io.modelcontextprotocol.client.transport.StdioClientTransport
import io.modelcontextprotocol.json.McpJsonDefaults
import io.modelcontextprotocol.spec.McpSchema
import xolve.exec.CpuBackend
import xolve.io.ParquetFiles
import xolve.io.SalesData
import xolve.ossie.OssieModel
import xolve.sql.XolveSql
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration

import static org.junit.jupiter.api.Assertions.assertThrows

/** An Ossie model's metrics as tools, from a server launched as an MCP client launches it, with the example model and a second one. */
class MetricToolsTest {
    static final String REGIONS = '''
version: 0.3.0.dev0
name: regions_model
datasets:
  - name: sales
    source: sales
    fields:
      - {name: region, expression: {sql: region}}
      - {name: secret, expression: {sql: tax}, extended_metadata: {hidden: true}}
    metrics:
      - {name: n, expression: {sql: COUNT(*)}}
      - {name: pairs, expression: {sql: 'COUNT(DISTINCT region, secret)'}}
  - name: regions
    source: geo.regions
    fields:
      - {name: id, expression: {sql: r_id}}
      - {name: country, expression: {sql: r_country}}
    metrics:
      - {name: region_count, expression: {sql: COUNT(*)}}
relationships:
  - {name: sale_region, from: sales, to: regions, from_columns: [region], to_columns: [id]}
metrics:
  - {name: sales_per_region, expression: {sql: AGG(sales.n) / AGG(regions.region_count)}}
'''
    @TempDir
    static Path dir
    static McpSyncClient client

    @BeforeAll
    static void start() {
        SalesData.write(dir.resolve('sales'), 50_000, 2)
        ParquetFiles.write(dir.resolve('regions.parquet'), ParquetFiles.schema('message r { required int32 r_id; required binary r_country (UTF8); }'),
                (0..9).collect { [r_id: it, r_country: "country${it % 3}".toString()] as Map<String, Object> }.iterator())
        Files.writeString(dir.resolve('regions.ossie.yaml'), REGIONS)
        def params = ServerParameters.builder(Path.of(System.getProperty('java.home'), 'bin', 'java').toString())
                .args('--add-opens=java.base/java.nio=ALL-UNNAMED', '--enable-native-access=ALL-UNNAMED', '--enable-preview',
                        '-cp', System.getProperty('xolve.mcp.cp'), 'xolve.mcp.XolveMcpServer',
                        "sales=${dir.resolve('sales')}".toString(), "geo.regions=${dir.resolve('regions.parquet')}".toString(), 'backend=cpu',
                        "model=${System.getProperty('xolve.ossie.example')}".toString(), "model=${dir.resolve('regions.ossie.yaml')}".toString())
                .build()
        client = McpClient.sync(new StdioClientTransport(params, McpJsonDefaults.mapper)).requestTimeout(Duration.ofSeconds(60)).build()
        client.initialize()
    }

    @AfterAll
    static void stop() { client?.closeGracefully() }

    static McpSchema.CallToolResult call(String tool, Map<String, Object> args) { client.callTool(new McpSchema.CallToolRequest(tool, args)) }

    static String text(McpSchema.CallToolResult r) { ((McpSchema.TextContent) r.content()[0]).text() }

    @Test
    void theToolsAreThereAndTheInstructionsSendAnAgentToThem() {
        def tools = client.listTools().tools()
        assert tools*.name().sort() == ['explain', 'list_metrics', 'list_tables', 'query', 'query_metrics']
        assert tools.every { it.annotations().readOnlyHint() }
        assert client.serverInstructions.contains('call list_metrics first')
        assert !new XolveMcpServer([:], 'cpu').instructions().contains('list_metrics')
    }

    @Test
    void listMetricsSaysWhatEachMeansAndWhatItReaches() {
        def r = call('list_metrics', [model: 'sales_model'])
        assert !r.isError(), text(r)
        def s = (Map) r.structuredContent(), t = text(r)
        def metrics = (s.metrics as List<Map>).collectEntries { [it.name, it] }
        assert metrics.keySet() == ['sales.gross_revenue', 'sales.net_revenue', 'sales.sale_count', 'sales.average_basket', 'sales.median_price', 'sales.price_spread'] as Set
        assert metrics['sales.net_revenue'].ai_context.synonyms.contains('turnover') && metrics['sales.net_revenue'].desired_direction == 'higher_is_better'
        assert !metrics['sales.net_revenue'].unavailable && !metrics['sales.median_price'].unavailable && !metrics['sales.price_spread'].unavailable
        assert !(s.dimensions as List<Map>)*.name.contains('sales.id')                     // hidden
        assert t.contains('instructions: Revenue is always net_revenue') && t.contains('also called revenue, sales, turnover') && !t.contains('NOT AVAILABLE HERE')

        def other = call('list_metrics', [model: 'regions_model'])
        def two = ((Map) other.structuredContent()).metrics as List<Map>
        assert two.find { it.name == 'sales.pairs' }.unavailable.contains('COUNT(DISTINCT') && text(other).contains('NOT AVAILABLE HERE')
        assert two.findAll { !it.unavailable }.collectEntries { [it.name, it.reaches] } == ['sales.n': ['sales', 'regions'], 'regions.region_count': ['regions'], sales_per_region: ['regions']]
    }

    @Test
    void queryMetricsGivesWhatItsDefinitionSays() {
        def r = call('query_metrics', [model: 'sales_model', metrics: ['sales.net_revenue', 'sales.sale_count'], dimensions: ['sales.region'], filters: ["sales.category = 'books'"], limit: 3])
        assert !r.isError(), text(r)
        def s = (Map) r.structuredContent()
        def all = new XolveSql().table('sales', dir.resolve('sales')).execute(
                "SELECT region, SUM(price * qty * (1 - tax)) AS r, COUNT(*) AS n FROM sales WHERE category = 'books' GROUP BY region ORDER BY r DESC", new CpuBackend()).rows
        assert s.columns == ['region', 'net_revenue', 'sale_count'] && s.rowCount == all.size() && s.truncated
        assert (s.rows as List<List>)*.get(0) == all.take(3)*.get(0)                       // the top ones, not any
        [s.rows as List<List>, all.take(3)].transpose().each { List a, List b -> assert a[2] == b[2] && Math.abs((a[1] as double) - (b[1] as double)) <= 1e-6 * Math.abs(b[1] as double) }
        assert text(r).contains('the first 3 by net_revenue shown')

        // a metric of two datasets, and one over a table with a dot in its name
        def two = (Map) call('query_metrics', [model: 'regions_model', metrics: ['sales.n', 'sales_per_region'], dimensions: ['regions.country']]).structuredContent()
        assert (two.rows as List<List>).sum { it[1] as long } == 100_000
        // country0 has regions 0, 3, 6 and 9, though nothing is sold in 9
        def row = (two.rows as List<List>).find { it[0] == 'country0' }
        assert Math.abs((row[2] as double) - (row[1] as double) / 4) < 1e-9
    }

    @Test
    void whatIsWrongOrCannotBeAnsweredIsAToolErrorWithTheReason() {
        def e = call('query_metrics', [model: 'regions_model', metrics: ['regions.region_count'], dimensions: ['sales.region']])
        assert e.isError() && text(e).startsWith('E_NO_PATH:')
        e = call('query_metrics', [model: 'sales_model', metrics: ['sales.profit']])
        assert e.isError() && text(e).startsWith('E_NAME_NOT_FOUND:')
        e = call('query_metrics', [model: 'regions_model', metrics: ['sales.pairs']])
        assert e.isError() && text(e).startsWith("Xolve can't run this:") && text(e).contains('COUNT(DISTINCT')
        e = call('list_metrics', [model: 'nothing'])
        assert e.isError()
        // hidden isn't secret: it can still be named
        assert !call('query_metrics', [model: 'regions_model', metrics: ['sales.n'], filters: ['sales.secret > 0.1']]).isError()
    }

    @Test
    void aServerTakesEachModelOnce() {
        def server = new XolveMcpServer([sales: dir.resolve('sales').toString()], 'cpu').model(OssieModel.parse(REGIONS))
        assert server.tools().size() == 5 && server.models.values()[0].backend.is(server.backend)
        assertThrows(IllegalArgumentException) { server.model(OssieModel.parse(REGIONS)) }
        // the model's other source has no table here: what needs it is marked, the rest can be asked
        def metrics = (server.models.values()[0].describe().metrics as List<Map>).collectEntries { [it.name, it.unavailable] }
        assert metrics['sales.n'] == null && metrics['regions.region_count'].contains('no table registered for geo.regions')
    }
}
