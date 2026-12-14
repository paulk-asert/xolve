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
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.XolveSql
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.time.Duration
import java.time.LocalDate

/**
 * The MCP server as a client sees it: launched over stdio by the MCP Java SDK's client, as Claude
 * Code or Claude Desktop launch it. Its tools list the tables, explain and run SQL, give the rows
 * Xolve gives directly, and turn a refusal into a tool error with Xolve's reason.
 */
class XolveMcpServerTest {
    @TempDir
    static Path dir
    static McpSyncClient client

    @BeforeAll
    static void start() {
        SalesData.write(dir.resolve('sales'), 50_000, 2)
        def type = MessageTypeParser.parseMessageType('message orders { required int32 id; optional int32 sold_on (DATE); required float amount; }')
        def factory = new SimpleGroupFactory(type)
        def start = LocalDate.of(2026, 1, 1)
        ExampleParquetWriter.builder(new LocalOutputFile(dir.resolve('orders.parquet'))).withConf(new PlainParquetConfiguration()).withType(type).build().withCloseable { w ->
            (0..<500).each { int i ->
                def g = factory.newGroup().append('id', i).append('amount', (float) (i % 40))
                if (i % 13 != 0) g.append('sold_on', (int) start.plusDays(i % 60).toEpochDay())
                w.write(g)
            }
        }
        def params = ServerParameters.builder(Path.of(System.getProperty('java.home'), 'bin', 'java').toString())
                .args('--add-opens=java.base/java.nio=ALL-UNNAMED', '--enable-native-access=ALL-UNNAMED', '--enable-preview',
                        '-cp', System.getProperty('xolve.mcp.cp'), 'xolve.mcp.XolveMcpServer',
                        "sales=${dir.resolve('sales')}".toString(), "orders=${dir.resolve('orders.parquet')}".toString(), 'backend=cpu', 'maxRows=50')
                .build()
        client = McpClient.sync(new StdioClientTransport(params, McpJsonDefaults.mapper)).requestTimeout(Duration.ofSeconds(60)).build()
        client.initialize()
    }

    @AfterAll
    static void stop() { client?.closeGracefully() }

    static McpSchema.CallToolResult call(String tool, Map<String, Object> args = [:]) {
        client.callTool(new McpSchema.CallToolRequest(tool, args))
    }

    static String text(McpSchema.CallToolResult r) { ((McpSchema.TextContent) r.content()[0]).text() }

    @Test
    void theToolsAreReadOnlyAndExplainThemselves() {
        assert client.serverInfo.name() == 'xolve'
        assert client.serverInstructions.contains("Xolve can't run this:")
        def tools = client.listTools().tools()
        assert tools*.name().sort() == ['explain', 'list_tables', 'query']
        assert tools.every { it.annotations().readOnlyHint() && !it.annotations().destructiveHint() }
    }

    /** a moment as ISO 8601 has it, its offset included */
    @Test
    void moments() {
        def r = call('query', [sql: "SELECT CAST('2026-01-31 10:30:00.25+02:00' AS TIMESTAMP WITH LOCAL TIME ZONE) AS m"])
        assert !r.isError() && java.time.OffsetDateTime.parse(((Map) r.structuredContent()).rows[0][0]).toInstant() == java.time.Instant.parse('2026-01-31T08:30:00.25Z'), text(r)
    }

    @Test
    void listTablesGivesColumnsTypesAndRows() {
        def r = call('list_tables')
        assert !r.isError()
        def tables = ((Map) r.structuredContent()).tables as List<Map>
        assert tables*.name.sort() == ['orders', 'sales']
        def sales = tables.find { it.name == 'sales' }
        assert sales.rows == 100_000 && sales.files == 2
        assert (sales.columns as List<Map>).find { it.name == 'category' }.type == 'VARCHAR'
        assert (tables.find { it.name == 'orders' }.columns as List<Map>).find { it.name == 'sold_on' }.type == 'DATE'
        assert text(r).contains('sales (100,000 rows, 2 file(s))')
    }

    @Test
    void queryGivesWhatXolveGivesDirectly() {
        String q = "SELECT region, COUNT(*) AS n, SUM(price * qty) AS revenue FROM sales WHERE category IN ('books', 'toys') AND price > 20 GROUP BY region ORDER BY region"
        def r = call('query', [sql: q])
        assert !r.isError(), text(r)
        def s = (Map) r.structuredContent()
        def direct = new XolveSql().table('sales', dir.resolve('sales')).execute(q, new CpuBackend())
        assert s.columns == direct.columns && s.rowCount == direct.rows.size() && !s.truncated
        [s.rows as List<List>, direct.rows].transpose().each { List a, List b ->
            assert a[0] == b[0] && a[1] == b[1]
            assert Math.abs((a[2] as double) - (b[2] as double)) <= 1e-9 * Math.abs(b[2] as double)
        }
        assert (s.plan as List<String>).any { it.contains('group by') } && s.backend == 'cpu'
        // dates come back as ISO dates
        def d = (Map) call('query', [sql: "SELECT sold_on, SUM(amount) AS s FROM orders WHERE sold_on < DATE '2026-01-03' GROUP BY sold_on ORDER BY sold_on"]).structuredContent()
        assert (d.rows as List<List>)*.get(0) == ['2026-01-01', '2026-01-02']
        def t = (Map) call('query', [sql: "SELECT MAX(CAST(sold_on AS TIMESTAMP)) + INTERVAL '90' MINUTE AS t FROM orders WHERE sold_on < DATE '2026-01-03'"]).structuredContent()
        assert t.rows == [['2026-01-02T01:30:00']]
    }

    @Test
    void rowsAreLimitedAndSaySo() {
        def r = call('query', [sql: 'SELECT id, price FROM sales WHERE price > 199', limit: 10])
        def s = (Map) r.structuredContent()
        assert (s.rows as List).size() == 10 && s.truncated && (s.rowCount as long) > 10
        assert text(r).contains('the first 10 shown')
        // the server's maxRows caps any limit
        assert ((call('query', [sql: 'SELECT id FROM sales', limit: 100_000]).structuredContent() as Map).rows as List).size() == 50
    }

    @Test
    void refusalsAndErrorsAreToolErrorsWithTheReason() {
        def refused = call('query', [sql: "SELECT COUNT(*) FROM sales WHERE INITCAP(category) = 'Books'"])
        assert refused.isError() && text(refused).startsWith("Xolve can't run this:") && text(refused).contains('INITCAP')
        def explained = call('explain', [sql: 'SELECT CAST(price AS VARCHAR) FROM sales'])
        assert explained.isError() && text(explained).contains('CAST it to a DECIMAL')
        def unknown = call('query', [sql: 'SELECT nope FROM sales'])
        assert unknown.isError() && text(unknown).contains('nope')
        // and the server is still there
        def plan = call('explain', [sql: 'SELECT region, COUNT(*) FROM sales GROUP BY region'])
        assert !plan.isError() && text(plan).contains('Runs on ') && text(plan).contains('on the CPU')
    }

    @Test
    void theInstructionsTellOfTheAiFunctionsOnlyWithAModel() {
        def server = new XolveMcpServer([sales: dir.resolve('sales').toString()], 'cpu')
        assert !server.instructions().contains('AI_FILTER')
        def judge = new xolve.ai.ChatJudge('judge', { String prompt -> '[]' } as java.util.function.Function<String, String>)
        server.sql.model('judge', judge)
        assert server.instructions().contains("AI_FILTER(text_column, 'yes/no question' [, 'model'])")
        assert server.instructions().contains('models: judge;')
        assert !server.instructions().contains("EMBED('text'")
        server.sql.model('words', new xolve.ai.TextEmbedder() {
            String getName() { 'words' }
            int getDimensions() { 4 }
            List<float[]> embed(List<String> texts) { texts.collect { new float[4] } }
        })
        assert server.instructions().contains("EMBED('text' [, 'model']) is the vector of a text (models: words)")
        assert server.instructions().contains('models: judge;')
    }
}
