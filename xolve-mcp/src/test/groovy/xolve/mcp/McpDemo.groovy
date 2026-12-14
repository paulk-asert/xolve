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
import io.modelcontextprotocol.client.transport.ServerParameters
import io.modelcontextprotocol.client.transport.StdioClientTransport
import io.modelcontextprotocol.json.McpJsonDefaults
import io.modelcontextprotocol.spec.McpSchema

import java.nio.file.Path
import java.time.Duration

/**
 * What an agent sees: the Xolve MCP server launched over stdio (its installed launcher), its
 * tools, a table listing, a query, and a refusal with its reason. Args: the launcher, then the
 * server's arguments (name=path...).
 */
class McpDemo {
    static void main(String[] args) {
        def params = ServerParameters.builder(args[0]).args(args.drop(1).toList()).build()
        McpClient.sync(new StdioClientTransport(params, McpJsonDefaults.mapper)).requestTimeout(Duration.ofSeconds(60)).build().withCloseable { client ->
            client.initialize()
            println "server: ${client.serverInfo.name()} ${client.serverInfo.version()}"
            println "tools : ${client.listTools().tools().collect { it.name() }.join(', ')}"
            def call = { String tool, Map a ->
                def r = client.callTool(new McpSchema.CallToolRequest(tool, a))
                println "\n> $tool ${a ? a : ''}${r.isError() ? '   (a tool error)' : ''}"
                String text = ((McpSchema.TextContent) r.content()[0]).text()
                println text.readLines().collect { '  ' + it }.join('\n')
            }
            call('list_tables', [:])
            call('query', [sql: "SELECT region, COUNT(*) AS orders, SUM(price * qty) AS revenue FROM sales " +
                    "WHERE category IN ('books', 'toys') AND review IS NULL AND price > 20 GROUP BY region ORDER BY revenue DESC LIMIT 3"])
            call('query', [sql: "SELECT category, COUNT(*) AS n FROM sales WHERE INITCAP(category) = 'Books' GROUP BY category"])
            call('query', [sql: "SELECT category, COUNT(*) AS n FROM sales WHERE category = 'books' GROUP BY category"])
            // a metric the organization has defined, by name (xolve-ossie/examples/sales.ossie.yaml)
            call('list_metrics', [:])
            call('query_metrics', [metrics: ['sales.net_revenue', 'sales.sale_count'], dimensions: ['sales.region'], filters: ["sales.category IN ('books', 'toys')"], limit: 3])
            call('query_metrics', [metrics: ['sales.price_spread'], dimensions: ['sales.region']])
            client.closeGracefully()
        }
    }
}
