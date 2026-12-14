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
package xolve.agent

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import io.modelcontextprotocol.client.McpClient
import io.modelcontextprotocol.client.McpSyncClient
import io.modelcontextprotocol.client.transport.ServerParameters
import io.modelcontextprotocol.client.transport.StdioClientTransport
import io.modelcontextprotocol.json.McpJsonDefaults
import io.modelcontextprotocol.spec.McpSchema
import xolve.Query
import xolve.ai.jitllm.JitLlmEmbedder
import xolve.exec.Backend
import org.beehive.jitllm.api.*

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.sql.Timestamp
import java.time.Duration

/**
 * The agent loop beside Apache Doris, each system doing what it's for:
 * <ol>
 *   <li>Xolve embeds the reviews where it scans them ({@code Query.embed}, Qwen3-Embedding through
 *   jitLLM on the GPU) and the vectors are stream-loaded into a Doris table with an HNSW index</li>
 *   <li>an agent (a local model through jitLLM, with tool calls) answers questions with three tools:
 *   {@code search_reviews}, Doris's vector search; {@code list_tables} and {@code query}, Xolve's MCP
 *   server over stdio, for exact numbers over the sales and reviews files</li>
 *   <li>every model turn and tool call is logged to a Doris table (a VARIANT column for the details),
 *   and Doris reports on the agent's own work at the end</li>
 * </ol>
 * Options: chat=GGUF embed=GGUF mcp=LAUNCHER sales=DIR [reviews=FILE] [keepDoris=true] [only=N]
 */
class AgentLoopDemo {
    static final String DORIS = 'xolve-agent-doris'
    static final String DORIS_IMAGE = 'apache/doris:all-in-one-4.1.5'
    static final String QUERY_PREFIX = 'Instruct: Given a question about customer reviews, retrieve reviews that answer it\nQuery: '

    static final List<String> QUESTIONS = [
        'Which region had the most revenue (price * qty) from books, and what do customers complain about in books reviews?',
        'Is there a region where complaints about garden products stand out? Back it up with numbers from the reviews table.',
    ]

    static final String SYSTEM = '''\
        You are a retail analyst. Answer with facts from your tools, never from guesses.
        - Every number in your answer (revenue, counts of reviews, averages) must come from the query tool:
          SQL over the tables list_tables describes. Xolve runs it exactly or says why it can't; if it can't,
          rewrite the query. Never count search results: search_reviews returns a sample, not a count.
        - To learn what customers say, use search_reviews: describe the problem in plain words
          (for example "damaged on delivery", "leaking"), not a single word like "complaint".
        - Revenue is SUM(price * qty) over the sales table. Regions are numbered 0 to 7. Reviews with
          1 or 2 stars are complaints.
        Keep the final answer short: the numbers from SQL, then what the reviews say.'''.stripIndent()

    String runId = "run-${System.currentTimeMillis()}"
    Connection doris
    McpSyncClient engine
    JitLlmEmbedder embedder
    TextGenerationModel chat
    int step
    String schema

    static void main(String[] args) {
        Map<String, String> opts = args.collectEntries { it.split('=', 2) as List }
        def demo = new AgentLoopDemo()
        Path work = Path.of('build/agent-demo').toAbsolutePath()
        Path reviews = opts.reviews ? Path.of(opts.reviews) : ReviewData.write(work.resolve('reviews.parquet'))
        try {
            demo.embedder = new JitLlmEmbedder(Path.of(opts.embed))
            List<Map<String, Object>> docs = demo.embedReviews(reviews)
            demo.doris = startDoris()
            demo.loadReviews(docs, work)
            demo.engine = mcp(opts.mcp, ["sales=${opts.sales}".toString(), "reviews=$reviews".toString()])
            demo.chat = (TextGenerationModel) LocalModels.load(Path.of(opts.chat), ModelOptions.builder().contextLength(8192).build())
            demo.schema = demo.run('list_tables', [:]).text
            def questions = opts.only ? [QUESTIONS[(opts.only as int) - 1]] : QUESTIONS
            questions.each { demo.ask(it) }
            demo.report()
        } finally {
            demo.engine?.closeGracefully()
            demo.chat?.close()
            demo.embedder?.close()
            demo.doris?.close()
            if (opts.keepDoris != 'true') docker('rm', '-f', DORIS)
        }
    }

    // ---- 1. Xolve embeds the reviews where it scans them

    List<Map<String, Object>> embedReviews(Path reviews) {
        long t = System.nanoTime()
        def result = Query.parquet(reviews).embed('embedding', 'text', embedder).execute(Query.backend('cpu'))
        double s = (System.nanoTime() - t) / 1e9d
        printf('Xolve embedded %,d reviews in %.1f s (%.0f a second, %s, %d dimensions)%n',
                result.rows.size(), s, result.rows.size() / s, embedder.name, embedder.dimensions)
        result.rows
    }

    void loadReviews(List<Map<String, Object>> docs, Path work) {
        def st = doris.createStatement()
        st.execute("""CREATE TABLE reviews (id INT NOT NULL, region INT NOT NULL, category VARCHAR(16) NOT NULL, stars INT NOT NULL,
                      reviewed_on DATE NOT NULL, text VARCHAR(256) NOT NULL, embedding ARRAY<FLOAT> NOT NULL,
                      INDEX idx_category (category) USING INVERTED,
                      INDEX idx_embedding (embedding) USING ANN PROPERTIES ("index_type" = "hnsw", "metric_type" = "inner_product", "dim" = "${embedder.dimensions}"))
                      DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")""")
        st.execute('''CREATE TABLE agent_traces (run_id VARCHAR(32) NOT NULL, step INT NOT NULL, at DATETIME(3) NOT NULL,
                      kind VARCHAR(16) NOT NULL, tool VARCHAR(32), ok BOOLEAN, millis DOUBLE, prompt_tokens INT, generated_tokens INT,
                      detail VARIANT) DUPLICATE KEY(run_id, step) DISTRIBUTED BY HASH(run_id) BUCKETS 1 PROPERTIES ("replication_num" = "1")''')
        Path json = work.resolve('reviews.json')
        json.toFile().text = JsonOutput.toJson(docs.collect { Map d ->
            [id: d.id, region: d.region, category: d.category, stars: d.stars, reviewed_on: d.reviewed_on.toString(), text: d.text,
             embedding: d.embedding]
        })
        long t = System.nanoTime()
        def p = new ProcessBuilder('curl', '-sS', '-u', 'root:', '-H', 'Expect: 100-continue', '-H', 'format: json',
                '-H', 'strip_outer_array: true', '-T', json.toString(), 'http://127.0.0.1:8040/api/agent/reviews/_stream_load')
                .redirectErrorStream(true).start()
        String reply = p.inputStream.text
        if (p.waitFor() != 0 || !reply.contains('"Status": "Success"')) throw new IllegalStateException("Doris's stream load failed: $reply")
        def n = st.executeQuery('SELECT COUNT(*) FROM reviews'); n.next()
        printf('Doris loaded %,d reviews with their embeddings into an HNSW index in %.1f s%n', n.getLong(1), (System.nanoTime() - t) / 1e9d)
        st.close()
    }

    // ---- 2. the agent

    List<ToolSpec> tools() {
        [new ToolSpec('search_reviews', 'Search customer reviews by meaning. Returns the closest distinct review texts, each with how many of the ' +
                'nearest 50 reviews say it and in which regions: a sample to read, not a count (use query for counts).',
                '{"type":"object","properties":{"query":{"type":"string","description":"what to look for, in plain words"},' +
                        '"category":{"type":"string","description":"optional: only this product category (books, games, garden, kitchen, music, outdoor, toys)"},' +
                        '"k":{"type":"integer","description":"how many reviews (default 8)"}},"required":["query"]}'),
         new ToolSpec('list_tables', 'The tables the query tool can read, with their columns and types.', '{"type":"object","properties":{}}'),
         new ToolSpec('query', 'Run one SQL query (Apache Calcite SQL) over the tables and return its rows. Exact numbers, or an error that says why.',
                 '{"type":"object","properties":{"sql":{"type":"string","description":"one SQL query, no semicolon"}},"required":["sql"]}')]
    }

    void ask(String question) {
        println "\n=== $question"
        // the tables up front, from Xolve's list_tables: a small model given the schema doesn't invent tables
        List<ChatMessage> messages = [ChatMessage.of(ChatRole.SYSTEM, SYSTEM + '\nThe tables (and only these):\n' + schema),
                                      ChatMessage.of(ChatRole.USER, question)]
        for (int turn = 0; turn < 8; turn++) {
            def session = chat.newSession(SessionOptions.builder().thinkingMode(ThinkingMode.DISABLED).build())
            long t = System.nanoTime()
            def r = session.generate(GenerationRequest.builder().messages(messages).tools(tools()).maxNewTokens(400).temperature(0f).build())
            session.close()
            double ms = (System.nanoTime() - t) / 1e6d
            def calls = r.toolCalls() ?: []
            trace('model', null, true, ms, r.promptTokens(), r.generatedTokens(), [question: question, turn: turn,
                    calls: calls.collect { it.name() }, finish: r.finishReason().toString()])
            if (!calls) {
                printf('--- answer (%.1f s, %d tokens in, %d out)%n%s%n', ms / 1000, r.promptTokens(), r.generatedTokens(), r.text().trim())
                return
            }
            messages << new ChatMessage(ChatRole.ASSISTANT, calls.collect { (ChatContent) it })
            calls.each { ChatContent.ToolCall call ->
                Map args = call.argumentsJson() ? (Map) new JsonSlurper().parseText(call.argumentsJson()) : [:]
                long t2 = System.nanoTime()
                Map result = run(call.name(), args)
                double ms2 = (System.nanoTime() - t2) / 1e6d
                println "> ${call.name()} ${JsonOutput.toJson(args)}  (${String.format('%.0f', ms2)} ms${result.ok ? '' : ', an error'})"
                println result.text.toString().readLines().take(12).collect { '    ' + it }.join('\n')
                trace('tool', call.name(), (boolean) result.ok, ms2, null, null, [args: args, rows: result.rows, error: result.ok ? null : result.text])
                messages << new ChatMessage(ChatRole.TOOL, [(ChatContent) new ChatContent.ToolResult(call.id(), call.name(), JsonOutput.toJson([result: result.text]))])
            }
        }
        println '--- no answer within 8 turns'
    }

    /** a tool's result: [ok, text (what the model reads), rows] */
    Map run(String tool, Map args) {
        switch (tool) {
            case 'search_reviews': return searchReviews((String) args.query, (String) args.category, args.k == null ? 8 : (args.k as int))
            case 'list_tables':
            case 'query':
                if (tool == 'query' && args.sql) args.sql = args.sql.toString().trim().replaceFirst(/;+$/, '')
                def r = engine.callTool(new McpSchema.CallToolRequest(tool, args))
                String text = ((McpSchema.TextContent) r.content()[0]).text()
                return [ok: !r.isError(), text: text, rows: (r.structuredContent() as Map)?.rowCount]
        }
        [ok: false, text: "no tool called $tool", rows: 0]
    }

    /** the question embedded as a query, then Doris's vector search (its HNSW index: ORDER BY score DESC LIMIT k) */
    Map searchReviews(String query, String category, int k) {
        float[] q = embedder.embedOne(query, QUERY_PREFIX)
        String vector = '[' + q.collect { String.format('%.6f', it) }.join(',') + ']'
        String where = category ? "WHERE category = '${category.replace("'", "''")}'" : ''
        def st = doris.createStatement()
        // the nearest 50 by the HNSW index, then identical texts grouped: what is said, how often, where
        def rs = st.executeQuery("""SELECT region, category, stars, text, inner_product_approximate(embedding, $vector) AS score
                                    FROM reviews $where ORDER BY score DESC LIMIT 50""")
        Map<String, Map> byText = new LinkedHashMap<>()
        while (rs.next()) {
            def g = byText.computeIfAbsent(rs.getString(4)) { [category: rs.getString(2), n: 0, regions: new TreeSet<Integer>(), stars: [], score: rs.getDouble(5)] }
            g.n++; g.regions << rs.getInt(1); g.stars << rs.getInt(3)
        }
        st.close()
        def lines = byText.take(Math.min(Math.max(k, 1), 12)).collect { String text, Map g ->
            String.format('"%s" (%s, %d of the nearest 50, regions %s, %.1f stars on average, similarity %.2f)', text, g.category, g.n,
                    g.regions.join(' '), (g.stars as List<Integer>).sum(0) / (double) g.n, g.score)
        }
        [ok: true, text: lines.join('\n') ?: '(no reviews)', rows: lines.size()]
    }

    // ---- 3. the agent's trace, in Doris

    void trace(String kind, String tool, boolean ok, double ms, Integer promptTokens, Integer generatedTokens, Map detail) {
        def ps = doris.prepareStatement('INSERT INTO agent_traces VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
        ps.setString(1, runId); ps.setInt(2, step++); ps.setTimestamp(3, new Timestamp(System.currentTimeMillis()))
        ps.setString(4, kind); ps.setString(5, tool); ps.setBoolean(6, ok); ps.setDouble(7, ms)
        if (promptTokens == null) ps.setNull(8, java.sql.Types.INTEGER) else ps.setInt(8, promptTokens)
        if (generatedTokens == null) ps.setNull(9, java.sql.Types.INTEGER) else ps.setInt(9, generatedTokens)
        ps.setString(10, JsonOutput.toJson(detail.findAll { k, v -> v != null }))
        ps.executeUpdate()
        ps.close()
    }

    void report() {
        println '\n=== the agent\'s own trace, analysed in Doris'
        def st = doris.createStatement()
        def rs = st.executeQuery("""SELECT kind, COALESCE(tool, '') AS tool, COUNT(*) AS calls, SUM(CASE WHEN ok THEN 0 ELSE 1 END) AS errors,
                                    ROUND(AVG(millis)) AS avg_ms, SUM(prompt_tokens) AS tokens_in, SUM(generated_tokens) AS tokens_out
                                    FROM agent_traces WHERE run_id = '$runId' GROUP BY kind, tool ORDER BY kind, tool""")
        println String.format('%-6s %-15s %5s %6s %8s %9s %10s', 'kind', 'tool', 'calls', 'errors', 'avg ms', 'tokens in', 'tokens out')
        while (rs.next()) println String.format('%-6s %-15s %5d %6d %8.0f %9s %10s', rs.getString(1), rs.getString(2), rs.getLong(3), rs.getLong(4),
                rs.getDouble(5), rs.getObject(6) ?: '', rs.getObject(7) ?: '')
        // the VARIANT column, queried by path: what SQL did the agent send?
        rs = st.executeQuery("""SELECT CAST(detail['args']['sql'] AS STRING) FROM agent_traces
                                WHERE run_id = '$runId' AND tool = 'query' ORDER BY step""")
        println '\nSQL the agent sent to Xolve (from the VARIANT column):'
        while (rs.next()) println "  ${rs.getString(1)}"
        st.close()
    }

    // ---- Doris in Docker and Xolve's MCP server

    static McpSyncClient mcp(String launcher, List<String> args) {
        def client = McpClient.sync(new StdioClientTransport(ServerParameters.builder(launcher).args(args + ['backend=cpu']).build(), McpJsonDefaults.mapper))
                .requestTimeout(Duration.ofSeconds(120)).build()
        client.initialize()
        client
    }

    static Connection startDoris() {
        docker('rm', '-f', DORIS)
        println "starting Apache Doris ($DORIS_IMAGE) in Docker, ports on 127.0.0.1"
        docker('run', '-d', '--name', DORIS, '-e', 'SKIP_CHECK_ULIMIT=true',
                '-p', '127.0.0.1:9030:9030', '-p', '127.0.0.1:8030:8030', '-p', '127.0.0.1:8040:8040', DORIS_IMAGE)
        Connection c = null
        for (int i = 0; i < 180 && c == null; i++) {
            try { c = DriverManager.getConnection('jdbc:mysql://localhost:9030/', 'root', '') } catch (Exception e) { Thread.sleep(2000) }
        }
        if (c == null) throw new IllegalStateException("Doris's FE didn't answer on localhost:9030 (docker logs $DORIS)")
        def st = c.createStatement()
        for (int i = 0; ; i++) {
            def rs = st.executeQuery('SHOW BACKENDS')
            boolean alive = false
            while (rs.next()) alive |= rs.getString('Alive') == 'true'
            if (alive) break
            if (i > 90) throw new IllegalStateException("no live Doris backend (docker logs $DORIS)")
            Thread.sleep(2000)
        }
        st.execute('CREATE DATABASE IF NOT EXISTS agent')
        st.close()
        c.catalog = 'agent'
        c
    }

    static void docker(String... args) {
        def p = new ProcessBuilder(['docker'] + args.toList()).redirectErrorStream(true).start()
        String out = p.inputStream.text
        if (p.waitFor() != 0 && args[0] != 'rm') throw new IllegalStateException("docker ${args.join(' ')} failed: $out")
    }
}
