package org.apache.xolve.mcp

import io.modelcontextprotocol.json.McpJsonDefaults
import io.modelcontextprotocol.server.McpServer
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification
import io.modelcontextprotocol.server.McpSyncServer
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider
import io.modelcontextprotocol.spec.McpSchema
import io.modelcontextprotocol.spec.McpSchema.CallToolResult
import io.modelcontextprotocol.spec.McpSchema.Tool
import io.modelcontextprotocol.spec.McpSchema.ToolAnnotations
import org.apache.calcite.jdbc.JavaTypeFactoryImpl
import org.apache.xolve.Query
import org.apache.xolve.exec.Backend
import org.apache.xolve.sql.RexToXolve
import org.apache.xolve.sql.XolveSql

import java.nio.file.Path
import java.util.function.Consumer

/**
 * Xolve as a Model Context Protocol server: an agent's tools over Xolve SQL, read-only.
 * <ul>
 *   <li>{@code list_tables}: the tables, with their columns, SQL types and row counts</li>
 *   <li>{@code explain}: Calcite's plan and the plan Xolve runs, or why it can't</li>
 *   <li>{@code query}: SQL in, rows out (at most {@code limit}), with the time, the backend and the plan</li>
 * </ul>
 * Xolve answers exactly as its SQL is typed, or refuses with the reason: a refusal is a tool error
 * whose text says what Xolve can't run, so the agent can rephrase rather than guess. Nothing is
 * approximated, and the server never writes.
 * <p>
 * Run over stdio, as an MCP client launches it: {@code xolve-mcp sales=/data/sales orders=/data/orders.parquet
 * [backend=auto|cpu|gpu] [maxRows=1000] [cache=2g]}; {@code cache} keeps decoded column chunks between
 * queries (TableCache), as an agent asks question after question of the same tables. stdout carries the protocol, so everything else goes to stderr.
 */
class XolveMcpServer {
    final XolveSql sql
    final Backend backend
    final int maxRows

    XolveMcpServer(Map<String, String> tables, String backendName = 'auto', int maxRows = 1000) {
        sql = new XolveSql()
        tables.each { String name, String path -> sql.table(name, org.apache.xolve.io.XolvePaths.of(path)) }
        backend = Query.backend(backendName)
        this.maxRows = maxRows
    }

    static final String INSTRUCTIONS = '''\
        Xolve runs SQL over Parquet (and other) tables, exactly as the SQL is typed, on the CPU or a GPU.
        Call list_tables first. Write standard SQL (Apache Calcite): identifiers as written, double quotes
        to quote them, string literals in single quotes, DATE '2026-01-31' for dates.
        If Xolve can't run a query exactly, the tool returns an error that starts "Xolve can't run this:"
        and says why (for example a function of a string, or integer arithmetic): rephrase the query
        within what it accepts, or say so; never present a refused query's numbers.
        Use explain to see the plan Xolve would run. Results are limited (see the limit argument):
        aggregate in SQL rather than fetching rows.
        A column of type REAL ARRAY is an embedding: search it with COSINE_SIMILARITY(col, ARRAY[...]),
        COSINE_DISTANCE, INNER_PRODUCT or L2_DISTANCE, then ORDER BY the score with a LIMIT.'''.stripIndent()

    /**
     * The instructions, and if models are registered ({@code server.sql.model(name, model)}, before
     * {@link #serve}), how to ask them for a judgment in SQL.
     */
    String instructions() {
        String out = INSTRUCTIONS
        def embedders = sql.models.findAll { k, v -> v instanceof org.apache.xolve.ai.TextEmbedder }.keySet()
        if (embedders) {
            out += '\n' + "EMBED('text' [, 'model']) is the vector of a text (models: ${embedders.join(', ')}), " +
                    "for searching by meaning: COSINE_SIMILARITY(col, EMBED('what you are looking for'))."
        }
        def judges = sql.models.findAll { k, v -> v instanceof org.apache.xolve.ai.SemanticModel || v instanceof org.apache.xolve.ai.SemanticClassifier }.keySet()
        if (!judges) return out
        out + '\n' + '''\
            For a judgment a column's values can't give, ask a model in SQL (models: %s; the first is the default):
            AI_FILTER(text_column, 'yes/no question' [, 'model']) in WHERE, ANDed with the other conditions, keeps
            the rows the model says yes to; AI_CLASSIFY(text_column, ARRAY['label', ...] [, 'question' [, 'model']])
            gives one of the labels, or NULL. Each model call is slow: filter with ordinary conditions as well, so
            the model sees few rows; a query that would make too many calls is refused.'''.stripIndent().formatted(judges.join(', '))
    }

    private static final ToolAnnotations READ_ONLY = ToolAnnotations.builder()
            .readOnlyHint(true).idempotentHint(true).destructiveHint(false).openWorldHint(false).build()

    List<SyncToolSpecification> tools() {
        [
            tool('list_tables', 'The tables Xolve can query: columns with their SQL types, and row counts',
                    [type: 'object', properties: [:]]) { Map args -> listTables() },
            tool('explain', "Calcite's plan for a SQL query and the plan Xolve runs, or why Xolve can't run it",
                    [type: 'object', properties: [sql: [type: 'string', description: 'the SQL query']], required: ['sql']]) { Map args ->
                explain((String) args.sql)
            },
            tool('query', 'Run a SQL query and return its rows (at most limit), with the time, the backend and the plan. ' +
                    "A query Xolve can't run exactly is an error that says why.",
                    [type: 'object', properties: [sql  : [type: 'string', description: 'the SQL query'],
                                                  limit: [type: 'integer', description: "rows to return (default 100, at most $maxRows)".toString()]],
                     required: ['sql']]) { Map args ->
                query((String) args.sql, args.limit == null ? 100 : ((Number) args.limit).intValue())
            },
        ]
    }

    private static SyncToolSpecification tool(String name, String description, Map<String, Object> schema, Closure<CallToolResult> handler) {
        def tool = Tool.builder().name(name).description(description).inputSchema(schema).annotations(READ_ONLY).build()
        SyncToolSpecification.builder().tool(tool).callHandler { exchange, McpSchema.CallToolRequest request ->
            long t = System.nanoTime()
            try {
                def r = handler(request.arguments() ?: [:])
                System.err.println String.format('%s (%.0f ms)%s', name, (System.nanoTime() - t) / 1e6d, request.arguments()?.sql ? ": ${request.arguments().sql}" : '')
                r
            } catch (RexToXolve.Refused e) {
                error("Xolve can't run this: ${e.message}")
            } catch (Throwable e) {
                System.err.println "$name failed: $e"
                // Calcite's parse and validation errors, unknown tables: the message is the agent's to read
                def cause = e
                while (cause.cause != null && cause.cause !== cause && !(cause instanceof RexToXolve.Refused)) cause = cause.cause
                cause instanceof RexToXolve.Refused ? error("Xolve can't run this: ${cause.message}") : error(e.message ?: e.toString())
            }
        }.build()
    }

    private static CallToolResult error(String text) {
        CallToolResult.builder().addTextContent(text).isError(true).build()
    }

    private static CallToolResult ok(String text, Map<String, Object> structured) {
        CallToolResult.builder().addTextContent(text).structuredContent(structured).isError(false).build()
    }

    CallToolResult listTables() {
        def types = new JavaTypeFactoryImpl()
        List<Map<String, Object>> tables = sql.tables.collect { String name, def t ->
            def rowType = t.getRowType(types)
            [name   : name,
             columns: rowType.fieldList.collect { [name: it.name, type: it.type.fullTypeString.replace(' NOT NULL', '')] + (it.type.nullable ? [nullable: true] : [:]) },
             rows   : t.rows,
             files  : t.files.size()] as Map<String, Object>
        }
        String text = tables.collect { Map t ->
            "${t.name} (${String.format('%,d', t.rows)} rows, ${t.files} file(s)): " +
                    ((List<Map>) t.columns).collect { "${it.name} ${it.type}${it.nullable ? '' : ' NOT NULL'}" }.join(', ')
        }.join('\n')
        ok(text ?: '(no tables)', [tables: tables])
    }

    CallToolResult explain(String query) {
        def plan = sql.plan(query)
        def text = plan.explain()
        ok(text, [plan: text, xolve: plan.describe])
    }

    CallToolResult query(String query, int limit) {
        limit = Math.max(0, Math.min(limit, maxRows))
        def plan = sql.plan(query)
        List<List<Object>> rows = []
        long count = 0
        long start = System.nanoTime()
        XolveSql.run(plan, backend, { Object[] r -> if (count++ < limit) rows << (r.collect { json(it) } as List<Object>) } as Consumer<Object[]>)
        double ms = (System.nanoTime() - start) / 1e6d
        def result = new XolveSql.SqlResult(columns: plan.columns, rows: rows)
        String text = rows ? result.table() : '(no rows)'
        if (count > rows.size()) text += "\n(${String.format('%,d', count)} rows; the first ${rows.size()} shown: aggregate in SQL, or raise limit)"
        text += String.format('%n%.1f ms on %s', ms, backend.name)
        ok(text, [columns: plan.columns, rows: rows, rowCount: count, truncated: count > rows.size(),
                  millis: Math.round(ms * 10) / 10d, backend: backend.name, plan: plan.describe])
    }

    /** a value as JSON can carry it: dates as ISO strings, NaN and infinities as strings */
    private static Object json(Object v) {
        if (v instanceof java.time.LocalDate) return v.toString()
        if ((v instanceof Double || v instanceof Float) && (Double.isNaN(((Number) v).doubleValue()) || Double.isInfinite(((Number) v).doubleValue()))) return v.toString()
        if (v instanceof byte[]) return Base64.encoder.encodeToString((byte[]) v)
        v
    }

    /** an MCP server over stdio: the protocol on {@code out}, the rest of the process's output on stderr */
    McpSyncServer serve(InputStream input, OutputStream out) {
        def transport = new StdioServerTransportProvider(McpJsonDefaults.mapper, input, out)
        McpServer.sync(transport)
                .serverInfo('xolve', '0.1')
                .instructions(instructions())
                .capabilities(McpSchema.ServerCapabilities.builder().tools(false).build())
                .tools(tools())
                .build()
    }

    static void main(String[] args) {
        def protocol = System.out
        System.out = System.err          // stdout is the protocol's: whatever else prints goes to stderr
        Map<String, String> tables = [:]
        String backend = 'auto'
        int maxRows = 1000
        args.each { String a ->
            def kv = a.split('=', 2)
            if (kv.length != 2) throw new IllegalArgumentException("expected name=path, backend=... or maxRows=..., got $a")
            switch (kv[0]) {
                case 'backend': backend = kv[1]; break
                case 'maxRows': maxRows = kv[1] as int; break
                case 'cache': org.apache.xolve.io.TableCache.enable(kv[1]); break   // decoded chunks kept between an agent's queries
                default: tables[kv[0]] = kv[1]
            }
        }
        def server = new XolveMcpServer(tables, backend, maxRows)
        server.serve(System.in, protocol)
        System.err.println "Xolve MCP server on stdio: tables ${tables.keySet()}, backend ${server.backend.name}"
        Thread.currentThread().join()
    }
}
