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
import xolve.Query
import xolve.exec.Backend
import xolve.ossie.OssieException
import xolve.ossie.OssieModel
import xolve.ossie.XolveOssie
import xolve.sql.RexToXolve
import xolve.sql.XolveSql

import java.nio.file.Path
import java.util.function.Consumer

/**
 * Xolve as a Model Context Protocol server: an agent's tools over Xolve SQL, read-only.
 * <ul>
 *   <li>{@code list_tables}: the tables, with their columns, SQL types and row counts</li>
 *   <li>{@code explain}: Calcite's plan and the plan Xolve runs, or why it can't</li>
 *   <li>{@code query}: SQL in, rows out (at most {@code limit}), with the time, the backend and the plan</li>
 * </ul>
 * With Apache Ossie (incubating) semantic models, two more, so that an agent asks for a metric the organization has
 * defined, by name, rather than defining its own in SQL:
 * <ul>
 *   <li>{@code list_metrics}: the metrics and dimensions, with what the model says of each</li>
 *   <li>{@code query_metrics}: metrics by dimensions, with a filter; rejected as Ossie says, or answered</li>
 * </ul>
 * Xolve answers exactly as its SQL is typed, or refuses with the reason: a refusal is a tool error
 * whose text says what Xolve can't run, so the agent can rephrase rather than guess. Nothing is
 * approximated, and the server never writes.
 * <p>
 * Run over stdio, as an MCP client launches it: {@code xolve-mcp sales=/data/sales orders=/data/orders.parquet
 * [backend=auto|cpu|gpu] [maxRows=1000] [cache=2g] [model=/models/sales.ossie.yaml]}, the tables named as the
 * models' {@code source}s; {@code cache} keeps decoded column chunks between
 * queries (TableCache), as an agent asks question after question of the same tables. stdout carries the protocol, so everything else goes to stderr.
 */
class XolveMcpServer {
    final XolveSql sql
    final Backend backend
    final int maxRows
    /** Ossie models by name, over the same tables */
    final Map<String, XolveOssie> models = new LinkedHashMap<>()

    XolveMcpServer(Map<String, String> tables, String backendName = 'auto', int maxRows = 1000) {
        sql = new XolveSql()
        tables.each { String name, String path -> sql.table(name, xolve.io.XolvePaths.of(path)) }
        backend = Query.backend(backendName)
        this.maxRows = maxRows
    }

    /** an Apache Ossie model, whose metrics become tools */
    XolveMcpServer model(OssieModel model) {
        if (models.containsKey(model.name)) throw new IllegalArgumentException("two models named ${model.name}")
        def ossie = new XolveOssie(model, sql)
        ossie.backend = backend
        models[model.name] = ossie
        this
    }

    static final String INSTRUCTIONS = '''\
        Xolve runs SQL over Parquet (and other) tables, exactly as the SQL is typed, on the CPU or a GPU.
        Call list_tables first. Write standard SQL (Apache Calcite): identifiers as written, double quotes
        to quote them, string literals in single quotes, DATE '2026-01-31' for dates, CURRENT_DATE for today,
        TIMESTAMP '2026-01-31 10:30:00' for times (they have no time zone), and ts - INTERVAL '7' DAY.
        If Xolve can't run a query exactly, the tool returns an error that starts "Xolve can't run this:"
        and says why (for example a comparison of two strings, or whole numbers that could overflow): rephrase the query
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
        if (models) {
            out += '\n' + '''\
                This server has semantic models (Apache Ossie): metrics defined once for the whole organization.
                For a question about a business measure, call list_metrics first, and if a metric there
                matches by its name, description or synonyms, use query_metrics: don't work it out again in SQL, as your
                definition may differ. Follow the model's instructions. If no metric fits, say so before using SQL,
                and say that the number is your own calculation.'''.stripIndent()
        }
        def embedders = sql.models.findAll { k, v -> v instanceof xolve.ai.TextEmbedder }.keySet()
        if (embedders) {
            out += '\n' + "EMBED('text' [, 'model']) is the vector of a text (models: ${embedders.join(', ')}), " +
                    "for searching by meaning: COSINE_SIMILARITY(col, EMBED('what you are looking for'))."
        }
        def judges = sql.models.findAll { k, v -> v instanceof xolve.ai.SemanticModel || v instanceof xolve.ai.SemanticClassifier }.keySet()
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
            tool('explain', "Calcite's plan for a SQL query and the plan Xolve runs, where each part of it runs (the GPU, the CPU) and why, or why Xolve can't run it. The query isn't run",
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
        ] + (models ? metricTools() : [])
    }

    private List<SyncToolSpecification> metricTools() {
        def which = models.size() < 2 ? [:] : [model: [type: 'string', enum: models.keySet().toList(), description: 'the semantic model']]
        def names = { String what -> [type: 'array', items: [type: 'string'], description: what] }
        [
            tool('list_metrics', 'The metrics defined for the organization and the dimensions to group or filter them by, with their meanings, ' +
                    'synonyms and instructions. Call this before query_metrics, and before working out a business measure in SQL.',
                    [type: 'object', properties: which] + (which ? [required: ['model']] : [:])) { Map args -> listMetrics(pick(args)) },
            tool('query_metrics', 'The value of one or more metrics, for each value of the dimensions (or in all, with none). Names as list_metrics gives them. ' +
                    'Rows are ordered by the first metric, largest first. A question that is wrong or can\'t be answered is an error that says why.',
                    [type: 'object', properties: which + [
                            metrics   : names('metrics, such as orders.total_revenue'),
                            dimensions: names('fields to group by, such as customers.region; each metric must reach their datasets'),
                            filters   : names("at most one condition on the fields of one dataset, such as customers.region = 'EAST' AND customers.age > 30. A value that is missing is NULL: test for it with IS NULL or IS NOT NULL, not with = 'None' or = ''"),
                            limit     : [type: 'integer', description: "rows to return (default 100, at most $maxRows)".toString()]],
                     required: (which ? ['model'] : []) + ['metrics']]) { Map args ->
                queryMetrics(pick(args), args.findAll { it.key != 'limit' && it.key != 'model' }, args.limit == null ? 100 : ((Number) args.limit).intValue())
            },
        ]
    }

    private XolveOssie pick(Map args) {
        if (models.size() == 1 && !args.model) return models.values()[0]
        def m = models[args.model as String]
        if (m == null) throw new IllegalArgumentException("no model '${args.model}'; there are ${models.keySet().join(', ')}")
        m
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
            } catch (OssieException e) {
                error(e.code == OssieException.DECLINED ? "Xolve can't run this: ${e.message - "$e.code: "}" : e.message)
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
        def text = plan.explain(backend)
        ok(text, [plan: text, xolve: (plan.explained ?: plan).describe])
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

    CallToolResult listMetrics(XolveOssie ossie) {
        def all = ossie.describe()
        def line = { Map<String, Object> m ->
            def context = m.ai_context instanceof Map ? (Map) m.ai_context : m.ai_context ? [instructions: m.ai_context] : [:]
            String s = "  $m.name${m.datatype ? " ($m.datatype)" : ''}"
            s += [m.display_name, m.description, context.instructions].findAll().collect { ": $it" }.join('')
            if (context.synonyms) s += "; also called ${context.synonyms.join(', ')}"
            if (m.desired_direction) s += "; ${((String) m.desired_direction).replace('_', ' ')}"
            if (m.reaches) s += "; by fields of ${m.reaches.join(', ')}"
            if (m.unavailable) s += "; NOT AVAILABLE HERE: $m.unavailable"
            s
        }
        def context = all.ai_context instanceof Map ? ((Map) all.ai_context).instructions : all.ai_context
        ok((["model $all.model${all.description ? ": $all.description" : ''}".toString()] + (context ? ["instructions: $context".toString()] : []) +
                ['metrics:'] + all.metrics.collect(line) + ['dimensions:'] + all.dimensions.collect(line)).join('\n'), all)
    }

    CallToolResult queryMetrics(XolveOssie ossie, Map<String, Object> question, int limit) {
        limit = Math.max(0, Math.min(limit, maxRows))
        long start = System.nanoTime()
        def answer = ossie.query(question)
        double ms = (System.nanoTime() - start) / 1e6d
        // the specification leaves the order open: the largest first, so that a limit gives the top ones
        int first = (question.dimensions ?: []).size()
        def sorted = answer.rows.sort(false) { List a, List b ->
            def x = first < answer.columns.size() ? a[first] : null, y = first < answer.columns.size() ? b[first] : null
            x == null || y == null ? (x == null ? 1 : 0) <=> (y == null ? 1 : 0) : y <=> x
        }
        def rows = sorted.take(limit).collect { r -> r.collect { json(it) } }
        String text = rows ? new XolveSql.SqlResult(columns: answer.columns, rows: rows).table() : '(no rows)'
        if (sorted.size() > rows.size()) text += "\n(${String.format('%,d', sorted.size())} rows; the first ${rows.size()}${question.metrics ? " by ${answer.columns[first]}" : ''} shown)"
        text += String.format('%n%.1f ms on %s', ms, backend.name)
        ok(text, [model: ossie.model.name, columns: answer.columns, rows: rows, rowCount: sorted.size(), truncated: sorted.size() > rows.size(),
                  millis: Math.round(ms * 10) / 10d, backend: backend.name, sql: answer.lowering])
    }

    /** a value as JSON can carry it: dates and times as ISO strings, NaN and infinities as strings */
    private static Object json(Object v) {
        if (v instanceof java.time.LocalDate) return v.toString()
        if (v instanceof java.time.LocalDateTime) return ((java.time.LocalDateTime) v).format(java.time.format.DateTimeFormatter.ISO_LOCAL_DATE_TIME)
        if (v instanceof java.time.OffsetDateTime) return ((java.time.OffsetDateTime) v).format(java.time.format.DateTimeFormatter.ISO_OFFSET_DATE_TIME)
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
        List<String> models = []
        String backend = 'auto'
        int maxRows = 1000
        args.each { String a ->
            def kv = a.split('=', 2)
            if (kv.length != 2) throw new IllegalArgumentException("expected name=path, backend=... or maxRows=..., got $a")
            switch (kv[0]) {
                case 'backend': backend = kv[1]; break
                case 'maxRows': maxRows = kv[1] as int; break
                case 'cache': xolve.io.TableCache.enable(kv[1]); break   // decoded chunks kept between an agent's queries
                case 'model': models << kv[1]; break
                default: tables[kv[0]] = kv[1]
            }
        }
        def server = new XolveMcpServer(tables, backend, maxRows)
        models.each { server.model(OssieModel.load(Path.of(it))) }
        server.serve(System.in, protocol)
        System.err.println "Xolve MCP server on stdio: tables ${tables.keySet()},${server.models ? " models ${server.models.keySet()}," : ''} backend ${server.backend.name}"
        Thread.currentThread().join()
    }
}
