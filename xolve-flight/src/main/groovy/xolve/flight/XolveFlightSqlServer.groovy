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

import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.protobuf.Message
import groovy.transform.CompileStatic
import org.apache.arrow.flight.*
import org.apache.arrow.flight.sql.BasicFlightSqlProducer
import org.apache.arrow.flight.sql.FlightSqlProducer
import org.apache.arrow.flight.sql.SqlInfoBuilder
import org.apache.arrow.flight.sql.impl.FlightSql
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.VarBinaryVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.types.pojo.Schema

import java.nio.charset.StandardCharsets
import java.util.regex.Pattern

/**
 * Xolve as an Arrow Flight SQL service: the standard protocol SQL tools speak over Arrow Flight, so
 * that ADBC (Python, Go, C...), the Flight SQL JDBC driver, DBeaver and, through a SQLAlchemy dialect
 * over ADBC, Apache Superset can query Xolve. Statements and prepared statements run through Xolve's
 * SQL front end (the same engine as XolveFlightServer's); catalogs, schemas, tables (with their Arrow
 * schemas), table types and SQL info answer the metadata calls tools browse with. Read-only: no
 * updates, no bulk ingestion, no transactions.
 * <pre>
 *   XolveFlightSqlServer.start('0.0.0.0', 32010, [tx: '/data/transactions'])
 * </pre>
 */
@CompileStatic
class XolveFlightSqlServer extends BasicFlightSqlProducer implements AutoCloseable {
    final XolveFlightServer engine
    private final BufferAllocator allocator = new RootAllocator()
    private final SqlInfoBuilder info = new SqlInfoBuilder()
            .withFlightSqlServerName('Xolve')
            .withFlightSqlServerVersion('0.1.0-SNAPSHOT')
            .withFlightSqlServerArrowVersion('20.0.0')
            .withFlightSqlServerReadOnly(true)
            .withFlightSqlServerSql(true)
            .withFlightSqlServerSubstrait(false)
            .withFlightSqlServerTransaction(FlightSql.SqlSupportedTransaction.SQL_SUPPORTED_TRANSACTION_NONE)
            .withSqlIdentifierQuoteChar('"')
    private FlightServer server
    /** print each query run, with Xolve's plan for it ({@code log=true} from main) */
    boolean log = false

    XolveFlightSqlServer(Map<String, String> tables, String backend = 'auto') {
        this.engine = new XolveFlightServer(tables, backend)
    }

    static XolveFlightSqlServer start(String host, int port, Map<String, String> tables, String backend = 'auto') {
        def s = new XolveFlightSqlServer(tables, backend)
        s.server = FlightServer.builder(s.allocator, Location.forGrpcInsecure(host, port), s).build().start()
        s
    }

    int getPort() { server.port }

    /** endpoints without a location: "the server you asked", whatever name the client used to reach it */
    protected <T extends Message> List<FlightEndpoint> determineEndpoints(T request, FlightDescriptor descriptor, Schema schema) {
        [new FlightEndpoint(new Ticket(Any.pack(request).toByteArray()))]
    }

    private Schema schemaOf(String sql) { XolveFlightServer.schema(engine.planned(sql)) }

    // ---- statements: plan on GetFlightInfo (a query Xolve can't run fails here, with the reason), run on DoGet

    FlightInfo getFlightInfoStatement(FlightSql.CommandStatementQuery command, FlightProducer.CallContext context, FlightDescriptor descriptor) {
        Schema schema = schemaOf(command.query)
        def ticket = FlightSql.TicketStatementQuery.newBuilder().setStatementHandle(ByteString.copyFromUtf8(command.query)).build()
        new FlightInfo(schema, descriptor, [new FlightEndpoint(new Ticket(Any.pack(ticket).toByteArray()))], -1, -1)
    }

    SchemaResult getSchemaStatement(FlightSql.CommandStatementQuery command, FlightProducer.CallContext context, FlightDescriptor descriptor) {
        new SchemaResult(schemaOf(command.query))
    }

    void getStreamStatement(FlightSql.TicketStatementQuery ticket, FlightProducer.CallContext context, FlightProducer.ServerStreamListener listener) {
        run(ticket.statementHandle.toStringUtf8(), listener)
    }

    private void run(String sql, FlightProducer.ServerStreamListener listener) {
        long t = System.nanoTime()
        engine.stream(sql, listener)
        if (log) {
            String plan = engine.planned(sql).describe.collect { String l -> l.length() > 160 ? l.take(160) + ' ...' : l }.join('\n    ')
            printf '%s query (%.0f ms): %s%n    %s%n', java.time.LocalTime.now().withNano(0), (System.nanoTime() - t) / 1e6d,
                    sql.length() > 300 ? sql.take(300) + ' ...' : sql, plan
        }
    }

    // ---- prepared statements: the handle is the SQL. Parameters (?) are typed by Calcite's validator and
    // sent to the client as the parameter schema; their values arrive over DoPut, as an Arrow batch, and
    // are bound into the SQL as literals. The client gets a new handle (Flight SQL's stateless form):
    // the SQL as prepared, NUL, the SQL as bound, so the statement can be bound again with new values.
    // The bound SQL is also kept under the old handle, for clients that don't take the new one.

    private static final String BOUND = '\u0000'

    /** handle (the SQL as prepared) -> the SQL with its parameters' last values bound */
    private final Map<String, String> bound = new java.util.concurrent.ConcurrentHashMap<>()

    /** the SQL as prepared, from a handle in either form */
    private static String prepared(ByteString handle) {
        String h = handle.toStringUtf8()
        int i = h.indexOf(BOUND)
        i < 0 ? h : h.substring(0, i)
    }

    /** the SQL to run: as bound, from a handle in either form */
    private String resolve(ByteString handle) {
        String h = handle.toStringUtf8()
        int i = h.indexOf(BOUND)
        i >= 0 ? h.substring(i + 1) : bound.getOrDefault(h, h)
    }

    void createPreparedStatement(FlightSql.ActionCreatePreparedStatementRequest request, FlightProducer.CallContext context,
                                 FlightProducer.StreamListener<Result> listener) {
        try {
            def types = engine.parameterTypes(request.query)
            // the result's columns don't depend on the values: planned with a placeholder of each type
            Schema schema = schemaOf(types ? xolve.sql.XolveSql.bind(request.query, types.collect { placeholder(it) }) : request.query)
            def result = FlightSql.ActionCreatePreparedStatementResult.newBuilder()
                    .setPreparedStatementHandle(ByteString.copyFromUtf8(request.query))
                    .setDatasetSchema(ByteString.copyFrom(schema.serializeAsMessage()))
                    .setParameterSchema(ByteString.copyFrom(parameterSchema(types).serializeAsMessage()))
                    .build()
            listener.onNext(new Result(Any.pack(result).toByteArray()))
            listener.onCompleted()
        } catch (Exception e) {
            listener.onError(e)
        }
    }

    void closePreparedStatement(FlightSql.ActionClosePreparedStatementRequest request, FlightProducer.CallContext context,
                                FlightProducer.StreamListener<Result> listener) {
        bound.remove(prepared(request.preparedStatementHandle))
        listener.onCompleted()
    }

    /** a prepared statement's parameter values: the first row of the batch, bound into its SQL */
    Runnable acceptPutPreparedStatementQuery(FlightSql.CommandPreparedStatementQuery command, FlightProducer.CallContext context,
                                             FlightStream stream, FlightProducer.StreamListener<PutResult> ack) {
        return {
            try {
                String sql = prepared(command.preparedStatementHandle)
                List<Object> values = null
                while (stream.next()) {
                    def root = stream.root
                    if (values == null && root.rowCount > 0) {
                        values = root.fieldVectors.collect { org.apache.arrow.vector.FieldVector v ->
                            def o = v.getObject(0)
                            o instanceof org.apache.arrow.vector.util.Text ? o.toString()
                                    : o != null && v instanceof org.apache.arrow.vector.DateDayVector ? (Object) java.time.LocalDate.ofEpochDay(((Integer) o).longValue()) : o
                        }
                    }
                }
                String withValues = xolve.sql.XolveSql.bind(sql, values ?: [])
                bound[sql] = withValues
                def result = FlightSql.DoPutPreparedStatementResult.newBuilder()
                        .setPreparedStatementHandle(ByteString.copyFromUtf8(sql + BOUND + withValues)).build().toByteArray()
                def buf = allocator.buffer(result.length)
                buf.writeBytes(result)
                ack.onNext(PutResult.metadata(buf))
                buf.close()
                ack.onCompleted()
            } catch (Exception e) {
                ack.onError(CallStatus.INVALID_ARGUMENT.withDescription(e.message ?: e.toString()).toRuntimeException())
            }
        } as Runnable
    }

    private static Object placeholder(org.apache.calcite.sql.type.SqlTypeName t) {
        switch (t) {
            case org.apache.calcite.sql.type.SqlTypeName.CHAR: case org.apache.calcite.sql.type.SqlTypeName.VARCHAR: return ''
            case org.apache.calcite.sql.type.SqlTypeName.BOOLEAN: return false
            case org.apache.calcite.sql.type.SqlTypeName.DATE: return java.time.LocalDate.EPOCH
            case org.apache.calcite.sql.type.SqlTypeName.TIMESTAMP: return java.time.LocalDate.EPOCH.atStartOfDay()
            case org.apache.calcite.sql.type.SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE: return java.time.Instant.EPOCH
            default: return 0
        }
    }

    /** the parameters' Arrow types, from the SQL types Calcite inferred */
    private static Schema parameterSchema(List<org.apache.calcite.sql.type.SqlTypeName> types) {
        new Schema(types.withIndex().collect { org.apache.calcite.sql.type.SqlTypeName t, int i ->
            org.apache.arrow.vector.types.pojo.ArrowType arrow
            switch (t) {
                case org.apache.calcite.sql.type.SqlTypeName.INTEGER: case org.apache.calcite.sql.type.SqlTypeName.SMALLINT:
                case org.apache.calcite.sql.type.SqlTypeName.TINYINT:
                    arrow = new org.apache.arrow.vector.types.pojo.ArrowType.Int(32, true); break
                case org.apache.calcite.sql.type.SqlTypeName.BIGINT:
                    arrow = new org.apache.arrow.vector.types.pojo.ArrowType.Int(64, true); break
                case org.apache.calcite.sql.type.SqlTypeName.REAL: case org.apache.calcite.sql.type.SqlTypeName.FLOAT:
                    arrow = new org.apache.arrow.vector.types.pojo.ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE); break
                case org.apache.calcite.sql.type.SqlTypeName.DOUBLE: case org.apache.calcite.sql.type.SqlTypeName.DECIMAL:
                    arrow = new org.apache.arrow.vector.types.pojo.ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE); break
                case org.apache.calcite.sql.type.SqlTypeName.BOOLEAN:
                    arrow = org.apache.arrow.vector.types.pojo.ArrowType.Bool.INSTANCE; break
                case org.apache.calcite.sql.type.SqlTypeName.TIMESTAMP:
                    // in milliseconds: Arrow's JDBC driver (20.0.0) writes those whatever unit is asked for, so
                    // microseconds would come out a thousandth of what they should be. Other clients send their own unit
                    arrow = new org.apache.arrow.vector.types.pojo.ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.MILLISECOND, null); break
                case org.apache.calcite.sql.type.SqlTypeName.DATE:
                    arrow = XolveFlightServer.arrowType(t); break
                default:
                    arrow = org.apache.arrow.vector.types.pojo.ArrowType.Utf8.INSTANCE
            }
            new org.apache.arrow.vector.types.pojo.Field("param${i + 1}".toString(),
                    org.apache.arrow.vector.types.pojo.FieldType.nullable(arrow), null)
        })
    }

    FlightInfo getFlightInfoPreparedStatement(FlightSql.CommandPreparedStatementQuery command, FlightProducer.CallContext context,
                                              FlightDescriptor descriptor) {
        Schema schema = schemaOf(resolve(command.preparedStatementHandle))
        new FlightInfo(schema, descriptor, [new FlightEndpoint(new Ticket(Any.pack(command).toByteArray()))], -1, -1)
    }

    void getStreamPreparedStatement(FlightSql.CommandPreparedStatementQuery command, FlightProducer.CallContext context,
                                    FlightProducer.ServerStreamListener listener) {
        run(resolve(command.preparedStatementHandle), listener)
    }

    // ---- metadata

    void getStreamSqlInfo(FlightSql.CommandGetSqlInfo command, FlightProducer.CallContext context, FlightProducer.ServerStreamListener listener) {
        info.send(command.infoList, listener)
    }

    /**
     * One catalog, xolve, with one schema, main, holding the tables. SQL names the tables unqualified,
     * as in Xolve SQL; the catalog and schema are there for clients that list tables from the catalogs
     * down (ADBC's get_objects, and so SQLAlchemy and Superset), which find nothing without them.
     */
    static final String CATALOG = 'xolve', SCHEMA = 'main'

    void getStreamCatalogs(FlightProducer.CallContext context, FlightProducer.ServerStreamListener listener) {
        VectorSchemaRoot.create(FlightSqlProducer.Schemas.GET_CATALOGS_SCHEMA, allocator).withCloseable { root ->
            ((VarCharVector) root.getVector('catalog_name')).setSafe(0, CATALOG.getBytes(StandardCharsets.UTF_8))
            root.rowCount = 1
            listener.start(root)
            listener.putNext()
            listener.completed()
        }
    }

    void getStreamSchemas(FlightSql.CommandGetDbSchemas command, FlightProducer.CallContext context, FlightProducer.ServerStreamListener listener) {
        boolean match = (!command.hasCatalog() || command.catalog == CATALOG) &&
                (!command.hasDbSchemaFilterPattern() || like(command.dbSchemaFilterPattern).matcher(SCHEMA).matches())
        VectorSchemaRoot.create(FlightSqlProducer.Schemas.GET_SCHEMAS_SCHEMA, allocator).withCloseable { root ->
            if (match) {
                ((VarCharVector) root.getVector('catalog_name')).setSafe(0, CATALOG.getBytes(StandardCharsets.UTF_8))
                ((VarCharVector) root.getVector('db_schema_name')).setSafe(0, SCHEMA.getBytes(StandardCharsets.UTF_8))
            }
            root.rowCount = match ? 1 : 0
            listener.start(root)
            if (match) listener.putNext()
            listener.completed()
        }
    }

    void getStreamTableTypes(FlightProducer.CallContext context, FlightProducer.ServerStreamListener listener) {
        VectorSchemaRoot.create(FlightSqlProducer.Schemas.GET_TABLE_TYPES_SCHEMA, allocator).withCloseable { root ->
            ((VarCharVector) root.getVector('table_type')).setSafe(0, 'TABLE'.getBytes(StandardCharsets.UTF_8))
            root.rowCount = 1
            listener.start(root)
            listener.putNext()
            listener.completed()
        }
    }

    void getStreamTables(FlightSql.CommandGetTables command, FlightProducer.CallContext context, FlightProducer.ServerStreamListener listener) {
        Pattern names = command.hasTableNameFilterPattern() ? like(command.tableNameFilterPattern) : null
        boolean tablesWanted = command.tableTypesCount == 0 || command.tableTypesList.contains('TABLE')
        // the catalog and schema filters: there is one of each
        boolean scoped = (command.hasCatalog() && command.catalog != CATALOG) ||
                (command.hasDbSchemaFilterPattern() && !like(command.dbSchemaFilterPattern).matcher(SCHEMA).matches())
        List<String> matching = tablesWanted && !scoped ? engine.tables.keySet().findAll { names == null || names.matcher(it).matches() }.sort() : []
        def schema = command.includeSchema ? FlightSqlProducer.Schemas.GET_TABLES_SCHEMA : FlightSqlProducer.Schemas.GET_TABLES_SCHEMA_NO_SCHEMA
        VectorSchemaRoot.create(schema, allocator).withCloseable { root ->
            root.allocateNew()
            matching.eachWithIndex { String table, int i ->
                ((VarCharVector) root.getVector('catalog_name')).setSafe(i, CATALOG.getBytes(StandardCharsets.UTF_8))
                ((VarCharVector) root.getVector('db_schema_name')).setSafe(i, SCHEMA.getBytes(StandardCharsets.UTF_8))
                ((VarCharVector) root.getVector('table_name')).setSafe(i, table.getBytes(StandardCharsets.UTF_8))
                ((VarCharVector) root.getVector('table_type')).setSafe(i, 'TABLE'.getBytes(StandardCharsets.UTF_8))
                if (command.includeSchema) {
                    ((VarBinaryVector) root.getVector('table_schema')).setSafe(i, schemaOf("SELECT * FROM \"$table\"".toString()).serializeAsMessage())
                }
            }
            root.rowCount = matching.size()
            listener.start(root)
            listener.putNext()
            listener.completed()
        }
    }

    /** a SQL LIKE pattern (% and _) as a regular expression */
    static Pattern like(String pattern) {
        StringBuilder re = new StringBuilder()
        for (char c : pattern.toCharArray()) {
            if (c == ('%' as char)) re.append('.*')
            else if (c == ('_' as char)) re.append('.')
            else re.append(Pattern.quote(String.valueOf(c)))
        }
        Pattern.compile(re.toString(), Pattern.CASE_INSENSITIVE)
    }

    void close() {
        server?.shutdown()
        server?.awaitTermination()
        server?.close()
        engine.close()
        allocator.close()
    }

    /** Usage: XolveFlightSqlServer [host=0.0.0.0] [port=32010] name=path [name=path...] [backend=cpu|gpu|auto] */
    static void main(String[] args) {
        String host = '0.0.0.0'
        int port = 32010
        String backend = 'auto'
        boolean log = true
        Map<String, String> tables = [:]
        args.each { String a ->
            def kv = a.split('=', 2)
            switch (kv[0]) {
                case 'log': log = kv[1] == 'true'; break
                case 'host': host = kv[1]; break
                case 'port': port = kv[1] as int; break
                case 'backend': backend = kv[1]; break
                case 'cache': xolve.io.TableCache.enable(kv[1]); break   // decoded chunks kept between queries (dashboards)
                default: tables[kv[0]] = kv[1]
            }
        }
        def s = start(host, port, tables, backend)
        s.log = log
        println "Xolve Flight SQL service at grpc://$host:${s.port}: tables ${tables.keySet()}, backend $backend"
        Thread.currentThread().join()
    }
}
