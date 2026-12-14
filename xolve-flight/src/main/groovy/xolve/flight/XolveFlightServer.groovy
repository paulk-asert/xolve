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

import groovy.transform.CompileStatic
import org.apache.arrow.flight.Action
import org.apache.arrow.flight.ActionType
import org.apache.arrow.flight.CallStatus
import org.apache.arrow.flight.Criteria
import org.apache.arrow.flight.FlightDescriptor
import org.apache.arrow.flight.FlightEndpoint
import org.apache.arrow.flight.FlightInfo
import org.apache.arrow.flight.FlightProducer
import org.apache.arrow.flight.FlightServer
import org.apache.arrow.flight.Location
import org.apache.arrow.flight.NoOpFlightProducer
import org.apache.arrow.flight.Result
import org.apache.arrow.flight.Ticket
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.DateDayVector
import org.apache.arrow.vector.TimeStampMicroVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.calcite.sql.type.SqlTypeName
import xolve.Query
import xolve.memory.Compaction
import xolve.memory.DeviceBatch
import xolve.ops.Operator
import xolve.sql.RexToXolve
import xolve.sql.XolveSql

import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.util.function.Consumer

/**
 * Xolve as an Arrow Flight service: a client sends SQL as the flight's command and reads the
 * result as Arrow record batches. Any Flight client works: pyarrow.flight from Python, Java, Go,
 * Rust, ADBC...
 * <ul>
 *   <li>{@code GetFlightInfo(command = SQL)}: plans the query (Xolve's Calcite front end) and returns
 *   its Arrow schema, with the SQL as the ticket. A query Xolve can't run fails here, with the reason</li>
 *   <li>{@code DoGet(ticket)}: runs it. Rows that come straight out of the kernels are compacted
 *   column by column on Arrow memory into the outgoing batch (no rows built); what follows a GROUP BY
 *   (a few rows) is written row by row</li>
 *   <li>{@code ListFlights}: the tables; {@code DoAction("explain", SQL)}: Calcite's and Xolve's plans, and where each part runs (as {@code EXPLAIN} gives in rows)</li>
 * </ul>
 * <pre>
 *   XolveFlightServer.start(8815, [sales: '/data/sales'])
 * </pre>
 */
@CompileStatic
class XolveFlightServer extends NoOpFlightProducer implements AutoCloseable {
    static final int BATCH = 65536

    final Map<String, String> tables
    final String backend
    private final BufferAllocator allocator = new RootAllocator()
    private FlightServer server
    private Location location

    XolveFlightServer(Map<String, String> tables, String backend = 'auto') {
        this.tables = tables
        this.backend = backend
    }

    /** starts serving on the port (0: any free port); returns the server */
    static XolveFlightServer start(int port, Map<String, String> tables, String backend = 'auto') {
        def s = new XolveFlightServer(tables, backend)
        s.location = Location.forGrpcInsecure('localhost', port)
        s.server = FlightServer.builder(s.allocator, s.location, s).build().start()
        s.location = Location.forGrpcInsecure('localhost', s.server.port)
        s
    }

    int getPort() { server.port }

    Location getLocation() { location }

    private XolveSql engine() {
        def sql = new XolveSql()
        tables.each { String name, String path -> sql.table(name, xolve.io.XolvePaths.of(path)) }
        sql
    }

    private static String sqlOf(byte[] bytes) { new String(bytes, StandardCharsets.UTF_8) }

    // ---- Flight

    FlightInfo getFlightInfo(FlightProducer.CallContext context, FlightDescriptor descriptor) {
        // descriptor.command would be isCommand(): ask for the bytes explicitly
        if (!descriptor.isCommand()) throw CallStatus.INVALID_ARGUMENT.withDescription('send SQL as the command').toRuntimeException()
        byte[] command = descriptor.getCommand()
        def plan = planned(sqlOf(command))
        new FlightInfo(schema(plan), descriptor, [new FlightEndpoint(new Ticket(command), location)], -1, -1)
    }

    void getStream(FlightProducer.CallContext context, Ticket ticket, FlightProducer.ServerStreamListener listener) {
        stream(sqlOf(ticket.bytes), listener)
    }

    /** runs a query and streams its result (as Arrow record batches) to a Flight listener */
    void stream(String sql, FlightProducer.ServerStreamListener listener) {
        XolveSql.Plan plan
        try {
            plan = planned(sql)
        } catch (RuntimeException e) {
            listener.error(e)
            return
        }
        Schema schema = schema(plan)
        VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)
        try {
            listener.start(root)
            if (plan.host.isEmpty() && plan.explained == null) columnar(plan, root, listener)
            else rows(plan, root, listener)
            listener.completed()
        } catch (Exception e) {
            listener.error(CallStatus.INTERNAL.withDescription(e.toString()).withCause(e).toRuntimeException())
        } finally {
            root.close()
        }
    }

    void listFlights(FlightProducer.CallContext context, Criteria criteria, FlightProducer.StreamListener<FlightInfo> listener) {
        tables.keySet().each { String name ->
            String sql = "SELECT * FROM \"$name\""
            def plan = planned(sql)
            byte[] command = sql.getBytes(StandardCharsets.UTF_8)
            listener.onNext(new FlightInfo(schema(plan), FlightDescriptor.command(command),
                    [new FlightEndpoint(new Ticket(command), location)], -1, -1))
        }
        listener.onCompleted()
    }

    void doAction(FlightProducer.CallContext context, Action action, FlightProducer.StreamListener<Result> listener) {
        if (action.type != 'explain') {
            listener.onError(CallStatus.UNIMPLEMENTED.withDescription("action ${action.type}").toRuntimeException())
            return
        }
        try {
            listener.onNext(new Result(planned(sqlOf(action.body)).explain(Query.backend(backend)).getBytes(StandardCharsets.UTF_8)))
            listener.onCompleted()
        } catch (RuntimeException e) {
            listener.onError(e)
        }
    }

    void listActions(FlightProducer.CallContext context, FlightProducer.StreamListener<ActionType> listener) {
        listener.onNext(new ActionType('explain', "SQL in, Calcite's plan and Xolve's out, with where each part runs and why"))
        listener.onCompleted()
    }

    /** a statement's parameter types (see XolveSql.parameterTypes), or a Flight error the client can read */
    List<org.apache.calcite.sql.type.SqlTypeName> parameterTypes(String sql) {
        try {
            engine().parameterTypes(sql)
        } catch (Exception e) {
            throw CallStatus.INVALID_ARGUMENT.withDescription(e.message ?: e.toString()).toRuntimeException()
        }
    }

    /** planned, or a Flight error the client can read */
    XolveSql.Plan planned(String sql) {
        try {
            engine().plan(sql)
        } catch (RexToXolve.Refused e) {
            throw CallStatus.INVALID_ARGUMENT.withDescription("Xolve can't run this: ${e.message}").toRuntimeException()
        } catch (Exception e) {
            throw CallStatus.INVALID_ARGUMENT.withDescription(e.message ?: e.toString()).toRuntimeException()
        }
    }

    // ---- results as Arrow

    /**
     * Calcite's types, except that Xolve's aggregates are computed in double: a SUM over REAL, which
     * Calcite types REAL, is declared DOUBLE rather than rounded to float on the way out.
     */
    static Schema schema(XolveSql.Plan plan) {
        new Schema((0..<plan.columns.size()).collect { int i ->
            SqlTypeName t = plan.aggregated && plan.types[i] == SqlTypeName.REAL ? SqlTypeName.DOUBLE : plan.types[i]
            new Field(plan.columns[i], FieldType.nullable(arrowType(t)), null)
        })
    }

    static ArrowType arrowType(SqlTypeName t) {
        switch (t) {
            case SqlTypeName.INTEGER:
            case SqlTypeName.SMALLINT:
            case SqlTypeName.TINYINT: return new ArrowType.Int(32, true)
            case SqlTypeName.BIGINT: return new ArrowType.Int(64, true)
            case SqlTypeName.REAL: return new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)
            case SqlTypeName.FLOAT:
            case SqlTypeName.DOUBLE:
            case SqlTypeName.DECIMAL: return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)
            case SqlTypeName.BOOLEAN: return ArrowType.Bool.INSTANCE
            case SqlTypeName.DATE: return new ArrowType.Date(org.apache.arrow.vector.types.DateUnit.DAY)
            case SqlTypeName.TIMESTAMP: return new ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.MICROSECOND, null)
            case SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case SqlTypeName.TIMESTAMP_TZ: return new ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.MICROSECOND, 'UTC')
            case SqlTypeName.CHAR:
            case SqlTypeName.VARCHAR: return ArrowType.Utf8.INSTANCE
        }
        throw new UnsupportedOperationException("SQL type $t over Flight")
    }

    /** straight from the kernels' batches: the selected rows of each column compacted on Arrow memory */
    private void columnar(XolveSql.Plan plan, VectorSchemaRoot root, FlightProducer.ServerStreamListener listener) {
        new RootAllocator().withCloseable { BufferAllocator queryAllocator ->
            Operator op = plan.query.build(Query.backend(backend), queryAllocator)
            try {
                DeviceBatch b
                int[] sel = new int[0]
                int capacity = 0
                while ((b = op.next()) != null) {
                    if (b.capacity > capacity) {
                        capacity = b.capacity
                        sel = new int[capacity]
                        root.fieldVectors.each { FieldVector v -> v.setInitialCapacity(capacity); v.allocateNew() }
                    }
                    int k = 0
                    for (int r = 0; r < b.rowCount; r++) if (b.isSelected(r)) sel[k++] = r
                    if (k == 0) continue
                    for (int c = 0; c < plan.fields.size(); c++) {
                        FieldVector src = b.vector(plan.fields[c]), dst = root.fieldVectors[c]
                        if (sameLayout(src, dst)) {
                            Compaction.compact(src, sel, k, dst)       // on raw memory
                        } else {
                            for (int i = 0; i < k; i++) {               // converting, value by value
                                def o = src.getObject(sel[i])
                                set(dst, i, o instanceof org.apache.arrow.vector.util.Text ? o.toString() : o)
                            }
                            dst.valueCount = k
                        }
                    }
                    root.rowCount = k
                    listener.putNext()
                }
            } finally {
                op.close()
            }
        }
    }

    /** compaction copies raw values: the same type, or a kernel's 0/1 int column into a boolean */
    private static boolean sameLayout(FieldVector src, FieldVector dst) {
        src.field.type == dst.field.type || (src instanceof IntVector && dst instanceof BitVector)
    }

    /** after a GROUP BY (or a sort): the few result rows, written in batches */
    private void rows(XolveSql.Plan plan, VectorSchemaRoot root, FlightProducer.ServerStreamListener listener) {
        List<Object[]> buffer = []
        Closure flush = { ->
            if (!buffer) return
            root.allocateNew()
            buffer.eachWithIndex { Object[] row, int r ->
                for (int c = 0; c < row.length; c++) set(root.fieldVectors[c], r, row[c])
            }
            root.rowCount = buffer.size()
            listener.putNext()
            buffer.clear()
        }
        XolveSql.run(plan, Query.backend(backend), { Object[] row ->
            buffer << row
            if (buffer.size() == BATCH) flush()
        } as Consumer<Object[]>)
        flush()
    }

    private static void set(FieldVector v, int r, Object value) {
        if (value == null) { v.setNull(r); return }
        switch (v) {
            case IntVector: ((IntVector) v).setSafe(r, ((Number) value).intValue()); break
            case BigIntVector: ((BigIntVector) v).setSafe(r, ((Number) value).longValue()); break
            case Float4Vector: ((Float4Vector) v).setSafe(r, ((Number) value).floatValue()); break
            case Float8Vector: ((Float8Vector) v).setSafe(r, ((Number) value).doubleValue()); break
            case DateDayVector:
                ((DateDayVector) v).setSafe(r, value instanceof java.time.LocalDate ? (int) ((java.time.LocalDate) value).toEpochDay() : ((Number) value).intValue()); break
            case TimeStampMicroVector:
                ((TimeStampMicroVector) v).setSafe(r, value instanceof java.time.LocalDateTime ? xolve.expr.TimeFn.micros((java.time.LocalDateTime) value) : ((Number) value).longValue()); break
            case org.apache.arrow.vector.TimeStampMicroTZVector:
                ((org.apache.arrow.vector.TimeStampMicroTZVector) v).setSafe(r, value instanceof java.time.OffsetDateTime ? xolve.expr.TimeFn.micros(((java.time.OffsetDateTime) value).toInstant()) : ((Number) value).longValue()); break
            case BitVector: ((BitVector) v).setSafe(r, ((Boolean) value) ? 1 : 0); break
            case VarCharVector: ((VarCharVector) v).setSafe(r, value.toString().getBytes(StandardCharsets.UTF_8)); break
            default: throw new IllegalStateException("can't write $value into $v")
        }
    }

    void close() {
        server?.shutdown()
        server?.awaitTermination()
        server?.close()
        allocator.close()
    }

    /** Usage: XolveFlightServer port name=path [name=path...] [backend=cpu|gpu|auto] */
    static void main(String[] args) {
        int port = args ? args[0] as int : 8815
        Map<String, String> tables = [:]
        String backend = 'auto'
        args.drop(1).each { String a ->
            def kv = a.split('=', 2)
            if (kv[0] == 'backend') backend = kv[1] else tables[kv[0]] = kv[1]
        }
        def server = start(port, tables, backend)
        println "Xolve Flight service at ${server.location.uri}: tables ${tables.keySet()}, backend $backend"
        Thread.currentThread().join()
    }
}
