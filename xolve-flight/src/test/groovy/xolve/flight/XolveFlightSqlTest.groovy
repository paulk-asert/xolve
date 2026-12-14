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

import org.apache.arrow.flight.FlightClient
import org.apache.arrow.flight.FlightInfo
import org.apache.arrow.flight.FlightRuntimeException
import org.apache.arrow.flight.Location
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.flight.sql.impl.FlightSql
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.arrow.vector.util.Text
import xolve.Query
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.XolveSql
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.ByteBuffer
import java.nio.file.Path

/** Xolve over Arrow Flight SQL, with Arrow's own Flight SQL client */
class XolveFlightSqlTest {
    @TempDir
    static Path dir
    static XolveFlightSqlServer server
    static RootAllocator allocator = new RootAllocator()
    static FlightSqlClient client

    @BeforeAll
    static void start() {
        SalesData.write(dir.resolve('sales'), 20_000, 2)
        Query.parquet(dir.resolve('sales')).filter('id < 5000').project(id: 'id', at: new xolve.expr.Cast(new xolve.expr.LongArith('+', new xolve.expr.LongArith('*', new xolve.expr.Cast(xolve.expr.Exprs.col('id'), 'long'), new xolve.expr.Lit(1_234_567_891L, 'long')), new xolve.expr.Lit(1_767_225_600_000_000L, 'long')), 'timestamp'), price: 'price')
                .write(dir.resolve('events.parquet'), new CpuBackend())
        server = XolveFlightSqlServer.start('localhost', 0, [sales: dir.resolve('sales').toString(), events: dir.resolve('events.parquet').toString()], 'cpu')
        client = new FlightSqlClient(FlightClient.builder(allocator, Location.forGrpcInsecure('localhost', server.port)).build())
    }

    @AfterAll
    static void stop() {
        client?.close()
        server?.close()
    }

    static List<List<Object>> read(FlightInfo info) {
        List<List<Object>> rows = []
        info.endpoints.each { e ->
            client.getStream(e.ticket).withCloseable { stream ->
                while (stream.next()) {
                    def root = stream.root
                    for (int r = 0; r < root.rowCount; r++) {
                        rows << root.fieldVectors.collect { v -> def o = v.getObject(r); o instanceof Text ? o.toString() : o }
                    }
                }
            }
        }
        rows
    }

    static List<List<Object>> direct(String sql) { new XolveSql().table('sales', dir.resolve('sales')).table('events', dir.resolve('events.parquet')).execute(sql, new CpuBackend()).rows }

    static List<List<Object>> sorted(List<List<Object>> rows) { rows.toSorted { a, b -> a.toString() <=> b.toString() } }

    @Test
    void statementsAndPreparedStatements() {
        ['SELECT region, SUM(price * qty) AS revenue, COUNT(*) AS n FROM sales WHERE qty IS NOT NULL GROUP BY region',
         'SELECT id, category, price FROM sales WHERE price > 199 AND qty > 15'].each { String sql ->
            def expected = sorted(direct(sql))
            assert expected.size() > 0
            assert sorted(read(client.execute(sql))).toString() == expected.toString(), sql
            client.prepare(sql).withCloseable { ps ->
                assert ps.resultSetSchema.fields*.name == client.execute(sql).schema.fields*.name
                assert sorted(read(ps.execute())).toString() == expected.toString(), "prepared: $sql"
            }
        }
    }

    @Test
    void tablesWithTheirSchemas() {
        def tables = read(client.getTables(null, null, null, null, true))
        assert tables*.get(2) == ['events', 'sales']
        tables.remove(0)
        assert tables[0][2] == 'sales' && tables[0][3] == 'TABLE'
        def schema = Schema.deserializeMessage(ByteBuffer.wrap((byte[]) tables[0][4]))
        assert schema.fields*.name == ['id', 'region', 'price', 'qty', 'tax', 'category', 'review']
        assert read(client.getTables(null, null, 'sal%', null, false))*.get(2) == ['sales']
        assert read(client.getTables(null, null, 'orders', null, false)).isEmpty()
        assert read(client.getTableTypes())*.get(0) == ['TABLE']
        assert read(client.getCatalogs())*.get(0) == ['xolve']
        assert tables[0][0] == 'xolve' && tables[0][1] == 'main'
        assert read(client.getTables('elsewhere', null, null, null, false)).isEmpty()
    }

    /** a raw column, ones worked out, and the rows of a GROUP BY */
    @Test
    void datesAndTimes() {
        ["SELECT id, at, CAST(at AS DATE) AS d, XOLVE_DATE_TRUNC('hour', at) AS h FROM events WHERE at < TIMESTAMP '2026-01-20 00:00:00'",
         "SELECT XOLVE_DATE_TRUNC('day', at) AS d, MAX(at) AS hi, COUNT(*) AS n FROM events GROUP BY XOLVE_DATE_TRUNC('day', at)",
         'SELECT CAST(at AS DATE) AS d, COUNT(*) AS n FROM events GROUP BY CAST(at AS DATE)'].each { String q ->
            String sql = q.replace('at ', '"at" ').replace('at)', '"at")').replace('at,', '"at",')
            def info = client.execute(sql)
            def days = info.schema.fields.withIndex().findAll { f, int i -> f.type instanceof org.apache.arrow.vector.types.pojo.ArrowType.Date }*.get(1)
            def got = read(info).collect { r -> r.withIndex().collect { v, int i -> i in days ? java.time.LocalDate.ofEpochDay(v as long) : v } }
            assert got && sorted(got) == sorted(direct(sql)), sql
        }
    }

    /** a client that sends microseconds, as ADBC does for a Python datetime, has them kept */
    @Test
    void parametersInTheClientsOwnUnit() {
        def at = direct('SELECT "at" FROM events WHERE id = 1234')[0][0] as java.time.LocalDateTime
        client.prepare('SELECT id FROM events WHERE "at" = ?').withCloseable { ps ->
            def v = new org.apache.arrow.vector.TimeStampMicroVector('p', allocator)
            v.setSafe(0, xolve.expr.TimeFn.micros(at))
            def root = new org.apache.arrow.vector.VectorSchemaRoot([v.field], [v], 1)
            root.rowCount = 1
            ps.setParameters(root)
            assert read(ps.execute()) == [[1234]]
        }
    }

    @Test
    void serverInfoAndRefusals() {
        def info = read(client.getSqlInfo(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_NAME, FlightSql.SqlInfo.FLIGHT_SQL_SERVER_READ_ONLY))
        assert info.size() == 2
        assert info.toString().contains('Xolve')
        try {
            client.execute("SELECT COUNT(*) FROM sales WHERE INITCAP(category) = 'Books'")
            assert false, 'a function of a string should be refused'
        } catch (FlightRuntimeException e) {
            assert e.message.contains("Xolve can't run this") && e.message.contains('INITCAP')
        }
    }

    /** a JDBC prepared statement with parameters, bound twice with new values (Arrow's Flight SQL JDBC driver) */
    @Test
    void jdbcPreparedStatementsTakeParameters() {
        Class.forName('org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver')
        java.sql.DriverManager.getConnection("jdbc:arrow-flight-sql://localhost:${server.port}/?useEncryption=false").withCloseable { c ->
            def ps = c.prepareStatement('SELECT region, COUNT(*) AS n FROM sales WHERE price > ? AND qty IS NOT NULL AND region <> ? GROUP BY region')
            assert ps.parameterMetaData.parameterCount == 2
            [[20f, 3], [150f, 5]].each { List<Object> p ->
                ps.setFloat(1, p[0] as float)
                ps.setInt(2, p[1] as int)
                List<List<Object>> rows = []
                def rs = ps.executeQuery()
                while (rs.next()) rows << [rs.getObject(1), rs.getObject(2)]
                assert rows && sorted(rows) == sorted(direct("SELECT region, COUNT(*) AS n FROM sales WHERE price > ${p[0]} AND qty IS NOT NULL AND region <> ${p[1]} GROUP BY region"))
            }
            ps.close()
            ps = c.prepareStatement('SELECT COUNT(*) AS n, MAX("at") AS hi FROM events WHERE "at" < ?')
            def until = java.time.LocalDateTime.of(2026, 1, 15, 10, 20, 30, 456_000_000)      // JDBC's driver sends milliseconds
            ps.setTimestamp(1, java.sql.Timestamp.valueOf(until), Calendar.getInstance(TimeZone.getDefault()))
            def rs = ps.executeQuery()
            assert rs.next()
            def want = direct("SELECT COUNT(*) AS n, MAX(\"at\") AS hi FROM events WHERE \"at\" < TIMESTAMP '2026-01-15 10:20:30.456'")[0]
            // getTimestamp(2) would shift it by the JVM's time zone: the driver's reading of a time without one
            assert want[0] == 1_010L && rs.getLong(1) == want[0] && rs.getObject(2, java.time.LocalDateTime) == want[1]
            ps.close()
        }
    }
}
