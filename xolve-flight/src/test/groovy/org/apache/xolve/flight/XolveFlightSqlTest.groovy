package org.apache.xolve.flight

import org.apache.arrow.flight.FlightClient
import org.apache.arrow.flight.FlightInfo
import org.apache.arrow.flight.FlightRuntimeException
import org.apache.arrow.flight.Location
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.flight.sql.impl.FlightSql
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.arrow.vector.util.Text
import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.io.SalesData
import org.apache.xolve.sql.XolveSql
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
        server = XolveFlightSqlServer.start('localhost', 0, [sales: dir.resolve('sales').toString()], 'cpu')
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

    static List<List<Object>> direct(String sql) { new XolveSql().table('sales', dir.resolve('sales')).execute(sql, new CpuBackend()).rows }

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
        assert tables.size() == 1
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

    @Test
    void serverInfoAndRefusals() {
        def info = read(client.getSqlInfo(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_NAME, FlightSql.SqlInfo.FLIGHT_SQL_SERVER_READ_ONLY))
        assert info.size() == 2
        assert info.toString().contains('Xolve')
        try {
            client.execute("SELECT COUNT(*) FROM sales WHERE UPPER(category) = 'BOOKS'")
            assert false, 'a function of a string should be refused'
        } catch (FlightRuntimeException e) {
            assert e.message.contains("Xolve can't run this") && e.message.contains('UPPER')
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
        }
    }
}
