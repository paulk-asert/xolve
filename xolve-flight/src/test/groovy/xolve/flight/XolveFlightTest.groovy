package xolve.flight

import org.apache.arrow.flight.Action
import org.apache.arrow.flight.Criteria
import org.apache.arrow.flight.FlightClient
import org.apache.arrow.flight.FlightDescriptor
import org.apache.arrow.flight.FlightRuntimeException
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.util.Text
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.XolveSql
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.charset.StandardCharsets
import java.nio.file.Path

/** Results over Flight against the same SQL run directly; both the columnar and the row path. */
class XolveFlightTest {
    @TempDir
    static Path dir
    static XolveFlightServer server
    static FlightClient client
    static RootAllocator allocator = new RootAllocator()

    @BeforeAll
    static void start() {
        SalesData.write(dir.resolve('sales'), 40_000, 2)
        server = XolveFlightServer.start(0, [sales: dir.resolve('sales').toString()], 'cpu')
        client = FlightClient.builder(allocator, server.location).build()
    }

    @AfterAll
    static void stop() {
        client?.close()
        server?.close()
        allocator.close()
    }

    static List<List<Object>> fetch(String sql) {
        def info = client.getInfo(FlightDescriptor.command(sql.getBytes(StandardCharsets.UTF_8)))
        List<List<Object>> rows = []
        client.getStream(info.endpoints[0].ticket).withCloseable { stream ->
            while (stream.next()) {
                def root = stream.root
                for (int r = 0; r < root.rowCount; r++) {
                    rows << root.fieldVectors.collect { v -> def o = v.getObject(r); o instanceof Text ? o.toString() : o }
                }
            }
        }
        rows
    }

    static final List<String> QUERIES = [
        // columnar path: kernels' batches compacted straight into Flight batches
        'SELECT id, category, price * qty AS revenue, qty > 10 AS big, review FROM sales WHERE price > 150',
        'SELECT id, qty FROM sales WHERE qty IS NULL AND price < 30',
        'SELECT id FROM sales WHERE price > 1000000',
        // row path: after a GROUP BY, HAVING, ORDER BY
        'SELECT region, SUM(price * qty) AS revenue, COUNT(*) AS n, AVG(price) AS p FROM sales GROUP BY region',
        'SELECT category, COUNT(*) AS n FROM sales WHERE tax > 0 GROUP BY category HAVING COUNT(*) > 10 ORDER BY n DESC LIMIT 3',
    ]

    @Test
    void flightResultsMatchXolveDirectly() {
        def direct = new XolveSql().table('sales', dir.resolve('sales'))
        QUERIES.each { String sql ->
            def expected = direct.execute(sql, new CpuBackend()).rows
            def actual = fetch(sql)
            boolean ordered = sql.contains('ORDER BY')
            def key = { List r -> r.toString() }
            def a = ordered ? actual : actual.toSorted(key), e = ordered ? expected : expected.toSorted(key)
            assert a == e, "$sql\n  Flight ${a.take(3)} ${a ? a[0]*.class*.simpleName : ''}\n  direct ${e.take(3)} ${e ? e[0]*.class*.simpleName : ''}"
        }
    }

    @Test
    void refusalsExplainAndTables() {
        try {
            fetch("SELECT COUNT(*) FROM sales WHERE INITCAP(category) = 'Books'")
            assert false, 'not refused'
        } catch (FlightRuntimeException e) {
            assert e.message.contains("Xolve can't run this") && e.message.contains('INITCAP')
        }
        def explain = client.doAction(new Action('explain', 'SELECT region, COUNT(*) FROM sales GROUP BY region'.getBytes(StandardCharsets.UTF_8)))
        String text = new String(explain.next().body, StandardCharsets.UTF_8)
        assert text.contains('LogicalAggregate') && text.contains('group by') && text.contains('Runs on ')
        // and as a statement, for a client that only knows SQL
        def info = client.getInfo(FlightDescriptor.command('EXPLAIN SELECT region FROM sales WHERE price > 20'.getBytes(StandardCharsets.UTF_8)))
        client.getStream(info.endpoints[0].ticket).withCloseable { stream ->
            assert stream.next() && stream.root.schema.fields*.name == ['PLAN']
            assert (0..<stream.root.rowCount).collect { stream.root.getVector('PLAN').getObject(it).toString() }.any { it.contains('FilterProject[filter (price > 20.0)') }
        }
        def tables = client.listFlights(Criteria.ALL).collect()
        assert tables.size() == 1 && tables[0].schema.fields*.name.contains('price')
    }
}
