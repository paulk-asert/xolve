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

    /** a moment goes as Arrow's timestamp at UTC, from a batch as it is and from rows worked out on the JVM */
    @Test
    void moments(@org.junit.jupiter.api.io.TempDir Path dir) {
        def file = dir.resolve('moments.parquet')
        def id = new xolve.expr.Cast(new xolve.expr.Col('id'), 'long'), whole = { long v -> new xolve.expr.Lit(v, 'long') }
        def at = new xolve.expr.LongArith('+', new xolve.expr.LongArith('*', id, whole(600_000_001L)), whole(1_772_953_200_000_000L))
        xolve.Query.parquet(XolveFlightTest.dir.resolve('sales')).filter('id < 20').project(id: 'id', at: new xolve.expr.Cast(at, 'instant')).write(file, new xolve.exec.CpuBackend())
        def moment = { int i -> java.time.Instant.parse('2026-03-08T07:00:00Z').plusNanos(i * 600_000_001_000L) }
        XolveFlightServer.start(0, [t: file.toString()], 'cpu').withCloseable { zoned ->
            new RootAllocator().withCloseable { a -> FlightClient.builder(a, zoned.location).build().withCloseable { client ->
                ['SELECT "at" FROM t', 'SELECT "at" FROM t ORDER BY id'].each { String q ->
                    def info = client.getInfo(FlightDescriptor.command(q.getBytes(StandardCharsets.UTF_8)))
                    client.getStream(info.endpoints[0].ticket).withCloseable { stream ->
                        assert stream.next() && stream.root.schema.fields[0].type.toString() == 'Timestamp(MICROSECOND, UTC)'
                        assert (0..<20).collect { stream.root.getVector('at').get(it) }.sort() == (0..<20).collect { xolve.expr.TimeFn.micros(moment(it)) }
                    }
                }
            } }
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
