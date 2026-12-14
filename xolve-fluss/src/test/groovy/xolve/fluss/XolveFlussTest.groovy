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
package xolve.fluss

import org.apache.fluss.client.Connection
import org.apache.fluss.client.ConnectionFactory
import org.apache.fluss.metadata.Schema
import org.apache.fluss.metadata.TableDescriptor
import org.apache.fluss.metadata.TablePath
import org.apache.fluss.server.testutils.FlussClusterExtension
import org.apache.fluss.row.GenericRow
import org.apache.fluss.row.TimestampNtz
import org.apache.fluss.types.DataTypes
import xolve.exec.CpuBackend
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.RegisterExtension

import java.time.LocalDateTime
import java.time.temporal.ChronoUnit

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum
import static org.junit.jupiter.api.Assertions.assertThrows

/** Xolve over Fluss log tables, against Fluss's own row scanner, on an in-process Fluss cluster. */
class XolveFlussTest {
    @RegisterExtension
    static final FlussClusterExtension FLUSS = FlussClusterExtension.builder().setNumOfTabletServers(1).build()

    static Connection connection

    @BeforeAll
    static void connect() { connection = ConnectionFactory.createConnection(FLUSS.clientConfig) }

    /** the extension drops every database after each test, so each test creates what it reads */
    static TablePath sales() { FlussSales.create(connection, 'sales', 50_000) }

    @AfterAll
    static void close() { connection?.close() }

    static void close(double a, double b) { assert Math.abs(a - b) <= 1e-6 * Math.max(1d, Math.abs(b)), "$a vs $b" }

    @Test
    void everyRowAsFlussReadsIt() {
        def sales = sales()
        def fluss = new XolveFluss(connection, sales)
        assert fluss.skipped() == []
        def expected = FlussSales.rows(connection, sales).sort { it.id }
        assert expected.size() == 50_000
        // in 64K-row batches (all in one) and 1,000-row batches (Fluss's batches split across them)
        [65536, 1000].each { int batchSize ->
            def scan = fluss.scan(batchSize)
            def rows = xolve.Query.from(scan).execute(new CpuBackend()).rows.sort { it.id }
            assert rows.size() == 50_000
            if (batchSize == 1000) assert scan.stats.batches == 50
            rows.eachWithIndex { Map r, int i ->
                def e = expected[i]
                assert r.id == e.id && r.region == e.region && r.price == e.price && r.qty == e.qty && r.lat == e.lat && r.category == e.category && r.placed == e.placed, "$r vs $e"
            }
        }
    }

    @Test
    void aGroupByAgreesWithFluss() {
        def sales = sales()
        def result = new XolveFluss(connection, sales).query()
                .filter('price > 20 && qty != null')
                .aggregate(['region'], count(), sum('price'))
                .execute(new CpuBackend()).rows.sort { it.region }
        def expected = FlussSales.rows(connection, sales).findAll { (float) it.price > 20f && it.qty != null }.groupBy { it.region }.sort()
        assert result*.region == expected.keySet().toList()
        result.each { r ->
            assert r.count == expected[r.region].size()
            close(r.sum_price as double, expected[r.region].sum { it.price as double } as double)
        }
    }

    /** a TIMESTAMP's digits decide the unit Fluss keeps it in: seconds, milliseconds, microseconds or nanoseconds */
    @Test
    void datesAndTimestampsInEveryUnit() {
        def path = TablePath.of(FlussSales.DATABASE, 'events')
        connection.admin.createDatabase(FlussSales.DATABASE, org.apache.fluss.metadata.DatabaseDescriptor.EMPTY, true).get()
        def schema = Schema.newBuilder().column('id', DataTypes.INT()).column('big', DataTypes.BIGINT()).column('d', DataTypes.DATE())
        [0, 3, 6, 9].each { schema.column("t$it", DataTypes.TIMESTAMP(it)) }
        schema.column('zoned', DataTypes.TIMESTAMP_LTZ(6))
        connection.admin.createTable(path, TableDescriptor.builder().schema(schema.build()).distributedBy(2).build(), false).get()
        FlussSales.awaitLeaders(connection, path, 2)
        def start = LocalDateTime.of(1960, 1, 30, 21, 17, 3)
        def row = { int i ->
            def t = start.plus(i * 987_654_321_987L, ChronoUnit.MICROS)
            [id: i, big: i % 7 == 1 ? null : 9_000_000_000L * i, d: i % 5 == 2 ? null : t.toLocalDate(), t0: i % 11 == 3 ? null : t.truncatedTo(ChronoUnit.SECONDS),
             t3: i % 11 == 4 ? null : t.truncatedTo(ChronoUnit.MILLIS), t6: i % 11 == 5 ? null : t, t9: i % 11 == 6 ? null : t]
        }
        def append = { int from, int to, int nanos = 0 ->
            connection.getTable(path).withCloseable { table ->
                def writer = table.newAppend().createWriter()
                (from..<to).each { int i ->
                    def r = row(i)
                    def time = { LocalDateTime t -> t == null ? null : TimestampNtz.fromLocalDateTime(t) }
                    writer.append(GenericRow.of(r.id, r.big, r.d == null ? null : (int) r.d.toEpochDay(), time(r.t0), time(r.t3), time(r.t6), time(r.t9?.plusNanos(nanos)), null))
                }
                writer.flush()
            }
        }
        append(0, 3_000)
        def fluss = new XolveFluss(connection, path)
        assert fluss.skipped() == ['zoned TIMESTAMP_LTZ(6)']
        def expected = (0..<3_000).collect { row(it) }
        [65536, 1000].each { int batchSize ->
            assert xolve.Query.from(fluss.scan(batchSize)).execute(new CpuBackend()).rows.sort { it.id } == expected
        }
        def late = fluss.query().filter("t6 >= timestamp('1990-01-01 00:00:00') && year(d) < 2000").aggregate([], count()).execute(new CpuBackend()).rows[0].count
        assert late == expected.count { it.t6 != null && it.t6.year >= 1990 && it.d != null && it.d.year < 2000 } && late > 0
        append(3_000, 3_001, 1)                                    // a nanosecond more than Xolve can hold
        def e = assertThrows(UnsupportedOperationException) { fluss.query().aggregate([], count('t9', 'n')).execute(new CpuBackend()) }
        assert e.message.contains("Column 't9'")
    }

    @Test
    void aQueryReadsTheSnapshotAtItsStart() {
        def path = FlussSales.create(connection, 'growing', 1_000, 2)
        def fluss = new XolveFluss(connection, path)
        def scan = fluss.scan()                                    // offsets taken now
        FlussSales.append(connection, path, 1_000, 500)            // appended after: not read by this scan
        def n = xolve.Query.from(scan).aggregate([], count()).execute(new CpuBackend()).rows[0].count
        assert n == 1_000
        assert fluss.query().aggregate([], count()).execute(new CpuBackend()).rows[0].count == 1_500
    }

    @Test
    void refusesWhatItCantRead() {
        def admin = connection.admin
        admin.createDatabase(FlussSales.DATABASE, org.apache.fluss.metadata.DatabaseDescriptor.EMPTY, true).get()
        def pk = TablePath.of(FlussSales.DATABASE, 'accounts')
        admin.createTable(pk, TableDescriptor.builder().schema(Schema.newBuilder()
                .column('id', DataTypes.INT()).column('balance', DataTypes.DOUBLE()).primaryKey('id').build()).distributedBy(1).build(), true).get()
        def e = assertThrows(UnsupportedOperationException) { new XolveFluss(connection, pk) }
        assert e.message.contains('primary key')

        def indexed = TablePath.of(FlussSales.DATABASE, 'indexed')
        admin.createTable(indexed, TableDescriptor.builder().schema(Schema.newBuilder()
                .column('id', DataTypes.INT()).build()).distributedBy(1).logFormat(org.apache.fluss.metadata.LogFormat.INDEXED).build(), true).get()
        e = assertThrows(UnsupportedOperationException) { new XolveFluss(connection, indexed) }
        assert e.message.contains('INDEXED, not ARROW')
    }

    @Test
    void anEmptyTableHasNoRows() {
        def path = FlussSales.create(connection, 'empty', 0, 2)
        assert new XolveFluss(connection, path).query().aggregate([], count()).execute(new CpuBackend()).rows[0].count == 0
    }
}
