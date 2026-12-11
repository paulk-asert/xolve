package org.apache.xolve.fluss

import org.apache.fluss.client.Connection
import org.apache.fluss.client.ConnectionFactory
import org.apache.fluss.metadata.Schema
import org.apache.fluss.metadata.TableDescriptor
import org.apache.fluss.metadata.TablePath
import org.apache.fluss.server.testutils.FlussClusterExtension
import org.apache.fluss.types.DataTypes
import org.apache.xolve.exec.CpuBackend
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.RegisterExtension

import static org.apache.xolve.ops.HashAggregate.count
import static org.apache.xolve.ops.HashAggregate.sum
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
        assert fluss.skipped() == ['placed BIGINT']
        def expected = FlussSales.rows(connection, sales).sort { it.id }
        assert expected.size() == 50_000
        // in 64K-row batches (all in one) and 1,000-row batches (Fluss's batches split across them)
        [65536, 1000].each { int batchSize ->
            def scan = fluss.scan(batchSize)
            def rows = org.apache.xolve.Query.from(scan).execute(new CpuBackend()).rows.sort { it.id }
            assert rows.size() == 50_000
            if (batchSize == 1000) assert scan.stats.batches == 50
            rows.eachWithIndex { Map r, int i ->
                def e = expected[i]
                assert r.id == e.id && r.region == e.region && r.price == e.price && r.qty == e.qty && r.lat == e.lat && r.category == e.category, "$r vs $e"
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

    @Test
    void aQueryReadsTheSnapshotAtItsStart() {
        def path = FlussSales.create(connection, 'growing', 1_000, 2)
        def fluss = new XolveFluss(connection, path)
        def scan = fluss.scan()                                    // offsets taken now
        FlussSales.append(connection, path, 1_000, 500)            // appended after: not read by this scan
        def n = org.apache.xolve.Query.from(scan).aggregate([], count()).execute(new CpuBackend()).rows[0].count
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
