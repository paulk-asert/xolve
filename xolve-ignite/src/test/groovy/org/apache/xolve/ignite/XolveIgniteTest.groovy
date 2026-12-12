package org.apache.xolve.ignite

import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.xolve.Query
import org.apache.xolve.exec.CpuBackend
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows

/** Xolve over an Ignite cache on three nodes (in this JVM), with a backup copy of every partition. */
class XolveIgniteTest {
    static final int ROWS = 20_000
    static List<Ignite> nodes
    @TempDir static Path work

    @BeforeAll
    static void start() {
        nodes = (0..2).collect { Ignition.start(LocalCluster.configuration("node$it", work, 48600, 256)) }
        IgniteSales.create(nodes[0], ROWS, 1)
    }

    @AfterAll
    static void stop() { Ignition.stopAll(true) }

    static List<Map> expected() { (0..<ROWS).collect { IgniteSales.row(it) } }

    @Test
    void everyRowBothWays() {
        def table = new XolveIgnite(nodes[0], 'sales', 'Sale')
        assert table.skipped == ['placed long']
        [true, false].each { boolean bytes ->
            def rows = nodes.collectMany { n ->
                XolveIgnite.split(n, 'sales', 1).collectMany { ps ->
                    Query.from(new IgniteScan(n, 'sales', 'Sale', table.fields, ps, 1000, bytes)).execute(new CpuBackend()).rows
                }
            }.sort { it.id }
            assert rows.size() == ROWS                      // backups aren't read
            expected().eachWithIndex { Map e, int i ->
                def r = rows[i]
                assert r.id == e.id && r.region == e.region && r.price == e.price && r.qty == e.qty && r.lat == e.lat && r.category == e.category, "$r vs $e"
            }
        }
    }

    @Test
    void aGroupByMergedFromEveryNode() {
        def aggs = [['COUNT_STAR', null, 'n'], ['COUNT', 'qty', 'q'], ['SUM', 'price', 'total'], ['AVG', 'qty', 'avg'], ['MIN', 'lat', 'lo'], ['MAX', 'lat', 'hi']]
        def table = new XolveIgnite(nodes[1], 'sales', 'Sale')
        [['region'], ['category'], []].each { List<String> keys ->
            def rows = table.aggregate('price > 20', keys, aggs)
            def groups = expected().findAll { it.price > 20f }.groupBy { e -> keys.collect { e[it] } }
            assert rows.size() == groups.size()
            rows.each { r ->
                def g = groups[keys.collect { r[it] }], q = g*.qty.findAll { it != null }
                assert r.n == g.size() && r.q == q.size() && r.lo == g*.lat.min() && r.hi == g*.lat.max()
                assert Math.abs(r.total - g.sum { it.price as double }) < 1e-6 * r.total
                assert Math.abs(r.avg - q.sum { it as double } / q.size()) < 1e-9 * r.avg
            }
        }
    }

    @Test
    void aZeroMergedWithANullStaysZero() {
        def aggs = [['SUM', 'x', 's'], ['MIN', 'x', 'lo'], ['MAX', 'x', 'hi']]
        [[0d, null], [null, 0d]].each { List<Double> pair ->
            Map groups = [:]
            pair.each { x -> XolveIgnite.merge(groups, [[k: 1, s: x, lo: x, hi: x] as Map<String, Object>], ['k'], aggs) }
            assert groups.values().toList() == [[k: 1, s: 0d, lo: 0d, hi: 0d]]
        }
    }

    @Test
    void refusesWhatItCantDo() {
        def table = new XolveIgnite(nodes[0], 'sales', 'Sale')
        assert assertThrows(IllegalArgumentException) { table.aggregate(null, [], [['SUM', 'placed', 's']]) }.message.contains('placed long')
        assertThrows(UnsupportedOperationException) { table.aggregate(null, [], [['HLL_SKETCH', 'id', 's']]) }
        assertThrows(IllegalArgumentException) { new XolveIgnite(nodes[0], 'sales', 'Nothing') }
    }
}
