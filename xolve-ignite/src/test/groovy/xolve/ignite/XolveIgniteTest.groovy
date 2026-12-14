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
package xolve.ignite

import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import xolve.Query
import xolve.exec.CpuBackend
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.sql.Timestamp
import java.time.Instant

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
        assert table.skipped == []
        [true, false].each { boolean bytes ->
            def rows = nodes.collectMany { n ->
                XolveIgnite.split(n, 'sales', 1).collectMany { ps ->
                    Query.from(new IgniteScan(n, 'sales', 'Sale', table.fields, ps, 1000, bytes)).execute(new CpuBackend()).rows
                }
            }.sort { it.id }
            assert rows.size() == ROWS                      // backups aren't read
            expected().eachWithIndex { Map e, int i ->
                def r = rows[i]
                assert r.id == e.id && r.region == e.region && r.price == e.price && r.qty == e.qty && r.lat == e.lat && r.category == e.category && r.placed == e.placed, "$r vs $e"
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

    /** moments, as Ignite's own SQL shows them: in the JVM's time zone, here one that skips and repeats hours */
    @Test
    void datesAndTimestamps() {
        def zone = TimeZone.default
        TimeZone.default = TimeZone.getTimeZone('America/New_York')
        try {
            def ignite = nodes[0]
            def entity = new QueryEntity(Integer.name, 'Event')
            entity.tableName = 'EVENTS'
            entity.fields = new LinkedHashMap<String, String>([id: Integer.name, ts: Timestamp.name, seen: Date.name, day: java.sql.Date.name])
            def c = new CacheConfiguration<Object, Object>('events')
            c.sqlSchema = 'PUBLIC'
            c.setQueryEntities([entity])
            def cache = ignite.createCache(c).withKeepBinary()
            def put = { int id, Timestamp ts, Date seen, java.sql.Date day = null ->
                def b = ignite.binary().builder('Event').setField('id', id).setField('ts', ts, Timestamp).setField('seen', seen, Date)
                if (day != null) b.setField('day', day, java.sql.Date)
                cache.put(id, b.build())
            }
            // every 20 minutes across both changes of the clocks in 2026, then older calendars, and years far off
            def moments = (0..<200).collect { Instant.parse('2026-03-08T00:00:00Z').plusSeconds(it * 1200L) } + (0..<200).collect { Instant.parse('2026-11-01T00:00:00Z').plusSeconds(it * 1200L) } +
                    ['1200-03-01', '1582-10-04', '1582-10-16', '1850-01-01', '1945-08-14', '1969-12-31', '9998-12-31'].collect { Instant.parse("${it}T12:34:56Z") }
            moments.eachWithIndex { Instant at, int i ->
                def ts = Timestamp.from(at)
                ts.nanos = (int) ((i * 7_919_113L) % 1_000_000L) * 1000
                put(i, i % 9 == 4 ? null : ts, i % 9 == 5 ? null : new Date(at.toEpochMilli() + i))
            }
            def table = new XolveIgnite(ignite, 'events', 'Event')
            assert table.fields*.name == ['id', 'seen', 'ts']
            def expected = cache.query(new SqlFieldsQuery('SELECT id, seen, ts FROM events ORDER BY id')).all.collect { List r -> [r[0], r[1]?.toLocalDateTime(), r[2]?.toLocalDateTime()] }
            [true, false].each { boolean bytes ->
                def rows = nodes.collectMany { n -> Query.from(new IgniteScan(n, 'events', 'Event', table.fields, XolveIgnite.split(n, 'events', 1)[0], 64, bytes)).execute(new CpuBackend()).rows }
                assert rows.sort { it.id }.collect { [it.id, it.seen, it.ts] } == expected
            }
            def r = table.aggregate("ts >= timestamp('2026-01-01 00:00:00')", [], [['COUNT_STAR', null, 'n'], ['MIN', 'ts', 'lo'], ['MAX', 'ts', 'hi']])[0]
            def late = expected*.get(2).findAll { it != null && it.year >= 2026 }
            assert [r.n, r.lo, r.hi] == [late.size(), late.min(), late.max()]

            put(1000, new Timestamp(0L).tap { nanos = 1 }, null, java.sql.Date.valueOf('2026-01-30'))
            table = new XolveIgnite(ignite, 'events', 'Event')
            assert table.skipped == ['day Object']                  // a java.sql.Date: an object whose type Ignite doesn't name
            [true, false].each { boolean bytes ->
                assert assertThrows(Exception) { table.aggregate(null, [], [['MAX', 'ts', 'hi']], 1, bytes) }.with { e -> def all = ''; for (Throwable t = e; t != null; t = t.cause) all += t; all }.contains('finer than the microseconds')
            }
        } finally {
            TimeZone.default = zone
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
        assert assertThrows(IllegalArgumentException) { table.aggregate(null, [], [['SUM', 'where', 's']]) }.message.contains('no such column(s)')
        assertThrows(UnsupportedOperationException) { table.aggregate(null, [], [['HLL_SKETCH', 'id', 's']]) }
        assertThrows(IllegalArgumentException) { new XolveIgnite(nodes[0], 'sales', 'Nothing') }
    }
}
