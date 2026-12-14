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
package xolve.sql

import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows

/** HAVING and the projections around it, worked out from the aggregate's columns, against the same steps taken a row at a time */
class GroupRowsTest {
    static final int GROUPS = 20_000        // several threads' worth
    @TempDir
    static Path dir
    static XolveSql sql
    static List<Map<String, Object>> rows

    @BeforeAll
    static void table() {
        def r = new Random(11)
        rows = (0..<50_000).collect {
            int g = r.nextInt(GROUPS)
            [g: g % 997 == 0 ? null : g, name: g % 13 == 0 ? null : "group ${g % 4000}".toString(), placed: 20_000 + g % 800, big: g == GROUPS - 1 ? 1L << 61 : (long) g,
             cents: (long) r.nextInt(1_000_000), v: r.nextInt(20) == 0 ? null : r.nextDouble() * 100, q: r.nextInt(5)] as Map<String, Object>
        }
        rows << ([g: GROUPS - 1, name: 'last', placed: 20_799, big: 1L << 61, cents: 5L, v: 1d, q: 1] as Map<String, Object>)
        XolveSqlTest.write(dir.resolve('t.parquet'), 'message t { optional int32 g; optional binary name (STRING); required int32 placed (DATE); required int64 big; required int64 cents (DECIMAL(12,2)); optional double v; required int32 q; }', rows)
        sql = new XolveSql().table('t', dir.resolve('t.parquet'))
    }

    /** as it was done before: a map for each group, through every step */
    static List<List<Object>> aRowAtATime(XolveSql.Plan plan) {
        List<Map<String, Object>> now = []
        new org.apache.arrow.memory.RootAllocator().withCloseable { allocator ->
            plan.query.build(new CpuBackend(), allocator).withCloseable { root ->
                def b
                while ((b = root.next()) != null) (0..<b.rowCount).each { int i -> if (b.isSelected(i)) now << plan.fields.collectEntries { [it, XolveSql.value(b.vector(it), i)] } }
            }
        }
        plan.host.each { now = it.apply(now) }
        now.collect { Map<String, Object> row -> (0..<plan.outputFields.size()).collect { int c -> XolveSql.coerce(row[plan.outputFields[c]], plan.types[c], plan.zone) } }
    }

    static final List<String> QUERIES = [
            'SELECT g, SUM(cents) AS s FROM t GROUP BY g HAVING SUM(cents) > 25000',
            'SELECT g, COUNT(*) AS n FROM t GROUP BY g HAVING COUNT(*) > 1000000',                                     // none
            'SELECT g FROM t GROUP BY g HAVING SUM(v) IS NULL',
            'SELECT name, placed, AVG(cents) * 2 + 1 AS a, MAX(v) / (COUNT(*) - 2) AS d FROM t GROUP BY name, placed',   // NULLs, and division by 0
            'SELECT name, placed FROM t GROUP BY name, placed HAVING placed > DATE \'2025-06-01\' AND (name IS NULL OR MIN(q) = 0)',
            "SELECT CASE WHEN SUM(q) > 5 THEN SUM(v) ELSE -1 END AS c, g, COUNT(v) AS n FROM t GROUP BY g HAVING NOT (SUM(v) < 100)",
            'SELECT s * 2 AS twice, s, g FROM (SELECT g, SUM(v) AS s, COUNT(*) AS n FROM t GROUP BY g HAVING COUNT(*) > 1) WHERE s > 50 AND n < 5',
            'SELECT g, SUM(q) AS s, SUM(q) AS again, g AS g2 FROM t GROUP BY g',                                         // columns twice
            'SELECT g, SUM(v) AS s FROM t GROUP BY g HAVING SUM(v) > 120 ORDER BY s DESC, g LIMIT 50',
            'SELECT s + 1 AS t FROM (SELECT g, SUM(q) AS s FROM t GROUP BY g HAVING SUM(q) > 3 ORDER BY s, g LIMIT 700) WHERE s < 9',
            'SELECT q, big, q AS again FROM t WHERE g < 900 ORDER BY big, v LIMIT 400',                                  // no GROUP BY, but steps after the query
            'SELECT SUM(v) AS s, COUNT(*) + 1 AS n FROM t HAVING COUNT(*) > 5',
            'SELECT SUM(v) AS s FROM t HAVING COUNT(*) < 5']

    @Test
    void theSameRowsInTheSameOrder() {
        QUERIES.each { String q ->
            def plan = sql.plan(q)
            def want = aRowAtATime(plan)
            assert sql.execute(q, new CpuBackend()).rows == want : q
            assert want || q.contains('1000000') || q.contains('< 5') : q
        }
    }

    /** and against the rows themselves, as the two ways share how a value is worked out */
    @Test
    void havingIsAsItSays() {
        def want = rows.groupBy { it.g }.findAll { k, v -> v*.cents.sum() > 2_500_000 }.collect { k, v -> [k, v*.cents.sum() / 100d] } as Set
        def got = sql.execute(QUERIES[0], new CpuBackend()).rows
        assert want.size() > 1000 && got.size() == want.size()
        assert (got as Set) == want
    }

    /** Calcite makes one filter of two beside each other, but the steps may come in any order */
    @Test
    void severalFiltersAndProjections() {
        def col = { String c -> new xolve.expr.Col(c) }
        def below = { String c, int most -> new XolveSql.FilterStep(condition: new xolve.expr.Cmp('<', col(c), new xolve.expr.Lit(most, 'int'))) }
        List<XolveSql.HostStep> steps = [below('a', 9000), new XolveSql.ProjectStep(outputs: [b: col('a'), a: col('c')]), below('b', 7000), below('a', 3), new XolveSql.ProjectStep(outputs: [x: col('b')])]
        new org.apache.arrow.memory.RootAllocator().withCloseable { allocator ->
            new xolve.memory.DeviceBatch(10_000).withCloseable { batch ->
                ['a', 'c'].each { String c ->
                    def v = new org.apache.arrow.vector.IntVector(c, allocator)
                    v.allocateNew(10_000)
                    10_000.times { int r -> v.set(r, c == 'a' ? r : r % 5) }
                    batch.addVector(v)
                }
                batch.rowCount = 10_000
                def groups = GroupRows.of(['a', 'c'], steps)
                assert groups.taken == 5 && groups.outputs == ['x']
                assert groups.each(batch, { Object[] row -> row[0] } as GroupRows.Made) == (0..<7000).findAll { it % 5 < 3 }
            }
        }
    }

    /** the message a row at a time gives, though other threads are at work: here the only group it happens to */
    @Test
    void anErrorKeepsItsReason() {
        def e = assertThrows(RexToXolve.Refused) { sql.execute('SELECT g, MAX(big) * 8 AS m FROM t GROUP BY g', new CpuBackend()) }
        assert e.message.contains('long overflow')
        def past = assertThrows(RexToXolve.Refused) { sql.execute('SELECT g, SUM(big) AS m FROM t GROUP BY g', new CpuBackend()) }
        assert past.message.contains('past what Xolve computes exactly')
        // a group that the HAVING leaves out has nothing worked out but what the HAVING needs
        def rows = sql.execute("SELECT g, MAX(big) * 8 AS m FROM t GROUP BY g HAVING MAX(big) < 100000", new CpuBackend()).rows
        assert rows.size() > 10_000 && rows.every { it[0] == null || it[1] == it[0] * 8L }
    }
}
