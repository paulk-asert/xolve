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
import xolve.codegen.KernelCompiler
import xolve.exec.CpuBackend

import java.nio.file.Path

/** which side of a join is built into a table, and that a query run again is planned the same */
class JoinPlanTest {
    @TempDir
    static Path dir
    static XolveSql sql
    static List<Map<String, Object>> customers, orders, lines

    @BeforeAll
    static void tables() {
        def r = new Random(5)
        // enough that 15% of all the pairs of these and orders, which Calcite expects, is more than there are lines
        customers = (0..<2000).collect { [ck: (long) it, segment: ['BUILDING', 'AUTOMOBILE', 'MACHINERY'][it % 3]] }
        orders = (0..<3000).collect { [ok: it * 1_000_003L, owner: it % 17 == 0 ? null : (Object) (long) r.nextInt(2200), placed: r.nextInt(1000), note: it % 5 ? "order $it".toString() : null] }
        // more rows than one thread looks up at a time, some of no order and some of a NULL one
        lines = (0..<40_000).collect { [lk: it % 23 == 0 ? null : (Object) (r.nextInt(3300) * 1_000_003L), amount: r.nextInt(100)] }
        XolveSqlTest.write(dir.resolve('customers.parquet'), 'message c { required int64 ck; required binary segment (STRING); }', customers)
        XolveSqlTest.write(dir.resolve('orders.parquet'), 'message o { required int64 ok; optional int64 owner; required int32 placed; optional binary note (STRING); }', orders)
        XolveSqlTest.write(dir.resolve('lines.parquet'), 'message l { optional int64 lk; required int32 amount; }', lines)
        sql = new XolveSql()
        ['customers', 'orders', 'lines'].each { sql.table(it, dir.resolve("${it}.parquet")) }
    }

    static final String THREE = "SELECT ok, note, placed, SUM(amount) AS total, COUNT(*) AS n FROM customers, orders, lines WHERE segment = 'BUILDING' AND ck = owner AND lk = ok AND placed < 700 GROUP BY ok, note, placed"

    @Test
    void theLargestOfThreeTablesIsNotTheOneBuilt() {
        def plan = sql.plan(THREE)
        assert plan.table.path.fileName.toString() == 'lines.parquet' : plan.describe      // the side that is read through, and probes
        def building = customers.findAll { it.segment == 'BUILDING' }*.ck as Set
        def byKey = orders.findAll { it.owner in building && it.placed < 700 }.collectEntries { [it.ok, it] }
        def want = lines.findAll { byKey.containsKey(it.lk) }.groupBy { it.lk }.collect { k, v -> [k, byKey[k].note, byKey[k].placed, v*.amount.sum() as long, (long) v.size()] } as Set
        assert want.size() > 200
        def got = sql.execute(THREE, new CpuBackend()).rows
        assert got.size() == want.size() && (got as Set) == want
    }

    /** the same, whichever way round the FROM has them (but for lines beside customers, which no condition joins) */
    @Test
    void theOrderOfTheTablesDoesNotMatter() {
        def rows = sql.execute(THREE, new CpuBackend()).rows as Set
        [['lines', 'orders', 'customers'], ['orders', 'lines', 'customers']].each { List<String> from ->
            String q = THREE.replace('customers, orders, lines', from.join(', '))
            assert (sql.execute(q, new CpuBackend()).rows as Set) == rows : from
        }
    }

    /** Calcite works a condition on one side's columns out below the join: TPC-H's q14 tests a part's type so */
    @Test
    void conditionsWorkedOutBelowAJoin() {
        def byKey = orders.collectEntries { [it.ok, it] }
        def joined = lines.findAll { byKey.containsKey(it.lk) }.collect { byKey[it.lk] + [amount: it.amount] } as List<Map<String, Object>>
        def one = { Map<String, Object> r -> r.note == null ? null : r.note.toString().startsWith('order 1') }
        def from = 'FROM orders, lines WHERE lk = ok'
        def run = { String q -> sql.execute(q, new CpuBackend()).rows }
        // the side that is built into a table, where the condition is NULL for some rows, and the side that probes
        assert run("SELECT SUM(CASE WHEN note LIKE 'order 1%' THEN amount ELSE 0 END) AS a, SUM(CASE WHEN NOT (note LIKE 'order 1%') THEN amount ELSE 0 END) AS b, COUNT(CASE WHEN amount > 50 THEN placed ELSE NULL END) AS c $from") ==
                [[joined.findAll { one(it) }*.amount.sum() as long, joined.findAll { one(it) == false }*.amount.sum() as long, (long) joined.count { it.amount > 50 }]]
        assert run("SELECT note LIKE 'order 1%' AS starts, COUNT(*) AS n $from GROUP BY note LIKE 'order 1%'") as Set ==
                joined.countBy { one(it) }.collect { k, v -> [k, (long) v] } as Set
        assert joined.any { one(it) == null }
    }

    /** another engine that is offered a GROUP BY: whatever goes wrong there, and whenever, the query is Xolve's */
    @Test
    void anEngineThatFails() {
        def planning = [getName: { 'one' }, take: { AggregateEngine.Request r -> throw new IllegalStateException('lost') }] as AggregateEngine
        def running = [getName: { 'two' }, take: { AggregateEngine.Request r ->
            assert r.keys == ['placed'] && r.aggs*.fn == [xolve.ops.HashAggregate.Fn.COUNT_STAR] && r.fields.size() == 2
            [describe: { 'two does it' }, run: { a -> throw new IllegalStateException('lost too') }] as AggregateEngine.Work
        }] as AggregateEngine
        def q = 'SELECT placed, COUNT(*) AS n FROM orders GROUP BY placed ORDER BY placed'
        def want = sql.execute(q, new CpuBackend()).rows
        assert want.size() > 500
        [(planning): 'not one: java.lang.IllegalStateException: lost', (running): 'two does it failed, so Xolve ran it: lost too'].each { AggregateEngine engine, String said ->
            def r = new XolveSql().table('orders', dir.resolve('orders.parquet')).aggregates(engine).execute(q, new CpuBackend())
            assert r.rows == want && said in r.plan.describe : r.plan.describe
        }
        assert new XolveSql().table('orders', dir.resolve('orders.parquet')).aggregates(running).explain(q, new CpuBackend()).contains('Runs: two does it')
    }

    /** a condition that can't hold leaves no table there, only no rows */
    @Test
    void aSideWithoutRows() {
        assert sql.execute('SELECT COUNT(*) AS n, SUM(placed) AS s FROM customers, orders WHERE ck = owner AND placed > 5 AND placed < 3', new CpuBackend()).rows == [[0L, null]]
        assert sql.execute('SELECT COUNT(*) AS n, SUM(-owner + placed) AS s FROM orders WHERE placed > 5 AND placed < 3', new CpuBackend()).rows == [[0L, null]]
        assert sql.execute("SELECT COUNT(*) AS n FROM customers, orders WHERE ck = owner AND segment = 'A' AND segment = 'B'", new CpuBackend()).rows == [[0L]]
    }

    @Test
    void whatAJoinIsTakenToGive() {
        def rows = { String from -> XolveSql.rowEstimate(sql.rel("SELECT * FROM $from".toString())) }
        assert rows('lines') == 40_000d
        assert rows('customers JOIN orders ON ck = owner') == 3000d
        assert rows('customers JOIN orders ON ck = owner JOIN lines ON lk = ok') == 40_000d
        assert rows('orders LEFT JOIN customers ON ck = owner') == 3000d
        assert rows('customers JOIN orders ON ck = owner WHERE placed = 5') < 3000d
    }

    /** kernels are kept by their source, which has the planner's names in it */
    @Test
    void aQueryRunAgainCompilesNothing() {
        ['SELECT SUM(amount * 3 + 1) AS s, COUNT(*) AS n FROM lines WHERE amount > 41', THREE.replace('700', '701')].each { String q ->
            def first = sql.execute(q, new CpuBackend()).rows as Set
            sql.execute('SELECT SUM(amount - 7) AS s, MIN(amount * 2) AS m FROM lines', new CpuBackend())     // another in between
            int compiled = KernelCompiler.compiled.get()
            assert (sql.execute(q, new CpuBackend()).rows as Set) == first
            assert KernelCompiler.compiled.get() == compiled : q
        }
    }

    /** a table's own columns can be named as the planner would name something */
    @Test
    void thePlannersNamesAreNotTheTables() {
        def rows = (0..<500).collect { [a0: it % 7, e0: it % 10, e1: it % 3, a1: it % 11, j0: it % 5] }
        XolveSqlTest.write(dir.resolve('names.parquet'), 'message n { required int32 a0; required int32 e0; required int32 e1; required int32 a1; required int32 j0; }', rows)
        def own = new XolveSql().table('t', dir.resolve('names.parquet')).table('u', dir.resolve('names.parquet'))
        def want = rows.groupBy { it.a0 }.collect { k, v -> [k, v.sum { it.e0 * 2 + it.e1 } as long, v*.a1.max(), (long) v.size()] } as Set
        assert (own.execute('SELECT a0, SUM(e0 * 2 + e1) AS s, MAX(a1) AS m, COUNT(*) AS n FROM t GROUP BY a0', new CpuBackend()).rows as Set) == want
        def pairs = rows.findAll { it.a0 == 3 && it.e0 == 4 }.collectMany { l -> rows.findAll { it.a0 == l.a0 && it.e0 == 4 }.collect { [l.j0, it.j0, l.e1 + it.e1] } }
        def got = own.execute('SELECT t.j0, u.j0, t.e1 + u.e1 FROM t JOIN u ON t.a0 = u.a0 WHERE t.a0 = 3 AND t.e0 = 4 AND u.e0 = 4', new CpuBackend()).rows
        assert pairs && got.countBy { it } == pairs.countBy { it }
    }
}
