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
package xolve.jitsql

import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend
import xolve.sql.RexToXolve
import xolve.sql.XolveSql
import xolve.sql.XolveSqlTest

import java.nio.file.Files
import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows

/** each query with jitSQL and without: the same rows, to the last bit, whether jitSQL takes it or not */
class JitsqlEngineTest {
    static final String SALES = '''message t { required int32 id; optional int32 item; optional int32 qty; required int64 cents (DECIMAL(12,2));
        optional int32 disc (DECIMAL(4,2)); optional int64 big; required int32 placed (DATE); optional int32 due (DATE); optional binary region (STRING); required binary flag (STRING); optional double weight; }'''
    static final String ITEMS = 'message t { required int32 item_id; optional int32 maker; required binary kind (STRING); optional int64 price (DECIMAL(10,3)); optional int32 made (DATE); }'
    @TempDir
    static Path dir
    static XolveSql plain, jit
    static JitsqlEngine engine
    static List<Map<String, Object>> rows = [], items

    static List<Map<String, Object>> sales(Random r, int n) {
        def maybe = { Object v -> r.nextInt(12) == 0 ? null : v }
        (0..<n).collect { int i ->
            [id: i, item: maybe(r.nextInt(700)), qty: maybe(r.nextInt(50) - 5), cents: (long) r.nextInt(2_000_000) - 100_000, disc: maybe(r.nextInt(1100)), big: maybe(r.nextInt(1_000_000_000) * 2L - 1_000_000_000L),
             placed: 19_000 + r.nextInt(900), due: maybe(19_100 + r.nextInt(900)), region: maybe(['north', 'south', 'east', 'west', '', 'nörd', 'a longer name for a region'][r.nextInt(7)]), flag: 'ABC'[r.nextInt(3)], weight: r.nextDouble()] as Map<String, Object>
        }
    }

    @BeforeAll
    static void tables() {
        def r = new Random(42)
        def all = Files.createDirectory(dir.resolve('sales'))
        3.times { def some = sales(r, 20_000); rows.addAll(some); XolveSqlTest.write(all.resolve("part-${it}.parquet"), SALES, some) }
        items = (0..<600).collect {
            [item_id: it, maker: r.nextInt(10) == 0 ? null : r.nextInt(40), kind: "kind ${it % 9}".toString(), price: r.nextInt(8) == 0 ? null : (long) r.nextInt(900_000), made: 18_500 + r.nextInt(400)] as Map<String, Object> }
        XolveSqlTest.write(dir.resolve('items.parquet'), ITEMS, items)
        engine = new JitsqlEngine()
        plain = new XolveSql().table('sales', all).table('items', dir.resolve('items.parquet'))
        jit = new XolveSql().table('sales', all).table('items', dir.resolve('items.parquet')).aggregates(engine)
    }

    @AfterAll
    static void close() { engine.close() }

    static boolean taken(XolveSql.SqlResult r) { r.plan.describe.any { it.startsWith('jitSQL') } && !r.plan.describe.any { it.contains('failed') } }

    /** runs it both ways; whether jitSQL did it */
    static boolean same(String sql, boolean ordered = false) {
        def want = null, refusal = null
        try { want = plain.execute(sql, new CpuBackend()).rows } catch (RexToXolve.Refused e) { refusal = e } catch (RuntimeException e) { throw new IllegalStateException(sql, e) }
        if (want == null) {
            // jitSQL may know more: by the files' statistics, that a product fits 64 bits
            try { jit.execute(sql, new CpuBackend()) } catch (RexToXolve.Refused e) { assert e.message == refusal.message : sql }
            return false
        }
        def got = jit.execute(sql, new CpuBackend())
        def in = { List<List<Object>> rows -> ordered ? rows : rows.sort(false) { it.toString() } }
        def a = in(got.rows), b = in(want)
        if (a != b) {
            int at = (0..<Math.max(a.size(), b.size())).find { a[it] != b[it] }
            throw new AssertionError((Object) "$sql\nrow $at of ${b.size()}: ${a[at]}\n  should be: ${b[at]}\n${got.plan.explain()}")
        }
        assert got.profile[0].contains('jitSQL[CPU]') == taken(got)
        taken(got)
    }

    static final List<String> TAKEN = [
            'SELECT flag, region, SUM(qty) AS q, SUM(cents) AS c, SUM(cents * (1 - disc)) AS d, AVG(cents) AS a, AVG(disc) AS b, COUNT(*) AS n, COUNT(disc) AS m FROM sales WHERE placed < DATE \'2024-01-01\' GROUP BY flag, region',
            'SELECT SUM(cents * disc) AS s FROM sales WHERE disc BETWEEN 1.00 AND 3.5 AND qty < 24',
            'SELECT SUM(cents) AS s, AVG(qty * 1.5) AS a, COUNT(*) AS n FROM sales WHERE qty > 1000',             // no rows
            'SELECT kind, SUM(price) + SUM(qty) AS s, SUM(big) AS b FROM sales JOIN items ON item = item_id WHERE made > DATE \'2021-01-01\' GROUP BY kind',
            'SELECT item, SUM(cents) AS s FROM sales GROUP BY item HAVING SUM(cents) > 500000 ORDER BY s DESC, item LIMIT 20',
            "SELECT 100.00 * SUM(CASE WHEN region LIKE 'n%' THEN cents ELSE 0 END) / SUM(cents) AS share FROM sales WHERE region IS NOT NULL",
            'SELECT flag, SUM(cents) / COUNT(qty) AS a, SUM(cents) / (COUNT(*) - COUNT(*)) AS z FROM sales GROUP BY flag ORDER BY a DESC',            // a division by 0 is Xolve's
            'SELECT region, SUM(qty) AS q FROM sales GROUP BY region ORDER BY q DESC, region',
            'SELECT region, AVG(disc) AS q FROM sales WHERE disc IS NOT NULL OR qty IS NULL GROUP BY region ORDER BY region DESC NULLS LAST',
            "SELECT placed, COUNT(*) AS n FROM sales WHERE region IN ('north', '') AND flag <> 'B' GROUP BY placed ORDER BY placed DESC LIMIT 9",
            'SELECT EXTRACT(YEAR FROM placed) AS y, COUNT(*) AS n FROM sales GROUP BY EXTRACT(YEAR FROM placed) ORDER BY y',
            'SELECT flag, COUNT(*) AS n FROM sales WHERE item IN (SELECT item_id FROM items WHERE price > 400) GROUP BY flag',
            'SELECT big, COUNT(*) AS n FROM sales WHERE big < -999000000 GROUP BY big']

    @Test
    void jitsqlTakesTheseAndTheAnswersAreTheSame() {
        TAKEN.each { String sql -> assert same(sql, sql.contains('ORDER BY')) : "$sql: ${jit.execute(sql, new CpuBackend()).plan.describe.findAll { it.contains('jitSQL') }}" }
    }

    /** by its types this product could be past 64 bits, so Xolve SQL refuses it; by the files' statistics it isn't */
    @Test
    void aProductThatJitsqlKnowsToFit() {
        String sql = 'SELECT kind, SUM(cents * price) AS s FROM sales JOIN items ON item = item_id GROUP BY kind'
        assert assertThrows(RexToXolve.Refused) { plain.execute(sql, new CpuBackend()) }.message.contains('could overflow 64 bits')
        def price = items.collectEntries { [it.item_id, it] }
        def want = rows.findAll { price[it.item] != null }.groupBy { price[it.item].kind }.collect { k, v ->
            [k, v.findAll { price[it.item].price != null }.sum(0G) { BigDecimal.valueOf(it.cents, 2) * BigDecimal.valueOf(price[it.item].price, 3) }.doubleValue()] }
        def got = jit.execute(sql, new CpuBackend()).rows.collectEntries()
        assert got.keySet() == want*.get(0) as Set
        // the units' total, rounded to a DOUBLE and then divided, as Xolve does
        want.each { List w -> assert Math.abs(got[w[0]] - w[1]) <= Math.ulp(w[1]) }
    }

    /** what jitSQL doesn't take, or Xolve SQL doesn't hand it, and what is said of it; the answer is Xolve's */
    @Test
    void therestIsXolves() {
        ['SELECT flag, SUM(weight) AS w FROM sales GROUP BY flag'                                                              : 'DOUBLE',
         'SELECT flag, COUNT(*) AS n FROM sales WHERE weight > 0.5 GROUP BY flag'                                                : 'DOUBLE',
         'SELECT flag, SUM(cents / qty) AS n FROM sales WHERE qty > 0 GROUP BY flag'                                              : '/',
         'SELECT flag, STDDEV(cents) AS n FROM sales GROUP BY flag'                                                              : 'STDDEV',
         'SELECT flag, MIN(placed) AS f, MAX(due) AS l, COUNT(*) AS n FROM sales GROUP BY flag'                                     : 'MIXED',
         'SELECT flag, MAX(due) AS l FROM sales GROUP BY flag'                                                                   : '',
         'SELECT flag, COUNT(price) AS n FROM sales LEFT JOIN items ON item = item_id GROUP BY flag'                             : 'a LEFT join',
         'SELECT flag, COUNT(*) AS n FROM sales WHERE NOT EXISTS (SELECT 1 FROM items WHERE item_id = item AND price > 400) GROUP BY flag': 'a LEFT join',
         'SELECT a.flag, COUNT(*) AS n FROM sales a JOIN (SELECT id, cents AS c2 FROM sales WHERE qty = 3) b ON a.id = b.id GROUP BY a.flag': null].each { String sql, String why ->
            boolean done = same(sql)
            if (why != null) {
                assert !done : sql
                def said = jit.plan(sql).describe.find { it.startsWith('not jitSQL: ') }
                assert said?.contains(why) : "$sql: $said"
            }
        }
    }

    /** two tables with a column of the same name: jitSQL knows columns by their names alone */
    @Test
    void tablesThatShareAColumnsName() {
        def again = dir.resolve('again.parquet')
        XolveSqlTest.write(again, 'message t { required int32 item_id; required int32 qty; }', (0..<500).collect { [item_id: it, qty: it % 7] as Map<String, Object> })
        [plain, jit]*.table('again', again)
        String sql = 'SELECT SUM(s.qty) AS a, SUM(g.qty) AS b FROM sales s JOIN again g ON s.item = g.item_id'
        assert !same(sql)
        assert jit.plan(sql).describe.any { it == 'not jitSQL: both sales and again have a column qty' || it == 'not jitSQL: both again and sales have a column qty' }
        // the name alone does no harm: only one of the two columns is read
        assert same('SELECT SUM(g.qty) AS b, COUNT(*) AS n FROM sales s JOIN again g ON s.item = g.item_id')
    }

    /** a join of rows that repeat on both sides is found out as it runs */
    @Test
    void whatFailsAsItRunsIsXolvesToo() {
        def twice = dir.resolve('twice.parquet')
        XolveSqlTest.write(twice, 'message t { required int32 k; required int32 w; }', (0..<900).collect { [k: it % 300, w: it] as Map<String, Object> })
        [plain, jit]*.table('twice', twice)
        String sql = 'SELECT flag, SUM(w) AS s, COUNT(*) AS n FROM sales JOIN twice ON item = k GROUP BY flag'
        assert jit.plan(sql).taken != null                       // nothing says so before it runs
        // and not only the first time: jitSQL's second run of the same plan gives a third of the rows
        3.times { assert !same(sql) }
        assert jit.plan(sql).describe.any { it.startsWith('not jitSQL: failed the last time') && it.contains('repeats') }
    }

    @Test
    void aFileWrittenAgainIsReadAgain() {
        def file = dir.resolve('changing.parquet')
        def write = { int k -> Files.deleteIfExists(file); XolveSqlTest.write(file, 'message t { required int32 v; }', (1..1000 * k).collect { [v: it * k] as Map<String, Object> }) }
        write(1)
        def sql = new XolveSql().table('changing', file).aggregates(engine)
        def sum = { sql.execute('SELECT SUM(v) AS s FROM changing', new CpuBackend()).with { assert taken(it); it.rows[0][0] } }
        assert sum() == 500_500L
        assert sum() == 500_500L
        write(3)
        assert sum() == 3L * 3000 * 3001 / 2
    }

    @Test
    void veryManyGroupsAreXolvesFromThenOn() {
        def file = dir.resolve('many.parquet')
        int n = JitsqlEngine.MOST_GROUPS + 10
        XolveSqlTest.write(file, 'message t { required int32 g; required int32 x; }', (0..<n).collect { [g: it, x: it % 5] as Map<String, Object> })
        def sql = new XolveSql().table('many', file).aggregates(engine)
        def run = { sql.execute('SELECT g, SUM(x) AS s FROM many GROUP BY g HAVING SUM(x) > 3', new CpuBackend()) }
        def first = run(), second = run()
        assert taken(first) && !taken(second)
        assert first.rows as Set == second.rows as Set && first.rows.size() == n.intdiv(5)
        assert second.plan.describe.any { it.startsWith('not jitSQL: 250,010 groups') }
    }

    @Test
    void theGpusModesNeedTheDevicesMemorySaid() {
        assert assertThrows(IllegalArgumentException) { new JitsqlEngine('streamed') }.message.contains('tornado.device.memory')
    }

    // ---- random queries

    static class Writer {
        final Random r
        final boolean join
        Writer(Random r) { this.r = r; join = r.nextInt(3) == 0 }

        def <T> T one(List<T> of) { of[r.nextInt(of.size())] }

        String number(int deep) {
            if (deep == 0 || r.nextInt(3) == 0) return one(['qty', 'cents', 'disc', 'id', 'big', 'item'] + (join ? ['price', 'maker'] : []) + ['3', '0.25', '-7', '1.50'])
            switch (r.nextInt(6)) {
                case 0: return "(${number(deep - 1)} + ${number(deep - 1)})"
                case 1: return "(${number(deep - 1)} - ${number(deep - 1)})"
                case 2: return "(${one(['qty', 'cents', 'disc'] + (join ? ['price'] : []))} * ${one(['qty', '(1 - disc)', '2', '0.5'])})"
                case 3: return "(CASE WHEN ${condition(deep - 1)} THEN ${number(deep - 1)} ELSE ${number(deep - 1)} END)"
                case 4: return "(- ${number(deep - 1)})"
                default: return number(deep - 1)
            }
        }

        String condition(int deep) {
            if (deep > 0 && r.nextInt(2) == 0) {
                return one([{ "(${condition(deep - 1)} AND ${condition(deep - 1)})" }, { "(${condition(deep - 1)} OR ${condition(deep - 1)})" }, { "(NOT ${condition(deep - 1)})" }]).call()
            }
            String op = one(['=', '<>', '<', '<=', '>', '>='])
            switch (r.nextInt(9)) {
                case 0: return "placed $op DATE '${java.time.LocalDate.ofEpochDay(19_000 + r.nextInt(900))}'"
                case 1: return "due $op placed"
                case 2: return "region $op '${one(['north', 'south', '', 'm'])}'"
                case 3: return "region ${one(['', 'NOT '])}LIKE '${one(['n%', '%th', '%o%', '', 'a%region', '_ast'])}'"
                case 4: return "${one(['qty', 'disc', 'region', 'due', 'big'])} IS ${one(['', 'NOT '])}NULL"
                case 5: return "qty ${one(['', 'NOT '])}IN (${(0..<1 + r.nextInt(4)).collect { r.nextInt(50) - 5 }.join(', ')})"
                case 6: return "flag IN ('A', 'C')"
                case 7: return "cents ${one(['', 'NOT '])}BETWEEN ${r.nextInt(5000)}.5 AND ${5000 + r.nextInt(15000)}"
                default: return "${number(Math.min(deep, 1))} $op ${number(0)}"
            }
        }

        String query() {
            def keys = (0..<r.nextInt(4)).collect { one(['flag', 'region', 'qty', 'placed', 'due', 'disc'] + (join ? ['kind', 'maker'] : [])) }.unique()
            boolean ends = r.nextInt(10) == 0                  // MIN and MAX beside a SUM are Xolve's
            def aggs = (0..1 + r.nextInt(4)).collect { int i ->
                one(ends ? [{ "MIN(${number(1)})" }, { "MAX(${number(1)})" }] : [{ "SUM(${number(2)})" }, { "AVG(${one(['cents', 'disc', '(cents * 2)'] + (join ? ['price'] : []))})" }, { "COUNT(${number(1)})" }, { 'COUNT(*)' }]).call() + " AS a$i"
            }
            "SELECT ${(keys + aggs).join(', ')} FROM sales${join ? ' JOIN items ON item = item_id' : ''}${r.nextInt(4) ? ' WHERE ' + condition(2) : ''}${keys ? ' GROUP BY ' + keys.join(', ') : ''}"
        }
    }

    @Test
    void randomQueries() {
        int n = Integer.getInteger('xolve.random', 250), taken = 0
        Map<String, Integer> why = new TreeMap<>().withDefault { 0 }
        long seed = Long.getLong('xolve.seed', 2026L)
        n.times { int i ->
            String sql = new Writer(new Random(seed + i)).query()
            if (same(sql)) { taken++; return }
            String said
            try {
                said = jit.plan(sql).describe.find { it.startsWith('not jitSQL: ') } ?: 'failed'
            } catch (RexToXolve.Refused e) {
                said = "nor Xolve: $e.message"
            }
            why[said.replaceAll(/\d+|'[^']*'/, '#').take(90)]++
        }
        println "random queries from seed $seed: $n, of which jitSQL did $taken; not the others: ${why.sort { -it.value }}"
        assert taken > n / 3
    }
}
