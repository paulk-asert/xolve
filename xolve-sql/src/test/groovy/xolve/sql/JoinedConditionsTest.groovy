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
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.io.ParquetFiles

import java.nio.file.Files
import java.nio.file.Path

/**
 * Conditions over both sides of a join, with tests of their strings anywhere in them: random ones, against the same
 * worked out a row at a time here, in SQL's three values (null for NULL). Inner and left joins, by an INTEGER, a BIGINT and a string
 * key, to a table with one row for a key and to one with several.
 */
class JoinedConditionsTest {
    @TempDir
    static Path dir
    static XolveSql sql
    static List<Map<String, Object>> sales, shops, offers
    /** the joins: what follows FROM, the other side's rows, and the keys */
    static final Map<String, List> JOINS = [
            'shops ON shop = id'     : ['shops', 'shop', 'id'],
            'shops ON big = id64'    : ['shops', 'big', 'id64'],
            'shops ON code = name'   : ['shops', 'code', 'name'],
            'offers ON shop = of_id' : ['offers', 'shop', 'of_id']]

    @BeforeAll
    static void tables() {
        def r = new Random(17)
        def towns = ['Ayr', 'Bath', 'Bathgate', 'ayr', '', 'Überlingen', 'St. Ives', '100%']
        shops = (0..<60).collect { [id: it, id64: it * 5_000_000_000L, name: "shop $it".toString(), town: r.nextInt(6) == 0 ? null : towns[r.nextInt(8)], size: r.nextInt(5) == 0 ? null : r.nextInt(9)] as Map<String, Object> }
        offers = (0..<90).collect { [of_id: r.nextInt(40), town: r.nextInt(6) == 0 ? null : towns[r.nextInt(8)], size: r.nextInt(9)] as Map<String, Object> }
        sales = (0..<3000).collect {
            int s = r.nextInt(80)                                  // 60 to 79 are nobody's
            [shop: r.nextInt(12) == 0 ? null : s, big: s * 5_000_000_000L, code: r.nextInt(12) == 0 ? null : "shop $s".toString(), amount: r.nextInt(100), tag: r.nextInt(7) == 0 ? null : ['x', 'yy', 'xz', ''][r.nextInt(4)]] as Map<String, Object>
        }
        write('shops', 'required int32 id; required int64 id64; required binary name (UTF8); optional binary town (UTF8); optional int32 size;', shops)
        write('offers', 'required int32 of_id; optional binary town (UTF8); required int32 size;', offers)
        write('sales', 'optional int32 shop; required int64 big; optional binary code (UTF8); required int32 amount; optional binary tag (UTF8);', sales)
        sql = new XolveSql()
        ['shops', 'offers', 'sales'].each { sql.table(it, dir.resolve("${it}.parquet")) }
    }

    private static void write(String name, String columns, List<Map<String, Object>> rows) {
        ParquetFiles.write(dir.resolve("${name}.parquet"), ParquetFiles.schema("message t { $columns }"), rows.iterator())
    }

    /** a condition as SQL, and as what it is for a row: true, false or null */
    static class Condition {
        String text
        Closure<Boolean> of

        static Condition random(Random r, int deep) {
            if (deep > 0 && r.nextInt(5) > 0) {
                def a = random(r, deep - 1), b = random(r, deep - 1)
                switch (r.nextInt(6)) {
                    case 0: case 1: return new Condition(text: "($a.text OR $b.text)", of: { def x = a.of(it), y = b.of(it); x || y ? true : x == null || y == null ? null : false })
                    case 2: return new Condition(text: "($a.text AND $b.text)", of: { def x = a.of(it), y = b.of(it); x == false || y == false ? false : x == null || y == null ? null : true })
                    case 3: return new Condition(text: "(NOT $a.text)", of: { def x = a.of(it); x == null ? null : !x })
                    case 4:
                        boolean not = r.nextBoolean(), which = r.nextBoolean()
                        return new Condition(text: "(($a.text) IS ${not ? 'NOT ' : ''}${which ? 'TRUE' : 'FALSE'})", of: { (a.of(it) == which) != not })
                    default: return new Condition(text: "(CASE WHEN $a.text THEN $b.text ELSE amount > 40 END)", of: { a.of(it) ? b.of(it) : it.amount > 40 })
                }
            }
            String column = r.nextInt(4) == 0 ? 'tag' : 'town'
            def on = { Closure<Boolean> test -> { Map row -> row[column] == null ? null : test.call((String) row[column]) } }
            switch (r.nextInt(9)) {
                case 0: return new Condition(text: "$column LIKE 'Ba%'", of: on { it.startsWith('Ba') })
                case 1: return new Condition(text: "$column NOT LIKE '%r'", of: on { !it.endsWith('r') })
                case 2: return new Condition(text: "$column = 'Bath'", of: on { it == 'Bath' })
                case 3: return new Condition(text: "$column <> 'x'", of: on { it != 'x' })
                case 4: return new Condition(text: "$column IN ('Ayr', 'xz', '')", of: on { it in ['Ayr', 'xz', ''] })
                case 5: return new Condition(text: "$column IS NULL", of: { it[column] == null })
                case 6: return new Condition(text: "$column IS NOT NULL", of: { it[column] != null })
                case 7: return new Condition(text: 'size > 4', of: { it.size == null ? null : it.size > 4 })
                default:
                    int most = r.nextInt(100)
                    return new Condition(text: "amount < $most", of: { it.amount < most })
            }
        }
    }

    static List<Map<String, Object>> joined(String table, String left, String right, boolean outer) {
        def other = (table == 'shops' ? shops : offers).groupBy { it[right] }
        sales.collectMany { s ->
            def found = s[left] == null ? null : other[s[left]]
            found ? found.collect { it + s } : outer ? [s] : []
        }
    }

    /** {@code n} conditions over each join, as a filter and as a sum's; whether a kernel ran on the backend asked for */
    static int check(Backend backend, int n, long seed) {
        int kernels = 0
        JOINS.each { String join, List about ->
            [false, true].each { boolean outer ->
                def rows = joined(about[0], about[1], about[2], outer)
                String from = "FROM sales ${outer ? 'LEFT ' : ''}JOIN $join"
                n.times { int i ->
                    def c = Condition.random(new Random(seed + i), 3)
                    def right = rows.findAll { c.of(it) }
                    String q = "SELECT COUNT(*) AS n, SUM(amount) AS s $from WHERE $c.text"
                    def got = sql.execute(q, backend)
                    assert got.rows == [[(long) right.size(), right ? right*.amount.sum() as long : null]] : "$q\n${got.plan.explain()}"
                    q = "SELECT SUM(CASE WHEN $c.text THEN amount ELSE 0 END) AS s, COUNT(*) AS n $from"
                    assert sql.execute(q, backend).rows == [[right*.amount.sum(0) as long, (long) rows.size()]] : q
                    if (got.profile.any { it.contains("on $backend.name") }) kernels++
                }
            }
        }
        kernels
    }

    @Test
    void randomConditions() {
        check(new CpuBackend(), Integer.getInteger('xolve.random', 60), Long.getLong('xolve.seed', 1L))
    }

    /** what a row with no match is: its town is NULL, though no row of the table has that answer */
    @Test
    void rowsWithoutAMatch() {
        def run = { String where -> sql.execute("SELECT COUNT(*) AS n FROM sales LEFT JOIN shops ON shop = id WHERE $where", new CpuBackend()).rows[0][0] }
        def rows = joined('shops', 'shop', 'id', true)
        long unmatched = rows.count { !it.containsKey('town') }, none = rows.count { it.town == null }
        assert unmatched > 500 && none > unmatched
        assert run('town IS NULL') == none
        assert run('town IS NULL OR amount < 0') == none
        assert run('NOT (town IS NOT NULL AND amount >= 0)') == none
        assert run("(town = 'Ayr' OR amount < 0) IS NOT TRUE") == rows.count { it.town != 'Ayr' }
        assert run("NOT (town = 'Ayr') OR amount < 0") == rows.count { it.town != null && it.town != 'Ayr' }
    }

    /** the test is worked out for each of the table's rows, not for each sale: the filter is one kernel with the join */
    @Test
    void aKernelReadsTheAnswers() {
        def r = sql.execute("SELECT COUNT(*) AS n FROM sales LEFT JOIN shops ON shop = id WHERE town LIKE 'Ba%' OR amount > 90", new CpuBackend())
        assert !r.profile.any { it.contains('StringPredicates') } : r.profile
    }

    /** the same on the GPU: gradle :xolve-sql:testJoinedGpu */
    static void main(String[] args) {
        dir = Files.createTempDirectory('xolve-joined')
        tables()
        int kernels = check(new xolve.exec.TornadoBackend(minCostForGpu: 0), 25, 500L)
        println "conditions over joins on the GPU: ${25 * 8} filters, $kernels of them with a kernel there, all right"
        assert kernels > 100
        System.exit(0)
    }
}
