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
package xolve

import xolve.exec.CpuBackend
import xolve.expr.ExprParser
import xolve.expr.StrPred
import xolve.expr.StringMatcher
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.time.LocalDate

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * String predicates and DATE columns: each filter gives the rows plain Groovy picks from the same
 * seeded rows, string predicates combine with numeric ones in one kernel (AND, OR, NOT, CASE), a
 * string column's NULLs follow SQL, string statistics prune row groups, and a DATE column is
 * compared, grouped and returned as a date.
 */
class StringsAndDatesTest {
    @TempDir
    static Path dir
    static Path sales, sorted, dated
    static List<Map<String, Object>> rows
    static final int N = 60_000

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, N, 1, 7, 128 * 1024)
        rows = SalesData.rows(N, 7, 0).toList()

        // one file per category, in order: string statistics can rule files out
        sorted = dir.resolve('sorted')
        java.nio.file.Files.createDirectories(sorted)
        rows.groupBy { it.category }.each { String c, List<Map<String, Object>> rs ->
            JoinTest.write(sorted.resolve("${c}.parquet"), 'message t { required int32 id; required binary category (UTF8); optional binary review (UTF8); }',
                    rs.collect { [id: it.id, category: it.category, review: it.review] as Map<String, Object> })
        }

        // orders with a DATE column, a day count since 1970-01-01
        dated = dir.resolve('dated.parquet')
        def start = LocalDate.of(2026, 1, 1)
        JoinTest.write(dated, 'message t { required int32 id; optional int32 day (DATE); required float amount; }',
                (0..<1000).collect { int i ->
                    [id: i, day: i % 17 == 0 ? null : (Object) (int) start.plusDays(i % 90).toEpochDay(), amount: (float) (i % 50)] as Map<String, Object>
                })
    }

    static List<Integer> ids(String filter, Path p = sales) {
        Query.parquet(p).filter(filter).project(id: 'id').execute(new CpuBackend()).rows.collect { it.id as int }.sort()
    }

    static List<Integer> expected(Closure<Boolean> keep) {
        rows.findAll { keep(it) }.collect { it.id as int }.sort()
    }

    @Test
    void stringPredicatesPickTheRowsGroovyDoes() {
        def cases = [
                "category == 'books'"                         : { Map r -> r.category == 'books' },
                "category != 'books'"                         : { Map r -> r.category != 'books' },
                "category < 'games'"                          : { Map r -> r.category < 'games' },
                "category >= 'music'"                         : { Map r -> r.category >= 'music' },
                "'toys' == category"                          : { Map r -> r.category == 'toys' },
                "category in ['books', 'toys', 'nothing']"    : { Map r -> r.category in ['books', 'toys'] },
                "category.startsWith('g')"                    : { Map r -> r.category.startsWith('g') },
                "category.endsWith('en')"                     : { Map r -> r.category.endsWith('en') },
                "category.contains('oo')"                     : { Map r -> r.category.contains('oo') },
                "category.like('_u%c')"                       : { Map r -> r.category ==~ /.u.*c/ },
                "review == null"                              : { Map r -> r.review == null },
                "review != null && price > 100"               : { Map r -> r.review != null && r.price > 100 },
                // NULL reviews: neither = nor <> holds, as in SQL
                "review == 'Broke after a week'"              : { Map r -> r.review == 'Broke after a week' },
                "review != 'Broke after a week'"              : { Map r -> r.review != null && r.review != 'Broke after a week' },
                "!(review == 'Broke after a week')"           : { Map r -> r.review != null && r.review != 'Broke after a week' },
                // with numbers, in one kernel
                "category == 'books' && price > 150"          : { Map r -> r.category == 'books' && r.price > 150 },
                "category == 'books' || price > 199"          : { Map r -> r.category == 'books' || r.price > 199 },
                "!(category == 'books') && region == 3"       : { Map r -> r.category != 'books' && r.region == 3 },
                "(category == 'toys' ? price : 0) > 190"      : { Map r -> r.category == 'toys' && r.price > 190 },
        ]
        cases.each { String filter, Closure<Boolean> keep ->
            assert ids(filter) == expected(keep), filter
        }
    }

    @Test
    void stringsGroupedAndProjected() {
        def r = Query.parquet(sales).filter("category in ['books', 'garden'] && qty != null")
                .project(region: 'region', revenue: 'price * qty', isBooks: "category == 'books' ? 1 : 0")
                .aggregate(['region'], sum('revenue'), sum('isBooks'), count())
                .execute(new CpuBackend()).rows.sort { it.region }
        def groups = rows.findAll { it.category in ['books', 'garden'] && it.qty != null }.groupBy { it.region }
        assert r.size() == groups.size()
        r.each { Map g ->
            def rs = groups[g.region as int]
            assert g.count == rs.size()
            assert g.sum_isBooks as double == rs.count { it.category == 'books' } as double
            double revenue = rs.sum { (double) ((it.price as float) * (it.qty as float)) } as double
            assert Math.abs((g.sum_revenue as double) - revenue) <= 1e-4 * revenue
        }
        // the profile shows the host step, evaluated once per distinct string (the scan's codes)
        def profile = Query.parquet(sales).filter("category == 'books'").aggregate([], count()).execute(new CpuBackend()).profile.join('\n')
        assert profile.contains('StringPredicates') && profile =~ /[1-9][\d,]* rows by code/
    }

    /** by code and row by row (what isn't dictionary encoded, or is another function's), against plain Groovy */
    @Test
    void functionsOfStrings() {
        def q = { -> Query.parquet(sales).substring('two', 'category', 2, 2).length('n', 'review').upper('u', 'two').trim('t', 'review') }
        def out = q().project(id: 'id', two: 'two', n: 'n', u: 'u', t: 't').execute(new CpuBackend()).rows
        out.eachWithIndex { Map r, int i ->
            String c = rows[i].category, v = rows[i].review
            assert r.id == rows[i].id && r.two == c.substring(1, 3) && r.u == c.substring(1, 3).toUpperCase() && r.n == v?.length() && r.t == v?.trim()
        }
        assert out.size() == N
        def long_ = q().filter('n > 8 && price > 20').aggregate(['two'], count(), sum('n')).execute(new CpuBackend()).rows.sort { it.two }
        def expected = rows.findAll { it.review != null && it.review.length() > 8 && it.price > 20f }.groupBy { it.category.substring(1, 3) }.sort()
        assert long_*.two == expected.keySet().toList() && long_*.count == expected.values()*.size()
        assert long_.collect { it.sum_n as long } == expected.values().collect { it.sum { r -> r.review.length() } as long }
        assert q().execute(new CpuBackend()).profile.findAll { it.contains('StringFunction') }.size() == 4
    }

    @Test
    void stringStatisticsPruneFiles() {
        def r = Query.parquet(sorted).filter("category == 'music'").aggregate([], count()).execute(new CpuBackend())
        assert r.rows[0].count == rows.count { it.category == 'music' }
        def scan = r.profile.find { it.contains('ParquetScan') }
        assert scan =~ /6 of 7 row group\(s\) pruned/
        def like = Query.parquet(sorted).filter("category.startsWith('ga')").aggregate([], count()).execute(new CpuBackend())
        assert like.rows[0].count == rows.count { it.category.startsWith('ga') }
        assert like.profile.find { it.contains('ParquetScan') } =~ /5 of 7 row group\(s\) pruned/
    }

    @Test
    void theMatcherOrdersByCodePoints() {
        // UTF-8 bytes, unsigned: 'é' (U+00E9) after 'z', and a supplementary character after both
        def lt = { String a, String b -> new StringMatcher(new StrPred('c', '<', [b])).testValue(a) }
        assert lt('z', 'é') && lt('é', '😀') && !lt('😀', '�')
        assert new StringMatcher(new StrPred('c', 'like', ['50\\%%'])).testValue('50% off')
        assert !new StringMatcher(new StrPred('c', 'like', ['50\\%%'])).testValue('500 off')
        assert new StringMatcher(new StrPred('c', '==', ['a'])).testValue(null) == null
        // a string compared with anything but a column is refused, with the reason
        try { ExprParser.parse("price + 'x' > 2"); assert false } catch (IllegalArgumentException e) { assert e.message.contains('strings') || e.message.contains('string') }
    }

    @Test
    void datesAreComparedGroupedAndReturned() {
        def start = LocalDate.of(2026, 1, 1)
        def all = (0..<1000).collect { int i -> [id: i, day: i % 17 == 0 ? null : start.plusDays(i % 90), amount: (float) (i % 50)] }
        def r = Query.parquet(dated).filter("day >= date('2026-02-01') && day < date('2026-03-01')").project(id: 'id', day: 'day')
                .execute(new CpuBackend()).rows
        def want = all.findAll { it.day != null && !it.day.isBefore(LocalDate.of(2026, 2, 1)) && it.day.isBefore(LocalDate.of(2026, 3, 1)) }
        assert r.collect { it.id }.sort() == want.collect { it.id }.sort()
        assert r.every { it.day instanceof LocalDate }
        // grouped by day: the key stays a date
        def byDay = Query.parquet(dated).filter("day < date('2026-01-04')").aggregate(['day'], sum('amount'), count())
                .execute(new CpuBackend()).rows.sort { it.day }
        assert byDay*.day == [start, start.plusDays(1), start.plusDays(2)]
        assert byDay*.count == [0, 1, 2].collect { int d -> all.count { it.day == start.plusDays(d) } }
        // a closure's LocalDate local is a DATE literal
        def from = LocalDate.of(2026, 3, 20)
        assert ExprParser.parse('day >= from', [from: from]).toString() == "(day >= ${from.toEpochDay()}:int)"
        // IS NULL on a DATE column is the kernel's own
        assert Query.parquet(dated).filter('day == null').aggregate([], count()).execute(new CpuBackend()).rows[0].count == all.count { it.day == null }
    }
}
