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
import xolve.exec.TornadoBackend

import java.nio.file.Path

class ExplainTest {
    @TempDir
    static Path dir
    static XolveSql sql

    @BeforeAll
    static void write() {
        def sales = dir.resolve('sales.parquet'), items = dir.resolve('items.parquet')
        XolveSqlTest.write(sales, 'message m { required int32 region; required int32 item; required float price; required double tax; required int64 cents; required binary kind (UTF8); }',
                (0..<2_000).collect { [region: it % 5, item: it * 7, price: it / 8f as float, tax: it / 100d, cents: (long) it, kind: "k${it % 3}".toString()] as Map<String, Object> })
        XolveSqlTest.write(items, 'message m { required int32 id; required float weight; }', (0..<50).collect { [id: it * 7, weight: (float) it] as Map<String, Object> })
        sql = new XolveSql().table('sales', sales).table('items', items)
    }

    /** TornadoVM's rules of placement, with no device to bind to */
    static TornadoBackend device(Map options = [:]) { new TornadoBackend([minCostForGpu: 0] + options) }

    /** without the numbers the planner gives its columns, new ones each time */
    private static String plain(String plan) { plan.replaceAll(/\b([aesd])\d+\b/, '$1') }

    /** the line of a plan's placements that has this in it */
    private static String line(String q, String what, Backend b = device()) {
        def text = sql.explain(q, b)
        def runs = text.substring(text.indexOf('\nRuns on ')).readLines()
        def found = runs.find { it.contains(what) }
        assert found != null, text
        found
    }

    /** what is in the line of the kernel or the GROUP BY, for each query: why it is where it is */
    static final Map<String, List<String>> REASONS = [
            'SELECT region, SUM(price) FROM sales WHERE price > 20 GROUP BY region': ['FusedAggregate', ': on the device'],
            'SELECT price FROM sales WHERE price > 20': ['FilterProject', ': on the device'],
            'SELECT region, SUM(price * tax) FROM sales GROUP BY region': ['FilterProject', 'on the CPU: it computes in DOUBLE, and the device has no fp64'],
            'SELECT region, SUM(tax) FROM sales GROUP BY region': ['HashAggregate', 'on the JVM, not fused into a kernel: a kernel adds up in float, and it aggregates DOUBLEs'],
            'SELECT region, SUM(cents * 2) FROM sales GROUP BY region': ['HashAggregate', 'SUM((cents * 2:long)) of whole numbers could pass the 2^24'],
            'SELECT region, SUM(item) FROM sales GROUP BY region': ['HashAggregate', 'SUM(item) of whole numbers could pass the 2^24'],
            "SELECT region, COUNT(*) FROM sales WHERE kind = 'k1' GROUP BY region": ['HashAggregate', 'not fused into a kernel: the query tests kind, a string, before it'],
            "SELECT COUNT(*) FROM sales WHERE kind = 'k1'": ['StringPredicates', 'on the JVM, as kernels read numbers'],
            'SELECT kind, COUNT(*) FROM sales GROUP BY kind': ['HashAggregate', "the key kind isn't an INTEGER column"],
            'SELECT region, item, COUNT(*) FROM sales GROUP BY region, item': ['HashAggregate', '2 keys'],
            'SELECT item, COUNT(*) FROM sales GROUP BY item': ['HashAggregate', 'item ranges over 13,994 values, and a kernel has a slot for each, up to 4,097'],
            'SELECT region * 2, COUNT(*) FROM sales GROUP BY region * 2': ['HashAggregate', 'the key is computed'],
            'SELECT region, STDDEV(price) FROM sales GROUP BY region': ['HashAggregate', 'a variance or standard deviation is worked out in double'],
            'SELECT SIN(price) FROM sales': ['FilterProject', 'on the CPU: it calls SIN, whose device result may differ'],
            'SELECT SQRT(price) FROM sales': ['FilterProject', 'on the CPU: it computes in DOUBLE, and the device has no fp64'],
            'SELECT POWER(price, 0.5) FROM sales': ['FilterProject', 'on the CPU: it calls POW, whose device result may differ'],
            'SELECT ROUND(price, 1) FROM sales': ['FilterProject', 'on the CPU: it calls a function only the CPU has'],
            'SELECT region, kind FROM sales': ['ParquetScan', 'on the JVM']]

    @Test
    void saysWhereAndWhy() {
        REASONS.each { String q, List<String> says ->
            def got = line(q, says[0])
            assert got.contains(says[1]), "$q: $got"
        }
        assert line('SELECT price * 2 FROM sales', 'FilterProject', device(minCostForGpu: 40)) =~ /on the CPU: it is cheap, at a cost of \d+ a row: below 40/
        assert line('SELECT SIN(price) FROM sales', 'FilterProject', device(allowDrift: true)).contains('DOUBLE')          // the next reason
        assert line('SELECT item FROM sales WHERE item > 99999', 'ParquetScan').contains('1 of 1 row group(s) pruned by statistics')
        // the backend asked for, with nothing to add
        def cpu = sql.explain('SELECT price FROM sales WHERE price > 20 ORDER BY price', new CpuBackend())
        assert cpu.contains('Runs on the CPU') && cpu.contains(']: on the CPU\n') && cpu.endsWith("then, over the result's rows, on the JVM: order by price ASC")
    }

    @Test
    void aJoinsTableIsntBuilt() {
        def q = 'SELECT s.region, SUM(s.price * i.weight) FROM sales s JOIN (SELECT id, weight FROM items WHERE weight > 3) i ON s.item = i.id GROUP BY s.region'
        def plan = sql.plan(q)
        def text = plan.explain(device())
        assert text.contains('FusedAggregate[filter match(items on item)') && text.contains('items, built into a table first (here taken to have one row for each id):\n    FilterProject[filter (weight > 3.0)]: on the device')
        // and explaining it leaves nothing behind for the run
        def rows = { List l -> l.toSorted { it[0] } }, out = []
        XolveSql.run(plan, new CpuBackend(), { Object[] r -> out << r.toList() } as java.util.function.Consumer<Object[]>)
        assert rows(out) == rows(sql.execute(q, new CpuBackend()).rows) && out.size() == 5
        // the DSL's, whose build side says which columns it has
        def dsl = { xolve.Query.parquet(dir.resolve('sales.parquet')).join(xolve.Query.parquet(dir.resolve('items.parquet')), on: [item: 'id']).project(x: 'price * weight') }
        assert dsl().explain(device()) =~ /(?s)^on tornado.*FilterProject.*: on the device.*items, built into a table first/
        def both = dsl()
        assert both.explain(new CpuBackend()) && both.execute(new CpuBackend()).rows.size() == 50
    }

    @Test
    void asAStatement() {
        ['EXPLAIN ', 'explain plan for\n ', ' Explain Plan For '].each { String how ->
            def r = sql.execute(how + 'SELECT region, SUM(price) FROM sales GROUP BY region', new CpuBackend())
            assert r.columns == ['PLAN'] && plain(r.rows*.get(0).join('\n')) == plain(sql.explain('SELECT region, SUM(price) FROM sales GROUP BY region', new CpuBackend()))
        }
        assert sql.parameterTypes('EXPLAIN SELECT region FROM sales WHERE price > ?')*.name() == ['REAL']
    }

    @Test
    void aQueryThatWouldBeRefused() {
        def q = 'SELECT cents * cents * cents * cents * cents * cents * 1000000 FROM sales'
        assert sql.explain(q, device()).readLines().last().startsWith("Doesn't run: whole-number arithmetic that might not fit")
        org.junit.jupiter.api.Assertions.assertThrows(RexToXolve.Refused) { sql.execute(q, new CpuBackend()) }
    }

    /** with a device: ./gradlew :xolve-sql:testExplainGpu. What a plan says is what the profile then says happened */
    static void main(String[] args) {
        dir = java.nio.file.Files.createTempDirectory('xolve-explain')
        write()
        assert TornadoBackend.available()
        int kernels = 0, onDevice = 0
        [0, 40].each { int cost ->
            REASONS.keySet().each { String q ->
                def b = new TornadoBackend(minCostForGpu: cost)
                def text = plain(sql.explain(q, b))
                def said = text.substring(text.indexOf('\nRuns on ')).readLines()*.trim().findAll { it.contains(']: on the CPU') || it.contains(']: on the device') }
                def profile = sql.execute(q, b).profile.collect { plain(it).trim() }
                said.each { String l ->
                    def (String name, String where) = [l.substring(0, l.lastIndexOf(']: on the ') + 1), l.substring(l.lastIndexOf(']: on the ') + 10)]
                    def ran = profile.find { it.startsWith(name) }
                    boolean device = where.startsWith('device')
                    assert ran != null && ran.contains(device ? ' on tornado' : ' on cpu ('), "$q: $l, but ${ran ?: profile}"
                    kernels++
                    if (device) onDevice++
                }
            }
        }
        assert onDevice > 0 && onDevice < kernels
        println "EXPLAIN: ${kernels} kernels ran where their plans said, ${onDevice} of them on the device"
    }
}
