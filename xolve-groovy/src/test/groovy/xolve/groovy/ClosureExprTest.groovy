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
package xolve.groovy

import xolve.Query
import xolve.expr.ClosureSource
import xolve.expr.Expr
import xolve.expr.ExprParser
import xolve.io.ParquetFiles
import org.codehaus.groovy.control.MultipleCompilationErrorsException
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.avg
import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum
import static org.junit.jupiter.api.Assertions.assertEquals
import static org.junit.jupiter.api.Assertions.assertThrows
import static org.junit.jupiter.api.Assertions.assertTrue

/**
 * Closures as Xolve expressions: each closure query here has the same expressions, and the same
 * rows, as the string form EXAMPLES.md writes. This test is compiled with xolve-groovy's transform on.
 */
class ClosureExprTest {
    @TempDir static Path dir
    static Path sales

    @BeforeAll
    static void data() {
        def schema = ParquetFiles.schema('''message sales {
            required binary region (UTF8); required double price; optional int32 qty; required double tax;
            required double weight; required int32 stars; }''')
        def rnd = new Random(7)
        def rows = (0..<2000).collect { int i ->
            [region: ['north', 'south', 'east'][i % 3], price: rnd.nextInt(5000) / 100.0d,
             qty: i % 11 == 0 ? null : rnd.nextInt(20), tax: 0.1d, weight: rnd.nextInt(30) / 10.0d, stars: 1 + i % 5]
        }
        sales = ParquetFiles.write(dir.resolve('sales.parquet'), schema, rows.iterator())
    }

    private static List<Expr> exprs(Query q) {
        q.@steps.collectMany { Map s -> s.kind == 'filter' ? [s.expr] : s.kind == 'project' ? ((Map) s.exprs).values() as List : [] } as List<Expr>
    }

    private static void same(Query closures, Query strings) {
        assertEquals(exprs(strings), exprs(closures))
        assertEquals(strings.execute(xolve.exec.CpuBackend.newInstance()).rows.toSet(),
                     closures.execute(xolve.exec.CpuBackend.newInstance()).rows.toSet())
    }

    @Test
    void theFirstExampleBothWays() {
        same(Query.parquet(sales)
                  .filter { price > 20 && qty != null }
                  .project(region: 'region',
                           revenue: { price * qty * (1 + tax) },
                           discounted: { qty >= 10 ? price * qty * 0.9 : price * qty },
                           oddRatio: { sqrt(price) / (qty - 5) })
                  .aggregate(['region'], sum('revenue'), avg('discounted'), count(), count('oddRatio')),
             Query.parquet(sales)
                  .filter('price > 20 && qty != null')
                  .project(region: 'region',
                           revenue: 'price * qty * (1 + tax)',
                           discounted: 'qty >= 10 ? price * qty * 0.9 : price * qty',
                           oddRatio: 'sqrt(price) / (qty - 5)')
                  .aggregate(['region'], sum('revenue'), avg('discounted'), count(), count('oddRatio')))
    }

    @Test
    void moreFilters() {
        same(Query.parquet(sales).filter { weight > 1 }, Query.parquet(sales).filter('weight > 1'))
        same(Query.parquet(sales).filter { stars <= 3 }, Query.parquet(sales).filter('stars <= 3'))
        same(Query.parquet(sales).filter { !(price < 5) || qty == null }, Query.parquet(sales).filter('!(price < 5) || qty == null'))
        same(Query.parquet(sales).filter {
                 price > 10 &&
                 stars >= 2
             },
             Query.parquet(sales).filter('price > 10 && stars >= 2'))
    }

    @Test
    void capturedLocalsAreValuesNotColumns() {
        def min = 20
        double cap = 30.5
        same(Query.parquet(sales).filter { price > min && price <= cap }, Query.parquet(sales).filter('price > 20 && price <= 30.5'))
        // read where the closure is made
        def q = Query.parquet(sales).filter { price > min }
        min = 45
        assertEquals([ExprParser.parse('price > 20')], exprs(q))
    }

    @Test
    void aCapturedStringIsAStringPredicateAndRefusedElsewhereWithItsPlace() {
        def r = 'books'
        assertEquals([ExprParser.parse("category == 'books' && price > 20")], exprs(Query.parquet(sales).filter { category == r && price > 20 }))
        def e = assertThrows(IllegalArgumentException) { Query.parquet(sales).filter { price * r > 1 } }
        assertTrue(e.message.startsWith('ClosureExprTest.groovy:'), e.message)
        assertTrue(e.message.contains("can only be compared with a column"), e.message)
    }

    @Test
    void otherFiltersAreUnchanged() {
        assertEquals([3, 4], [1, 2, 3, 4].stream().filter { it > 2 }.toList())
        assertEquals([4], [1, 2, 3, 4].stream().filter { int x -> x > 3 }.toList())
    }

    @Test
    void aClosureNotWrittenAtTheCallHasNoSource() {
        def c = { price > 1 }
        def e = assertThrows(IllegalArgumentException) { Query.parquet(sales).filter(c) }
        assertTrue(e.message.contains('compile it with xolve-groovy'), e.message)
    }

    @Test
    void aQueryChainGetsCompileErrors() {
        def shell = new GroovyShell(getClass().classLoader)
        [['Query.parquet("x").filter { price.abs() > 1 }', 'Unsupported call'],
         ['Query.parquet("x").filter { p -> p.price > 1 }', 'takes no parameters'],
         ['Query.parquet("x").filter { def a = 1; price > a }', 'a single expression'],
         ['Query.parquet("x").project(v: { price ?: 0 })', '?: is not supported']].each { String code, String reason ->
            def e = assertThrows(MultipleCompilationErrorsException) { shell.parse("import xolve.Query\n$code") }
            assertTrue(e.message.contains("Not a Xolve expression: ") && e.message.contains(reason), e.message)
        }
        // not plainly a query: compiles, and says why if it ever reaches Xolve
        def script = shell.parse('def run(q) { q.filter { price.abs() > 1 } }; this')
        def e = assertThrows(IllegalArgumentException) { script.run().run(Query.parquet(sales)) }
        assertTrue(e.message.contains('Unsupported call'), e.message)
    }

    @Test
    void staticallyCompiledQueries() {
        def shell = new GroovyShell(getClass().classLoader)
        def q = shell.evaluate('''import xolve.Query
            @groovy.transform.CompileStatic
            Query q(Object file, int min) { Query.parquet(file).filter { price > min && qty != null }.project(v: { price * qty }) }
            this''').q(sales, 20)
        assertEquals([ExprParser.parse('price > 20 && qty != null'), ExprParser.parse('price * qty')], exprs((Query) q))
    }

    @Test
    void aScriptsBindingVariablesAreValuesAsGroovyReadsThem() {
        def binding = new Binding(file: sales)
        def shell = new GroovyShell(getClass().classLoader, binding)
        // a binding variable (as in a notebook cell), not a local: a value, and the other names columns
        def q = shell.evaluate('''import xolve.Query
            min = 20
            Query.parquet(file).filter { price > min && qty != null }''')
        assertEquals([ExprParser.parse('price > 20 && qty != null')], exprs((Query) q))
        // labelled closures too, read where they are made
        def tagged = shell.evaluate('''import xolve.Query
            min = 30
            def run(q) { q.filter { price > min } }
            run(Query.parquet(file))''')
        assertEquals([ExprParser.parse('price > 30')], exprs((Query) tagged))
        // a binding variable that isn't a number, under a column's name, is an error, not a swap
        def e = assertThrows(IllegalArgumentException) {
            shell.evaluate('''import xolve.Query
                price = 'cheap'
                Query.parquet(file).filter { price > 1 }''')
        }
        assertTrue(e.message.contains('can only be compared with a column'), e.message)
    }

    @Test
    void theTagKeepsTheTextAsWritten() {
        def q = Query.parquet(sales).filter { price > 20 && qty != null }
        assertEquals([ExprParser.parse('price > 20 && qty != null')], exprs(q))
        def c = { stars > 1 }
        assertEquals(null, ClosureSource.of(c))
    }
}
