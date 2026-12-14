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

import xolve.Query

import java.nio.file.Files

/** What exact amounts cost: the same numbers as DECIMAL, DOUBLE and REAL columns, through the same queries. */
class DecimalColumnsBench {
    static void main(String[] args) {
        def opts = args.collectEntries { it.split('=', 2).toList() }
        int n = (opts.rows ?: '4000000') as int
        def dir = Files.createTempDirectory('xolve-decimal-bench')
        def random = new Random(1)
        def rows = (0..<n).collect { int i -> int p = random.nextInt(10_000_000), d = random.nextInt(11); [k: random.nextInt(8), o: random.nextInt(500_000), p: p, d: d] }
        def types = [DECIMAL: ['int64 price (DECIMAL(12,2))', 'int32 disc (DECIMAL(4,2))'], DOUBLE: ['double price', 'double disc'], REAL: ['float price', 'float disc']]
        def sql = new XolveSql()
        types.each { String t, List<String> columns ->
            def file = dir.resolve("${t}.parquet")
            def schema = org.apache.parquet.schema.MessageTypeParser.parseMessageType("message m { required int32 k; required int32 o; required ${columns[0]}; required ${columns[1]}; }")
            def factory = new org.apache.parquet.example.data.simple.SimpleGroupFactory(schema)
            org.apache.parquet.hadoop.example.ExampleParquetWriter.builder(new org.apache.parquet.io.LocalOutputFile(file)).withConf(new org.apache.parquet.conf.PlainParquetConfiguration()).withType(schema).build().withCloseable { w ->
                rows.each { r ->
                    def g = factory.newGroup().append('k', (int) r.k).append('o', (int) r.o)
                    if (t == 'DECIMAL') g.append('price', (long) r.p).append('disc', (int) r.d)
                    else if (t == 'DOUBLE') g.append('price', r.p / 100d).append('disc', r.d / 100d)
                    else g.append('price', (float) (r.p / 100d)).append('disc', (float) (r.d / 100d))
                    w.write(g)
                }
            }
            sql.table("as_$t".toString(), file)
        }
        def exact = rows.sum { BigDecimal.valueOf((r(it.p)) * (100 - it.d), 4) } as BigDecimal
        rows = null
        def queries = ['total of price * (1 - disc)': 'SELECT SUM(price * (1 - disc)) FROM %s', 'two sums, 8 groups': 'SELECT k, SUM(price), SUM(price * (1 - disc)) FROM %s GROUP BY k',
                       'a sum, 500,000 groups': 'SELECT o, SUM(price) FROM %s GROUP BY o HAVING SUM(price) > 1e7', 'a sum of 3%': 'SELECT SUM(price) FROM %s WHERE price > 97000.5 AND disc >= 0.01', 'top 10': 'SELECT o, price FROM %s ORDER BY price DESC LIMIT 10']
        println "${String.format('%,d', n)} rows, best of 7, ms, on ${Query.backend('auto').name}"
        println 'query'.padRight(30) + types.keySet().collect { it.padLeft(10) }.join('')
        queries.each { String name, String q ->
            println name.padRight(30) + types.keySet().collect { t ->
                def text = String.format(q, "as_$t")
                def best = (1..7).collect { long at = System.nanoTime(); sql.execute(text); (System.nanoTime() - at) / 1e6 }.min()
                String.format('%10.0f', best as double)
            }.join('')
        }
        println "the first total is ${exact.toPlainString()}: " + types.keySet().collect { t -> "$t ${new BigDecimal(sql.execute("SELECT SUM(price * (1 - disc)) FROM as_$t".toString()).rows[0][0] as double).setScale(4, java.math.RoundingMode.HALF_EVEN)}" }.join(', ')
        dir.toFile().deleteDir()
    }

    private static long r(Object v) { ((Number) v).longValue() }
}
