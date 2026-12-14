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

import xolve.exec.CpuBackend
import xolve.sql.XolveSql

import java.nio.file.Files
import java.nio.file.Path

/**
 * Some of TPC-H's queries by Xolve SQL, and with jitSQL for their GROUP BYs, over the same files.
 * {@code dir=} has a directory (or a file) for each table, with DECIMAL prices: lineitem, orders, customer, part.
 */
class JitsqlBench {
    static final String REVENUE = 'l_extendedprice * (1 - l_discount)'
    static final Map<String, String> QUERIES = [
            q1 : "SELECT l_returnflag, l_linestatus, SUM(l_quantity) AS qty, SUM(l_extendedprice) AS base, SUM($REVENUE) AS disc, SUM($REVENUE * (1 + l_tax)) AS charge, AVG(l_quantity) AS aq, AVG(l_extendedprice) AS ap, AVG(l_discount) AS ad, COUNT(*) AS n FROM lineitem WHERE l_shipdate <= DATE '1998-09-02' GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus",
            q3 : "SELECT l_orderkey, SUM($REVENUE) AS revenue, o_orderdate, o_shippriority FROM customer, orders, lineitem WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15' GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER BY revenue DESC, o_orderdate LIMIT 10",
            q6 : "SELECT SUM(l_extendedprice * l_discount) AS revenue FROM lineitem WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24",
            q12: "SELECT l_shipmode, SUM(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high, SUM(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low FROM orders, lineitem WHERE o_orderkey = l_orderkey AND l_shipmode IN ('MAIL', 'SHIP') AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate AND l_receiptdate >= DATE '1994-01-01' AND l_receiptdate < DATE '1995-01-01' GROUP BY l_shipmode ORDER BY l_shipmode",
            q14: "SELECT 100.00 * SUM(CASE WHEN p_type LIKE 'PROMO%' THEN $REVENUE ELSE 0 END) / SUM($REVENUE) AS promo FROM lineitem, part WHERE l_partkey = p_partkey AND l_shipdate >= DATE '1995-09-01' AND l_shipdate < DATE '1995-10-01'",
            'many groups': 'SELECT l_orderkey, SUM(l_quantity) AS s FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 300 ORDER BY l_orderkey'].collectEntries { k, v -> [k, v.toString()] } as Map<String, String>

    static void main(String[] args) {
        def options = args.collectEntries { it.split('=', 2) as List } as Map<String, String>
        if (!options.dir) throw new IllegalArgumentException('-Pargs="dir=/path/to/tpch [modes=cpu,cpu_resident] [runs=9]": the tables\' Parquet files, a directory for each')
        int runs = (options.runs ?: 9) as int
        def tables = { XolveSql sql ->
            ['lineitem', 'orders', 'customer', 'part'].each { String t -> if (Files.exists(Path.of(options.dir, t))) sql.table(t, Path.of(options.dir, t)) }
            sql
        }
        def plain = tables(new XolveSql())
        def modes = (options.modes ?: 'cpu,cpu_resident').tokenize(',')
        println "ms, the median of $runs runs after $runs to warm up, from SQL text to rows; in brackets, the first run"
        QUERIES.each { String name, String q ->
            def (double xolve, List want) = time(plain, q, runs)
            print String.format('%-12s xolve %6.0f', name, xolve)
            modes.each { String mode ->
                new JitsqlEngine(mode).withCloseable { JitsqlEngine engine ->
                    def (double ms, List got, double first, String why) = time(tables(new XolveSql()).aggregates(engine), q, runs)
                    if (got != want) throw new IllegalStateException("$name in $mode: ${got.take(3)}, not ${want.take(3)}")
                    print String.format('   %s %6.0f (%.0f)%s', mode, ms, first, why ? " [$why]" : '')
                }
            }
            println()
        }
    }

    private static List time(XolveSql sql, String q, int runs) {
        XolveSql.SqlResult r = null
        List<Double> ms = (1..2 * runs).collect {
            long start = System.nanoTime()
            r = sql.execute(q, new CpuBackend())
            (System.nanoTime() - start) / 1e6d
        }
        [ms.drop(runs).sort()[runs.intdiv(2)], r.rows, ms[0], r.plan.describe.find { it.startsWith('not jitSQL') || it.contains('failed') }]
    }
}
