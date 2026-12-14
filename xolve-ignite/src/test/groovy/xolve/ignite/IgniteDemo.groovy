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

import groovy.transform.CompileStatic
import org.apache.ignite.Ignite
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.configuration.SqlConfiguration
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration
import org.apache.ignite.lang.IgniteCallable
import org.apache.ignite.resources.IgniteInstanceResource

import java.util.function.Consumer

/**
 * A GROUP BY over a cache on three nodes, each a JVM of its own on this machine: by Ignite's two SQL
 * engines, and by Xolve on each node with the parts merged. Also the scan alone, which is what turning
 * rows into columns costs. Usage: IgniteDemo [rows=N] [nodes=N] [threads=N] [runs=N]
 */
class IgniteDemo {
    static void main(String[] argv) {
        def o = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (o.rows ?: '3000000') as int, nodes = (o.nodes ?: '3') as int, threads = (o.threads ?: '4') as int, runs = (o.runs ?: '7') as int
        new LocalCluster(nodes).withCloseable { cluster ->
            def ignite = cluster.client
            long t = System.nanoTime()
            IgniteSales.create(ignite, rows, 0, threads)
            printf '%,d rows on %d nodes, loaded in %.1f s; %d threads a node%n', rows, nodes, (System.nanoTime() - t) / 1e9d, threads
            def table = new XolveIgnite(ignite, 'sales', 'Sale')

            [[rows: "price > 20, by region: count, sum, avg", filter: 'price > 20', where: 'price > 20',
              aggs: [['COUNT_STAR', null, 'n'], ['SUM', 'price', 'total'], ['AVG', 'qty', 'a']], select: 'COUNT(*), SUM(CAST(price AS DOUBLE)), AVG(CAST(qty AS DOUBLE))'],
             [rows: 'a heavier filter (a polynomial and a square root)', filter: 'sqrt(price * price + lat * lat) * 1.5 - price * 0.25 + lat / 3 > 80',
              where: 'SQRT(price * price + lat * lat) * 1.5 - price * 0.25 + lat / 3 > 80',
              aggs: [['COUNT_STAR', null, 'n'], ['SUM', 'price', 'total'], ['MAX', 'lat', 'a']], select: 'COUNT(*), SUM(CAST(price AS DOUBLE)), MAX(lat)']].each { q ->
                println "\n${q.rows}"
                Map<String, List> answers = [:]
                def sql = { String engine ->
                    ignite.cache('sales').query(new SqlFieldsQuery("SELECT /*+ QUERY_ENGINE('$engine') */ region, ${q.select} FROM sales WHERE ${q.where} GROUP BY region".toString())).all
                            .collect { it.toList() }.sort { it[0] }
                }
                def engine = { int th, boolean bytes ->
                    table.aggregate(q.filter, ['region'], q.aggs, th, bytes).collect { it.values().toList() }.sort { it[0] }
                }
                answers.h2 = timed('Ignite SQL, H2 engine', runs) { sql('h2') }
                answers.calcite = timed('Ignite SQL, Calcite engine', runs) { sql('calcite') }
                answers.api = timed("Xolve, fields through Ignite's API", runs) { engine(threads, false) }
                answers.bytes = timed("Xolve, fields from the objects' bytes", runs) { engine(threads, true) }
                answers.one = timed('  the same with 1 thread a node', runs) { engine(1, true) }
                answers.each { k, v ->
                    assert v.size() == answers.h2.size() : k
                    v.eachWithIndex { r, i -> r.eachWithIndex { x, j -> assert Math.abs((x as double) - (answers.h2[i][j] as double)) <= 1e-6 * Math.max(1d, Math.abs(x as double)) : "$k $r vs ${answers.h2[i]}" } }
                }
                println '  the same answer from all'
            }

            println '\nthe scan alone (no query), slowest node'
            [['region', 'price', 'qty'], table.fields*.name].each { List<String> columns ->
                [false, true].each { boolean bytes ->
                    double best = (1..runs).collect { table.onEachNode(new ScanJob(columns: columns, threads: threads, bytes: bytes))*.nanos.max() / 1e6d }.min()
                    printf '  %-44s %8.0f ms%n', "${columns.size()} columns, ${bytes ? "objects' bytes" : "Ignite's API"}", best
                }
            }
            double bare = (1..runs).collect { table.onEachNode(new ScanJob(columns: null, threads: threads))*.nanos.max() / 1e6d }.min()
            printf '  %-44s %8.0f ms%n', "Ignite's scan query, objects not read", bare
        }
    }

    static List timed(String what, int runs, Closure<List> body) {
        List answer = null
        def ms = (1..runs).collect { long t = System.nanoTime(); answer = body(); (System.nanoTime() - t) / 1e6d }
        printf '  %-44s %8.0f ms  (first %.0f)%n', what, ms.drop(1).sort()[(runs - 1).intdiv(2)], ms[0]
        answer
    }

    /** reads this node's partitions into columns and does nothing with them */
    @CompileStatic
    static class ScanJob implements IgniteCallable<XolveIgnite.Part> {
        private static final long serialVersionUID = 1
        List<String> columns
        int threads
        boolean bytes
        @IgniteInstanceResource
        private transient Ignite ignite

        XolveIgnite.Part call() {
            def splits = XolveIgnite.split(ignite, 'sales', threads)
            long start = System.nanoTime()
            def n = XolveIgnite.parallel(splits) { List<Integer> ps ->
                long rows = 0
                if (columns == null) {
                    ps.each { int p ->
                        ignite.cache('sales').withKeepBinary().query(new org.apache.ignite.cache.query.ScanQuery<Object, Object>().setPartition(p).setLocal(true)).withCloseable { c ->
                            for (Object e : c) rows++
                        }
                    }
                    return rows
                }
                def table = new XolveIgnite(ignite, 'sales', 'Sale')
                def scan = new IgniteScan(ignite, 'sales', 'Sale', columns.collect { String c -> table.fields.find { it.name == c } }, ps, 65536, bytes)
                try {
                    for (def b = scan.next(); b != null; b = scan.next()) rows += b.rowCount
                } finally {
                    scan.close()
                }
                rows
            }
            new XolveIgnite.Part(partitions: splits.collectMany { it }, value: n, nanos: System.nanoTime() - start)
        }
    }

    /** both of Ignite's SQL engines, on every node */
    @CompileStatic
    static class Engines implements Consumer<IgniteConfiguration> {
        void accept(IgniteConfiguration c) {
            def sql = new SqlConfiguration()
            sql.setQueryEnginesConfiguration(new IndexingQueryEngineConfiguration().setDefault(true), new CalciteQueryEngineConfiguration())
            c.sqlConfiguration = sql
        }
    }
}
