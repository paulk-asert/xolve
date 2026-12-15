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
package xolve.dataflow

import xolve.Query
import xolve.Result
import xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * The sales dataflow of DESIGN.md §5j (Apache Hamilton, in Python, over Xolve's Flight service), in Groovy, in one process:
 * the same four steps. The two shaped like SQL are Xolve plans, each one fused kernel pipeline; the two after them work on
 * their rows. Usage: SalesDataflowDemo [rows=N] (per file; 4 files)
 */
class SalesDataflowDemo {
    static Dataflow flow() {
        Dataflow.define {
            sales { String dir -> Query.parquet(dir) }
            revenueByRegion(description: 'in Xolve: filter, revenue arithmetic and GROUP BY, fused') { Query sales, double minPrice ->
                sales.filter { price > minPrice && qty != null }.project(region: 'region', revenue: 'price * qty * (1 + tax)')
                        .aggregate(['region'], sum('revenue', 'revenue'), count(null, 'orders'))
            }
            bigOrders(description: 'in Xolve: a filter and a computed column') { Query sales, double minQty ->
                sales.filter { qty >= minQty && price > 190 }.project(id: 'id', category: 'category', revenue: 'price * qty')
            }
            revenueShare(description: "each region's share of the revenue") { List revenueByRegion ->
                double total = revenueByRegion.sum { it.revenue }
                revenueByRegion.collectEntries { [it.region, it.revenue / total] }.sort()
            }
            bigOrdersByCategory(description: "the big orders' revenue by category") { List bigOrders ->
                bigOrders.groupBy { it.category }.collectEntries { k, v -> [k, v.sum { it.revenue }] }.sort { -it.value }
            }
        }
    }

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int
        def dir = Path.of("build/dataflow-demo/sales-$rows").toAbsolutePath()
        if (!Files.exists(dir)) SalesData.write(dir, rows, 4)
        def flow = flow()
        def outputs = ['revenueShare', 'bigOrdersByCategory']
        def inputs = [dir: dir.toString(), minPrice: 20d, minQty: 15d]
        println flow.explain(*outputs)
        println '\n' + flow.mermaid(*outputs)
        Dataflow.Run run = null
        def times = (1..10).collect {
            run = flow.run(inputs, outputs)
            run.nanos / 1e6d
        }
        printf '%nthe dataflow, warm (median of the last 5 of 10): %.0f ms%n', times.drop(5).sort()[2]
        // the same written out by hand: the two queries one after the other, then the same Groovy over their rows
        def plain = (1..10).collect {
            long t = System.nanoTime()
            def byRegion = Query.parquet(dir).filter('price > 20 && qty != null').project(region: 'region', revenue: 'price * qty * (1 + tax)')
                    .aggregate(['region'], sum('revenue', 'revenue'), count(null, 'orders')).execute().rows
            def big = Query.parquet(dir).filter('qty >= 15 && price > 190').project(id: 'id', category: 'category', revenue: 'price * qty').execute().rows
            double total = byRegion.sum { it.revenue }
            byRegion.collectEntries { [it.region, it.revenue / total] }
            big.groupBy { it.category }.collectEntries { k, v -> [k, v.sum { it.revenue }] }
            (System.nanoTime() - t) / 1e6d
        }
        printf 'the same by hand, one query after the other: %.0f ms%n', plain.drop(5).sort()[2]
        run.events.sort { it.startNanos }.each { println "  $it" }
        run.taken.each { k, v -> println "  $k: ${v.join(', ')}" }
        println "\nrevenue share: ${run.revenueShare.collect { k, v -> "$k ${String.format('%.3f', v)}" }.join(', ')}"
        println "big orders by category: ${run.bigOrdersByCategory.collect { k, v -> "$k ${String.format('%,.0f', v)}" }.join(', ')}"
    }
}
