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

import xolve.io.TableCache

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * Repeated queries over the same files, as an agent or a dashboard asks them: each without the
 * table cache, then with it, cold (decoded and kept) and warm (served from memory). Best of runs.
 * Args: dir (default build/sales), backend (cpu), runs (5), budget (2g).
 */
class CacheBench {
    static void main(String[] args) {
        Map<String, String> opts = args.collectEntries { it.split('=', 2) as List }
        Path dir = Path.of(opts.dir ?: 'build/sales')
        def backend = Query.backend(opts.backend ?: 'cpu')
        int runs = (opts.runs ?: '5') as int
        Map<String, Closure<Query>> queries = [
            'GROUP BY region (fused)'            : { Query.parquet(dir).filter('price > 20 && qty != null').project(region: 'region', revenue: 'price * qty').aggregate(['region'], sum('revenue'), count()) },
            'string filter, GROUP BY category'   : { Query.parquet(dir).filter("category in ['books', 'toys'] && review == null").aggregate(['category'], sum('price'), count()) },
            'rows out: a filter and a projection': { Query.parquet(dir).filter('price > 199 && qty > 18').project(id: 'id', category: 'category', revenue: 'price * qty') },
        ]
        def time = { Closure<Query> q -> long t = System.nanoTime(); q().execute(backend); (System.nanoTime() - t) / 1e6d }
        def best = { Closure<Query> q -> (1..runs).collect { time(q) }.min() }
        TableCache.disable()
        Map<String, Double> without = queries.collectEntries { k, q -> time(q); [k, best(q)] }
        def cache = TableCache.enable(opts.budget ?: '2g')
        Map<String, Double> cold = queries.collectEntries { k, q -> [k, time(q)] }
        Map<String, Double> warm = queries.collectEntries { k, q -> [k, best(q)] }
        println "${dir}, backend ${backend.name}, best of $runs"
        println String.format('%-38s %12s %12s %12s', 'query', 'no cache', 'cold', 'warm')
        queries.keySet().each { k -> println String.format('%-38s %9.0f ms %9.0f ms %9.0f ms  (%.1f×)', k, without[k], cold[k], warm[k], without[k] / warm[k]) }
        println "cache: ${cache.describe()}"
    }
}
