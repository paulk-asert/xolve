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
import xolve.exec.CpuBackend
import xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * GINQ over a Xolve result: Xolve does the heavy work over the files (a fused filter, projection and
 * GROUP BY, 4M rows down to 8), and GINQ, which queries any collection, shapes the small answer:
 * a join with an in-memory table, a filter, an order and a limit. Nothing is pushed down from GINQ
 * to Xolve here; for that, GINQ's SQL backend (GEP-26) over Xolve's Flight SQL service.
 */
class GinqExample {
    static final List<Map<String, Object>> REGIONS = [
            [id: 0, name: 'North', manager: 'Ana'], [id: 1, name: 'South', manager: 'Bo'],
            [id: 2, name: 'East', manager: 'Cy'], [id: 3, name: 'West', manager: 'Di'],
            [id: 4, name: 'Central', manager: 'Ed'], [id: 5, name: 'Coast', manager: 'Fi'],
            [id: 6, name: 'Islands', manager: 'Gus'], [id: 7, name: 'Mountains', manager: 'Hal']]

    /** Xolve's part: revenue and orders per region, over every file */
    static List<Map<String, Object>> totals(Path dir) {
        Query.parquet(dir)
             .filter('price > 20 && qty != null')
             .project(region: 'region', revenue: 'price * qty')
             .aggregate(['region'], sum('revenue'), count())
             .execute(new CpuBackend()).rows
    }

    /** GINQ's part: the top three regions by revenue, with their names and managers */
    static def top3(List<Map<String, Object>> totals) {
        GQ {
            from t in totals
            join r in REGIONS on r.id == t.region
            where t.count > 100_000
            orderby t.sum_revenue in desc
            limit 3
            select r.name, r.manager, Math.round(t.sum_revenue) as revenue, t.count as orders
        }
    }

    static void main(String[] args) {
        Path dir = Path.of(args ? args[0] : '../build/sales')
        if (!Files.isDirectory(dir)) SalesData.write(dir, 1_000_000, 4)
        def totals = totals(dir)
        println "Xolve: ${totals.size()} rows from the files"
        println top3(totals)
    }
}
