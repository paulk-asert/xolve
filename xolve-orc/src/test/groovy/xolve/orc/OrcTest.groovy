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
package xolve.orc

import xolve.Query
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import xolve.exec.CpuBackend
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/** ORC files, read by ORC's Java library, under Xolve's queries: the same answers as Parquet's. */
class OrcTest {
    @TempDir
    static Path dir
    static Path salesParquet, salesOrc, txParquet, txOrc

    @BeforeAll
    static void data() {
        salesParquet = dir.resolve('sales-parquet'); salesOrc = dir.resolve('sales-orc')
        txParquet = dir.resolve('tx-parquet'); txOrc = dir.resolve('tx-orc')
        SalesData.write(salesParquet, 30_000, 2)
        OrcData.sales(salesOrc, 30_000, 2)
        TransactionData.write(txParquet, 30_000, 2)
        OrcData.transactions(txOrc, 30_000, 2, 42, 256 * 1024)   // small stripes: several a file
    }

    static List<Map<String, Object>> rows(Query q) { q.execute(new CpuBackend()).rows.sort { it.toString() } }

    /**
     * The same rows: exact, except float and double sums within 1e-5 relative (the fused kernel adds
     * a batch in float, as with every engine check here). Batches differ (the
     * Parquet scan fills a batch across files, ORC's reader stops at each file's end), and so does
     * the order in which a sum adds them.
     */
    static void same(List<Map<String, Object>> expected, List<Map<String, Object>> actual, String what) {
        assert actual.size() == expected.size(), what
        def key = { Map r -> r.findAll { k, v -> !(v instanceof Float || v instanceof Double) }.toString() }
        def e = expected.sort(false, key), a = actual.sort(false, key)
        for (int i = 0; i < e.size(); i++) {
            assert e[i].keySet() == a[i].keySet(), what
            e[i].each { k, v ->
                def w = a[i][k]
                if (v instanceof Float || v instanceof Double) {
                    double x = ((Number) v).doubleValue(), y = ((Number) w).doubleValue()
                    assert Math.abs(x - y) <= 1e-5 * Math.max(1d, Math.abs(x)), "$what row $i $k: $w vs $v"
                } else assert w == v, "$what row $i $k: $w vs $v"
            }
        }
    }

    @Test
    void theSameAnswersAsParquet() {
        Map<String, Closure<Query>> queries = [
                'fused GROUP BY'         : { Query q -> q.filter('price > 20 && qty != null')
                        .project(region: 'region', revenue: 'price * qty * (1 + tax)').aggregate(['region'], sum('revenue'), count()) },
                'rows, strings and NULLs': { Query q -> q.filter('qty > 18 && price > 190') },
                'global, nullable'       : { Query q -> q.filter('tax > 0').project(qty: 'qty', price: 'price')
                        .aggregate([], sum('qty'), count('qty', 'nq'), count(), sum('price')) },
        ]
        queries.each { String name, Closure<Query> q ->
            def parquet = rows(q(Query.parquet(salesParquet))), orc = rows(q(OrcFormat.query(salesOrc)))
            assert parquet.size() > 0
            same(parquet, orc, name)
        }
        same(rows(Query.parquet(txParquet).filter('amount > 0').project(region: 'region').aggregate(['region'], count())),
                rows(Query.files(OrcFormat.INSTANCE, txOrc).filter('amount > 0').project(region: 'region').aggregate(['region'], count())), 'counts')
    }

    @Test
    void theFraudModelOverOrcIsOneFusedAggregate() {
        def model = FraudModel.load()
        def result = model.byRegionQueryOver(OrcFormat.query(txOrc)).execute(new CpuBackend())
        assert result.profile[0].startsWith('FusedAggregate'), result.profile.join('\n')
        assert result.profile[1].contains('OrcScan')
        same(rows(model.byRegionQuery(txParquet)), result.rows, 'fraud model by region')
    }

    @Test
    void stripesAreTheUnitsOfPartitions() {
        def files = OrcFormat.query(txOrc).files
        int stripes = OrcFormat.INSTANCE.unitBytes(files[0]).length
        assert stripes >= 2, "only $stripes stripe(s)"
        // each stripe on its own, then all of them: the same totals
        def whole = rows(OrcFormat.query(txOrc).project(region: 'region', amount: 'amount').aggregate(['region'], count(), sum('amount')))
        Map<Integer, long[]> counts = [:]
        Map<Integer, double[]> sums = [:]
        files.each { Path f ->
            (0..<OrcFormat.INSTANCE.unitBytes(f).length).each { int s ->
                def part = OrcFormat.query(txOrc).over([(f): [s]] as Map<Path, List<Integer>>)
                        .project(region: 'region', amount: 'amount').aggregate(['region'], count(), sum('amount')).execute(new CpuBackend()).rows
                part.each { Map r ->
                    counts.computeIfAbsent((Integer) r.region) { new long[1] }[0] += (long) r.count
                    sums.computeIfAbsent((Integer) r.region) { new double[1] }[0] += (double) r.sum_amount
                }
            }
        }
        whole.each { Map r ->
            assert counts[(Integer) r.region][0] == r.count
            assert Math.abs(sums[(Integer) r.region][0] - (double) r.sum_amount) <= 1e-9 * (double) r.sum_amount
        }
    }
}
