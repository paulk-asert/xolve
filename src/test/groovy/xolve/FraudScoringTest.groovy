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

import xolve.ai.FraudModel
import xolve.ai.FraudModelTrainer
import xolve.ai.TransactionData
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.expr.Arith
import xolve.expr.Col
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/** The fraud model compiled into Xolve's expressions: the same model, inside the query. */
class FraudScoringTest {
    @TempDir
    static Path dir
    static Path tx
    static List<Map<String, Object>> rows
    static FraudModel model = FraudModel.load()

    @BeforeAll
    static void data() {
        tx = dir.resolve('tx')
        TransactionData.write(tx, 20_000, 2, 99)
        rows = (0..<2).collectMany { int f -> TransactionData.rows(20_000, 99 + f, f * 20_000).toList() }
    }

    static double reference(Map<String, Object> r) {
        model.score(((Number) r.amount).doubleValue(), ((Number) r.distance).doubleValue(), ((Number) r.merchant_risk).doubleValue(),
                (int) r.hour_of_day, ((Number) r.txns_24h).doubleValue(), ((Number) r.account_age).doubleValue())
    }

    @Test
    void theShippedModelIsBetterThanLinear() {
        def m = model.metrics
        assert (m.aucHeldOut as double) > (m.aucLogisticRegression as double) + 0.01
        assert (m.aucHeldOut as double) < (m.aucBestPossible as double)
    }

    /** Xolve's kernel scores every row as the model does in double, to float precision */
    @Test
    void scoresInTheKernelAreTheModels() {
        def backends = [new CpuBackend()] + (TornadoBackend.available() ? [new TornadoBackend(minCostForGpu: 0)] : [])
        backends.each { b ->
            def result = Query.parquet(tx).project(id: 'id', fraud: 'fraud', score: model.expr()).execute(b)
            assert result.rows.size() == rows.size()
            def byId = rows.collectEntries { [(it.id): it] }
            double worst = result.rows.collect { Map r -> Math.abs(((Number) r.score).doubleValue() - reference((Map) byId[r.id])) }.max() as double
            assert worst < 1e-4, "${b.name}: scores differ by up to $worst"
            // and they rank frauds as the trained model does
            double auc = FraudModelTrainer.auc(result.rows.collect { ((Number) it.score).doubleValue() }, result.rows.collect { (Integer) it.fraud })
            assert Math.abs(auc - (model.metrics.aucHeldOut as double)) < 0.02, "${b.name}: AUC $auc"
        }
    }

    /** the analytics around the model: per region, transactions, money, expected frauds, money at risk */
    @Test
    void scoringAndAnalyticsInOneFusedQuery() {
        def result = model.byRegionQuery(tx).execute(new CpuBackend())
        assert result.profile[0].startsWith('FusedAggregate'), result.profile.join('\n')
        def expected = rows.groupBy { it.region }.collectEntries { region, rs ->
            [region, [count: rs.size(), amount: rs.sum { ((Number) it.amount).doubleValue() },
                      score: rs.sum { reference(it) }, at_risk: rs.sum { ((Number) it.amount).doubleValue() * reference(it) }]]
        }
        assert result.rows.size() == 8
        result.rows.each { Map r ->
            def e = (Map) expected[r.region]
            assert r.n == e.count
            ['amount': 'total', 'score': 'expected_frauds', 'at_risk': 'at_risk'].each { k, col ->
                double x = e[k] as double, y = (r[col] as Number).doubleValue()
                assert Math.abs(x - y) <= 1e-4 * Math.abs(x), "region ${r.region} $col: $y vs $x"
            }
        }
    }
}
