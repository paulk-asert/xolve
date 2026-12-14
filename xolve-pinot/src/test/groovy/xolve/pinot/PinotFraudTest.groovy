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
package xolve.pinot

import org.apache.datasketches.cpc.CpcSketch
import org.apache.datasketches.cpc.CpcUnion
import xolve.Query
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import xolve.exec.CpuBackend
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.condition.EnabledIf
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.*

/**
 * The hand-over to a real Pinot (QuickStart on localhost; skipped without one): Xolve's hourly rows
 * ingested, then Pinot's merged answers against Xolve's own: sums, CPC distinct counts (the same
 * sketches merged by DataSketches here) and KLL percentiles (within the rank error of the exact ones).
 */
@EnabledIf('pinotUp')
class PinotFraudTest {
    @TempDir
    static Path dir
    static FraudModel model
    static List<Path> tx
    static PinotRest pinot = new PinotRest()

    static boolean pinotUp() { PinotRest.up() }

    @BeforeAll
    static void ingest() {
        model = FraudModel.load()
        tx = TransactionData.write(dir.resolve('tx'), 100_000, 2)
        def file = dir.resolve('fraud_hourly.parquet')
        PinotFraudJob.write(file, model, tx as Object[])
        pinot.drop(PinotFraudJob.TABLE)
        pinot.addSchema(PinotFraudJob.schemaJson())
        pinot.addTable(PinotFraudJob.tableJson())
        pinot.ingest('fraud_hourly_OFFLINE', file)
        // ingestion is synchronous, but the segment can take a moment to come online
        for (int i = 0; i < 60 && count() < 8 * 24; i++) Thread.sleep(500)
        assertEquals(8 * 24, count(), 'one row per region and hour')
    }

    static long count() {
        try { ((Number) pinot.query('SELECT COUNT(*) FROM fraud_hourly').rows[0][0]).longValue() } catch (IllegalStateException ignored) { 0 }
    }

    @Test
    void pinotsMergedAnswersAreXolves() {
        def pinotRows = pinot.query('''SELECT region, SUM(n), SUM(expected_frauds), SUM(at_risk), DISTINCTCOUNTCPCSKETCH(cpc_txn),
                PERCENTILEKLL(kll_score, 99) FROM fraud_hourly GROUP BY region ORDER BY region LIMIT 100''').rows as List<List>
        def engine = model.byRegionQuery(tx as Object[]).execute(new CpuBackend()).rows.collectEntries { [((Number) it.region).intValue(), it] }
        // the same sketches, merged here
        def hourly = PinotFraudJob.hourly(model, tx as Object[]).execute(new CpuBackend()).rows
        def scores = Query.parquet(tx as Object[]).filter('amount > 0').project(region: 'region', score: model.expr())
                .execute(new CpuBackend()).rows.groupBy { ((Number) it.region).intValue() }
        assertEquals(8, pinotRows.size())
        pinotRows.each { List r ->
            int region = ((Number) r[0]).intValue()
            def x = engine[region]
            assertEquals(((Number) x.n).longValue(), ((Number) r[1]).longValue(), "region $region: transactions")
            assertEquals((double) x.expected_frauds, ((Number) r[2]).doubleValue(), 1e-6 * (double) x.expected_frauds, "region $region: expected frauds")
            assertEquals((double) x.at_risk, ((Number) r[3]).doubleValue(), 1e-6 * (double) x.at_risk, "region $region: at risk")

            def union = new CpcUnion(11)
            hourly.findAll { ((Number) it.region).intValue() == region }.each { union.update(CpcSketch.heapify((byte[]) it.cpc_txn)) }
            assertEquals(Math.round(union.result.estimate), ((Number) r[4]).longValue(), "region $region: CPC merged by Pinot and here")
            assertEquals(((Number) x.n).doubleValue(), ((Number) r[4]).doubleValue(), 0.03d * ((Number) x.n).doubleValue(), "region $region: CPC against the exact count")

            List<Double> sorted = scores[region].collect { ((Number) it.score).doubleValue() }.sort()
            double p99 = ((Number) r[5]).doubleValue()
            double rank = sorted.count { it <= p99 } / (double) sorted.size()
            assertEquals(0.99d, rank, 0.02d, "region $region: the rank of Pinot's p99 score")
        }
    }
}
