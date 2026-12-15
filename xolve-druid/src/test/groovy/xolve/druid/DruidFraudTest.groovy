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
package xolve.druid

import org.apache.datasketches.hll.HllSketch
import org.apache.datasketches.hll.TgtHllType
import org.apache.datasketches.hll.Union
import org.apache.iceberg.data.IcebergGenerics
import org.junit.jupiter.api.Assumptions
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import xolve.exec.CpuBackend

import java.nio.ByteBuffer
import java.nio.file.Path

/**
 * Xolve writes the hourly rows into a Polaris table; Druid ingests the table through Polaris and answers by region. Its
 * sums are Xolve's, its distinct counts are the HLL sketches merged here, and its p99 scores are within KLL's rank error
 * of the exact ones. Needs a Druid, a Polaris and its S3 on localhost (DESIGN.md §5zf):
 * -Dxolve.druid=http://127.0.0.1:8888 -Dxolve.polaris=http://127.0.0.1:18181 -Dxolve.polaris.s3=http://127.0.0.1:19000
 */
class DruidFraudTest {
    static final String DRUID = System.getProperty('xolve.druid'), POLARIS = System.getProperty('xolve.polaris'), S3 = System.getProperty('xolve.polaris.s3')

    @TempDir
    Path dir

    @Test
    void druidServesWhatXolveWroteIntoPolaris() {
        Assumptions.assumeTrue(DRUID && POLARIS && S3 && DruidRest.up(DRUID), 'no -Dxolve.druid, -Dxolve.polaris and -Dxolve.polaris.s3, or no Druid')
        TransactionData.write(dir.resolve('tx'), 40_000, 2)
        def model = FraudModel.load()
        def run = DruidFraudDemo.run(dir.resolve('tx'), model, DRUID, POLARIS, S3, new CpuBackend())
        def druid = new DruidRest(DRUID)

        // what Xolve wrote, as Iceberg's own reader has it
        def rows = IcebergGenerics.read(run.table).build().withCloseable { it.collect { r -> [region: r.getField('region'), hour: r.getField('hour'), n: r.getField('n'),
                at_risk: r.getField('at_risk'), hll: r.getField('hll_txn')] } }
        assert rows.size() == run.written.rows
        def sql = druid.sql('SELECT region, SUM(n), SUM(at_risk), APPROX_COUNT_DISTINCT_DS_HLL(hll_txn) FROM fraud_hourly GROUP BY region ORDER BY region')
        assert sql.size() == rows*.region.toSet().size()
        sql.each { List row ->
            def mine = rows.findAll { it.region == row[0] }
            assert row[1] == mine.sum { it.n }
            assert Math.abs((double) row[2] - (double) mine.sum { it.at_risk }) <= 1e-6 * Math.abs((double) row[2])
            // the same sketches merged by DataSketches here: the same estimate
            def union = new Union(12)
            mine.each { union.update(HllSketch.heapify(bytes(it.hll))) }
            assert Math.round(union.getResult(TgtHllType.HLL_8).estimate) == ((Number) row[3]).longValue()
            // and each transaction is distinct, so within HLL's error of the count
            assert Math.abs(((Number) row[3]).doubleValue() / mine.sum { it.n } - 1) < 0.03
        }

        // the night, by region, with p99 scores merged by Druid, against every score Xolve worked out
        def night = druid.query(DruidFraudJob.byRegion('2026-12-15T00:00:00Z/2026-12-15T06:00:00Z'))*.event
        def scores = Query.parquet(dir.resolve('tx')).filter('amount > 0 && hour_of_day < 6').project(region: 'region', score: model.expr())
                .execute(new CpuBackend()).rows.groupBy { ((Number) it.region).intValue() }
        assert night.size() == scores.size()
        night.each { Map e ->
            def sorted = scores[((Number) e.region).intValue()]*.score.collect { ((Number) it).doubleValue() }.sort()
            double rank = sorted.findAll { it <= (double) e.p99 }.size() / (double) sorted.size()
            assert Math.abs(rank - 0.99) < 0.0165 : "region $e.region: Druid's p99 ${e.p99} is at rank $rank"
            assert e.txns == sorted.size()
        }
    }

    private static byte[] bytes(Object b) {
        if (b instanceof byte[]) return (byte[]) b
        def buffer = ((ByteBuffer) b).duplicate()
        byte[] out = new byte[buffer.remaining()]
        buffer.get(out)
        out
    }
}
