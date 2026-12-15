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
package xolve.datafusion

import org.apache.datafusion.SessionContext
import xolve.Query
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import xolve.exec.CpuBackend
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.util.function.Supplier

/**
 * The fraud model inside a Xolve table (scoring and per-region analytics fused, in float), with
 * DataFusion doing the rest (names, ranking); against DataFusion running the same model as SQL.
 */
class DataFusionFraudScoringTest {
    // these check Xolve's tables themselves: every one Xolve's, whatever DataFusion could do alone (HandBackTest has that)
    @BeforeAll
    static void xolveTables() { XolveTables.handBack = false }

    @AfterAll
    static void asBefore() { XolveTables.handBack = true }

    @TempDir
    static Path dir

    static String names() {
        '(VALUES ' + TransactionData.REGIONS.withIndex().collect { String n, int i -> "($i, '$n')" }.join(', ') + ') AS r(region, name)'
    }

    @Test
    void scoringInXolveRankedByDataFusion() {
        Path tx = dir.resolve('tx')
        TransactionData.write(tx, 25_000, 3, 13)
        def model = FraudModel.load()
        new SessionContext().withCloseable { alone ->
            new SessionContext().withCloseable { withXolve ->
                alone.registerParquet('tx', tx.toString())
                XolveTables.register(withXolve, 'risk', { -> model.byRegionQuery(tx) } as Supplier<Query>, new CpuBackend())
                String rank = "SELECT r.name, x.n, x.total, x.expected_frauds, x.at_risk FROM %s x JOIN ${names()} ON x.region = r.region ORDER BY x.at_risk DESC"
                def expected = XolveDataFusionTest.run(alone, String.format(rank, "(${model.byRegionSql('tx')})"))
                XolveTables.rowsOut.set(0)
                def actual = XolveDataFusionTest.run(withXolve, String.format(rank, 'risk'))
                assert expected.size() == 8
                assert XolveTables.rowsOut.get() <= 8 * XolveTables.DEFAULT_PARTITIONS, 'only per-region partials cross into DataFusion'
                assert actual*.get(0) == expected*.get(0), 'the same ranking of regions'
                XolveDataFusionTest.same(expected, actual, 'fraud scoring')
            }
        }
    }
}
