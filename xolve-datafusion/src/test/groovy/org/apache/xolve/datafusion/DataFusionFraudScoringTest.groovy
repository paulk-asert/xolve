package org.apache.xolve.datafusion

import org.apache.datafusion.SessionContext
import org.apache.xolve.Query
import org.apache.xolve.ai.FraudModel
import org.apache.xolve.ai.TransactionData
import org.apache.xolve.exec.CpuBackend
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.util.function.Supplier

/**
 * The fraud model inside a Xolve table (scoring and per-region analytics fused, in float), with
 * DataFusion doing the rest (names, ranking); against DataFusion running the same model as SQL.
 */
class DataFusionFraudScoringTest {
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
