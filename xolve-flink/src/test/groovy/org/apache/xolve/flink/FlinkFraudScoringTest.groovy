package org.apache.xolve.flink

import org.apache.xolve.ai.FraudModel
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

class FlinkFraudScoringTest {
    @TempDir
    static Path dir

    @Test
    void theModelsCalcRunsInXolveWithFlinksAnswers() {
        FlinkFraudScoring.writeCsv(dir, 40_000, 3)
        String sql = FraudModel.load().byRegionSql('tx', 'FLOAT', 'DOUBLE')
        def expected = FlinkFraudScoring.run(dir, sql, false)[0] as Map
        String before = XolveAcceleratorProvider.backend
        XolveAcceleratorProvider.backend = 'cpu'
        try {
            XolveAcceleratorProvider.decisions.clear()
            def actual = FlinkFraudScoring.run(dir, sql, true)[0] as Map
            assert XolveAcceleratorProvider.decisions.any { it.startsWith('accept') && it.contains('tanh') }, XolveAcceleratorProvider.decisions.join('\n')
            assert expected.size() == 8
            assert FlinkFraudScoring.difference(expected, actual) == null
        } finally {
            XolveAcceleratorProvider.backend = before
        }
    }
}
