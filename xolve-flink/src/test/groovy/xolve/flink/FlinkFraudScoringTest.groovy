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
package xolve.flink

import xolve.ai.FraudModel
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
