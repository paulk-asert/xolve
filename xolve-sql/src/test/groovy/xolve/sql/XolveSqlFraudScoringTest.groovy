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
package xolve.sql

import org.apache.calcite.jdbc.CalciteConnection
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import xolve.exec.CpuBackend
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.sql.DriverManager

/** The fraud model, as SQL, through Xolve's SQL front end against Calcite's own execution. */
class XolveSqlFraudScoringTest {
    @TempDir
    static Path dir

    @Test
    void theModelInSqlAgreesWithCalciteInOneKernel() {
        Path tx = dir.resolve('tx')
        TransactionData.write(tx, 25_000, 2, 11)
        String sql = FraudModel.load().byRegionSql('tx')
        def engine = new XolveSql().table('tx', tx)
        def result = engine.execute(sql, new CpuBackend())
        // the filter, the features and the network in one kernel. SQL types LN, EXP, COS and TANH as
        // DOUBLE, so it computes in double, as Calcite does, and the GROUP BY is a separate hash
        // aggregate (the fused aggregate is float-only); the Groovy DSL keeps it in float
        assert result.profile.count { it.trim().startsWith('FilterProject') } == 1, result.profile.join('\n')
        assert result.plan.describe.any { it.contains('tanh') && it.contains(':double') }

        def props = new Properties()
        props.setProperty('lex', 'JAVA')
        props.setProperty('fun', 'standard,oracle')   // TANH
        DriverManager.getConnection('jdbc:calcite:', props).withCloseable { conn ->
            def calcite = conn.unwrap(CalciteConnection)
            calcite.rootSchema.add('tx', new ParquetTable(tx))
            List<List<Object>> expected = []
            calcite.createStatement().withCloseable { st ->
                def rs = st.executeQuery(sql)
                int n = rs.metaData.columnCount
                while (rs.next()) expected << (1..n).collect { rs.getObject(it) }
            }
            XolveSqlTest.compare(sql, XolveSqlTest.sort(expected), XolveSqlTest.sort(result.rows))
        }
    }
}
