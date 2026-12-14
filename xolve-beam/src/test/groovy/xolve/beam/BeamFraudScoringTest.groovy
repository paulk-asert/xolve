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
package xolve.beam

import org.apache.beam.sdk.extensions.sql.SqlTransform
import org.apache.beam.sdk.extensions.sql.meta.Table
import org.apache.beam.sdk.extensions.sql.meta.provider.parquet.ParquetTableProvider
import org.apache.beam.sdk.extensions.sql.meta.store.InMemoryMetaStore
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/**
 * The fraud model, as SQL, in Beam: XolveRead (Xolve scores and pre-aggregates each file, Beam
 * merges the partials) against Beam SQL running the same SQL over Beam's own Parquet tables; on
 * the Direct, Flink and Spark runners.
 */
class BeamFraudScoringTest {
    @TempDir
    static Path dir
    static Path tx
    static String sql = FraudModel.load().byRegionSql('tx')

    @BeforeAll
    static void data() {
        tx = dir.resolve('tx')
        TransactionData.write(tx, 15_000, 4, 21)
    }

    static InMemoryMetaStore beamsOwnTables() {
        def store = new InMemoryMetaStore()
        store.registerProvider(new ParquetTableProvider())
        store.createTable(Table.builder().name('tx').type('parquet')
                .schema(new XolveTableProvider().table('tx', tx.toString()).getTable('tx').schema)
                .location(tx.toString() + '/*.parquet').build())
        store
    }

    static void check(String runner) {
        def read = XolveRead.query(sql).table('tx', tx.toString()).backend('cpu')
        def withXolve = BeamCheck.run(runner) { p -> p.apply(read) }
        def alone = BeamCheck.run(runner) { p -> p.apply(SqlTransform.query(sql).withDefaultTableProvider('parquet', beamsOwnTables())) }
        assert alone.rows.size() == 8
        def result = BeamCheck.compare(alone.rows as List<List>, withXolve.rows as List<List>)
        assert result.startsWith('same'), "$runner runner\n  ${read.describe}\n  $result"
    }

    @Test
    void onTheDirectRunner() { check('direct') }

    @Test
    void onTheFlinkRunner() { check('flink') }

    @Test
    void onTheSparkRunner() { check('spark') }
}
