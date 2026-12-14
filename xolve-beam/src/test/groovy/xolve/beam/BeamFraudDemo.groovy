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
import xolve.ai.FraudModel
import xolve.ai.TransactionData

import java.nio.file.Files
import java.nio.file.Path

/**
 * The fraud-scoring analytics in Beam: Beam SQL alone against XolveRead (Xolve scores and
 * pre-aggregates each file; Beam merges 8 partial rows per file), on a runner.
 * Usage: BeamFraudDemo [rows=N] [files=N] [runs=N] [runners=direct,flink,spark] [backend=cpu|gpu|auto]
 */
class BeamFraudDemo {
    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int, files = (opts.files ?: '4') as int, runs = (opts.runs ?: '3') as int
        List<String> runners = ((String) (opts.runners ?: 'direct,flink,spark')).tokenize(',')
        String backend = opts.backend ?: 'cpu'
        Path dir = Path.of("build/fraud-$rows-$files").toAbsolutePath()
        if (!Files.exists(dir)) TransactionData.write(dir, rows, files)
        BeamFraudScoringTest.tx = dir
        String sql = FraudModel.load().byRegionSql('tx')
        printf '%,d transactions in %d Parquet files; Xolve backend %s; best of %d%n', (long) rows * files, files, backend, runs
        runners.each { String runner ->
            def read = { -> XolveRead.query(sql).table('tx', dir.toString()).backend(backend) }
            def best = { Closure<Map> c -> (1..runs).collect { c() }.min { it.ms } }
            def withXolve = best { BeamCheck.run(runner) { p -> p.apply(read()) } }
            def alone = best { BeamCheck.run(runner) { p -> p.apply(SqlTransform.query(sql).withDefaultTableProvider('parquet', BeamFraudScoringTest.beamsOwnTables())) } }
            printf '%-7s Beam SQL alone %,8.0f ms | XolveRead %,8.0f ms | %s%n', runner, alone.ms, withXolve.ms,
                    agreement(alone.rows as List<List>, withXolve.rows as List<List>)
        }
        System.exit(0)
    }

    /**
     * Beam SQL types SUM(amount) and SUM(amount * score) as FLOAT and adds in single precision, so
     * over millions of rows its totals drift (differently per runner: the order of addition
     * differs); Xolve adds in double. Within 1e-5: the same; within 1e-3: the same up to Beam's
     * float sums.
     */
    static String agreement(List<List> beam, List<List> engine) {
        String strict = BeamCheck.compare(beam, engine)
        if (strict.startsWith('same')) return strict
        def key = { List r -> r[0] as int }
        Map<Integer, List> x = engine.collectEntries { [key(it), it] }
        double worst = beam.collect { List b ->
            List a = x[key(b)]
            a == null ? Double.POSITIVE_INFINITY : (1..<b.size()).collect { int c ->
                double p = ((Number) b[c]).doubleValue(), q = ((Number) a[c]).doubleValue()
                Math.abs(p - q) / Math.max(1d, Math.abs(p))
            }.max()
        }.max() as double
        worst <= 1e-3 ? String.format('same 8 rows up to Beam\'s single-precision sums (within %.1e)', worst) : strict
    }
}
