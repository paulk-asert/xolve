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

import org.apache.flink.table.api.EnvironmentSettings
import org.apache.flink.table.api.TableEnvironment
import org.apache.flink.types.Row
import xolve.ai.FraudModel
import xolve.ai.TransactionData

import java.nio.file.Files
import java.nio.file.Path

/**
 * The fraud model, as SQL, in Flink: Flink alone against Flink with the accelerator, where Xolve
 * takes the Calc holding the features and the network. A test (FlinkFraudScoringTest) and a demo.
 * Usage: FlinkFraudScoring [rows=N] [runs=N] [parallelism=N]
 */
class FlinkFraudScoring {
    static final String COLUMNS = 'id INT NOT NULL, region INT NOT NULL, amount FLOAT NOT NULL, hour_of_day INT NOT NULL, ' +
            'distance FLOAT NOT NULL, merchant_risk FLOAT NOT NULL, txns_24h INT NOT NULL, account_age FLOAT NOT NULL, fraud INT NOT NULL'

    static void writeCsv(Path dir, int rows, long seed = 42) {
        Files.createDirectories(dir)
        dir.resolve('part-0.csv').toFile().withWriter { w ->
            def it = TransactionData.rows(rows, seed)
            while (it.hasNext()) {
                def r = it.next()
                w << "${r.id},${r.region},${r.amount},${r.hour_of_day},${r.distance},${r.merchant_risk},${r.txns_24h},${r.account_age},${r.fraud}\n"
            }
        }
    }

    /** [per region: [n, total, expected_frauds, at_risk], ms] */
    static List run(Path dir, String sql, boolean accelerate, int parallelism = 1) {
        def env = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build())
        def conf = env.config.configuration
        conf.setString('table.exec.accelerator.enabled', accelerate.toString())
        conf.setString('table.exec.accelerator.min-speedup', '1.0')
        conf.setString('table.exec.resource.default-parallelism', parallelism.toString())
        // the planner offers a device EXP, LN, TANH... only under this cluster-operator policy, as
        // their device results may differ in the last bits. On Xolve's CPU backend they are
        // java.lang.Math, as in Flink, so nothing is given up there
        conf.setString('table.exec.accelerator.approximate-projections', 'true')
        env.executeSql("CREATE TABLE tx ($COLUMNS) WITH ('connector' = 'filesystem', 'path' = '${dir.toAbsolutePath()}', 'format' = 'csv')")
        long start = System.nanoTime()
        Map<Integer, List<Double>> out = [:]
        env.executeSql(sql).collect().withCloseable { rows ->
            rows.each { Row r -> out[(Integer) r.getField(0)] = (1..<r.arity).collect { ((Number) r.getField(it)).doubleValue() } }
        }
        [out, (System.nanoTime() - start) / 1e6d]
    }

    /** null if the same within float rounding, else the first difference */
    static String difference(Map<Integer, List<Double>> expected, Map<Integer, List<Double>> actual) {
        if (expected.keySet() != actual.keySet()) return "regions ${expected.keySet()} vs ${actual.keySet()}"
        expected.findResult { Integer region, List<Double> e ->
            def a = actual[region]
            (0..<e.size()).findResult { int c ->
                Math.abs(a[c] - e[c]) <= 1e-5 * Math.max(1d, Math.abs(e[c])) ? null : "region $region column $c: ${a[c]} vs ${e[c]}".toString()
            }
        }
    }

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (opts.rows ?: '4000000') as int, runs = (opts.runs ?: '3') as int, parallelism = (opts.parallelism ?: '1') as int
        Path dir = Path.of("build/flink-fraud-$rows")
        if (!Files.exists(dir.resolve('part-0.csv'))) writeCsv(dir, rows)
        XolveAcceleratorProvider.backend = 'cpu'
        String sql = FraudModel.load().byRegionSql('tx', 'FLOAT', 'DOUBLE')
        printf '%,d transactions (CSV), parallelism %d, best of %d%n', rows, parallelism, runs
        def alone = (1..runs).collect { run(dir, sql, false, parallelism) }.min { it[1] }
        XolveAcceleratorProvider.decisions.clear()
        XolveCalcOperator.kernelNanos.set(0); XolveCalcOperator.batches.set(0)
        def accelerated = (1..runs).collect { run(dir, sql, true, parallelism) }.min { it[1] }
        println "provider : ${XolveAcceleratorProvider.decisions.toUnique().collect { it.length() > 220 ? it.take(220) + ' ...' : it }.join('\n           ')}"
        printf 'xolve    : %.0f ms in kernels over %d runs (%d batches)%n', XolveCalcOperator.kernelNanos.get() / 1e6d, runs, XolveCalcOperator.batches.get()
        printf 'time     : Flink alone %,.0f ms, Flink with Xolve %,.0f ms%n', alone[1], accelerated[1]
        println "results  : ${difference((Map) alone[0], (Map) accelerated[0]) ?: 'the same per-region answers'}"
    }
}
