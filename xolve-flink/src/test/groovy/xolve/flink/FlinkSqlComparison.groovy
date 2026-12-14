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

import java.nio.file.Files
import java.nio.file.Path

/**
 * Ordinary Flink SQL, run twice: by Flink alone, and with the accelerator SPI enabled so that Xolve
 * is offered each eligible Calc. Every row is compared, exactly; the provider's decisions say what
 * ran where and why.
 * <p>
 * Usage: FlinkSqlComparison [rows=N] [minSpeedup=x]
 */
class FlinkSqlComparison {
    static final Map<String, String> QUERIES = [
        'float arithmetic, nullable input (cheap)': '''
            SELECT id, category,
                   price * qty * (CAST(1 AS FLOAT) + tax) AS revenue,
                   price * qty - tax * price AS margin
            FROM sales
            WHERE price > CAST(20 AS FLOAT) AND qty IS NOT NULL''',
        'float polynomial, nullable input (heavy)': '''
            SELECT id,
                   ''' + (1..12).collect { k -> "price * qty * CAST(0.0$k AS FLOAT) - tax * (price + CAST($k AS FLOAT)) * (qty - tax)" }.join(' +\n                   ') + ''' AS score
            FROM sales
            WHERE qty * price > CAST(100 AS FLOAT) OR qty IS NULL''',
        'double haversine (needs fp64)': '''
            SELECT id,
                   2 * 6371 * ASIN(SQRT(POWER(SIN((lat - 51.5) * 0.0174533 / 2), 2) +
                       COS(lat * 0.0174533) * COS(51.5 * 0.0174533) * POWER(SIN((lon + 0.12) * 0.0174533 / 2), 2))) AS km
            FROM sales''',
        'integer arithmetic (refused: wraps in Flink)': '''
            SELECT id, region * 1000 + id AS code FROM sales WHERE region > 2''',
    ]

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (opts.rows ?: '500000') as int
        String minSpeedup = opts.minSpeedup ?: '1.0'
        int runs = (opts.runs ?: '2') as int   // the first accelerated run pays TornadoVM start-up and kernel compilation
        Path dir = Path.of("build/flink-sales-$rows")
        if (!Files.exists(dir.resolve('part-0.csv'))) writeCsv(dir, rows)

        QUERIES.each { String name, String sql ->
            println "\n=== $name"
            def cpuRows = null, cpuMs = null, accRows = null, accMs = null
            runs.times { (cpuRows, cpuMs) = run(dir, sql, false, minSpeedup) }
            runs.times {
                XolveAcceleratorProvider.decisions.clear()
                XolveCalcOperator.rowsIn.set(0); XolveCalcOperator.rowsOut.set(0); XolveCalcOperator.batches.set(0)
                XolveCalcOperator.kernelNanos.set(0); XolveCalcOperator.emitNanos.set(0)
                (accRows, accMs) = run(dir, sql, true, minSpeedup)
            }
            def decided = XolveAcceleratorProvider.decisions.toUnique()
            println "  provider : ${decided ? decided.join('\n             ') : '(not asked: the planner kept this on the CPU)'}"
            if (XolveCalcOperator.batches.get() > 0) {
                printf '  xolve    : %,d rows in, %,d rows out, %d batches, kernel %s: %.0f ms in kernels, %.0f ms building output rows%n',
                        XolveCalcOperator.rowsIn.get(), XolveCalcOperator.rowsOut.get(), XolveCalcOperator.batches.get(), XolveCalcOperator.lastRanOn,
                        XolveCalcOperator.kernelNanos.get() / 1e6d, XolveCalcOperator.emitNanos.get() / 1e6d
            } else println '  xolve    : did not run'
            printf '  time     : Flink alone %,d ms, with accelerator %,d ms (run %d of each)%n', cpuMs, accMs, runs
            println "  results  : ${compare(cpuRows, accRows)}"
        }
    }

    static List run(Path dir, String sql, boolean accelerate, String minSpeedup) {
        def env = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build())
        def conf = env.config.configuration
        conf.setString('table.exec.accelerator.enabled', accelerate.toString())
        conf.setString('table.exec.accelerator.min-speedup', minSpeedup)
        conf.setString('table.exec.resource.default-parallelism', '1')
        // a cluster-operator policy: let projections use functions whose device result may differ
        // from java.lang.Math in the last bits (filters never may). Xolve still declines DOUBLE work on
        // a device without fp64.
        conf.setString('table.exec.accelerator.approximate-projections', 'true')
        env.executeSql("""
            CREATE TABLE sales (
              id INT NOT NULL, region INT NOT NULL, price FLOAT NOT NULL, qty FLOAT, tax FLOAT NOT NULL,
              lat DOUBLE NOT NULL, lon DOUBLE NOT NULL, category STRING
            ) WITH ('connector' = 'filesystem', 'path' = '${dir.toAbsolutePath()}', 'format' = 'csv',
                    'csv.null-literal' = 'NULL')""")
        long start = System.nanoTime()
        List<String> out = []
        env.executeSql(sql).collect().withCloseable { it.each { out << it.toString() } }
        [out.sort(), ((System.nanoTime() - start) / 1e6d) as long]
    }

    static String compare(List<String> expected, List<String> actual) {
        if (expected == actual) return "identical (${String.format('%,d', expected.size())} rows)"
        def missing = expected - actual, extra = actual - expected
        "DIFFERENT: ${expected.size()} vs ${actual.size()} rows; e.g. Flink ${missing.take(2)} vs accelerated ${extra.take(2)}"
    }

    static void writeCsv(Path dir, int rows) {
        Files.createDirectories(dir)
        def rnd = new Random(7)
        def cats = ['books', 'games', 'garden', 'kitchen', 'music']
        dir.resolve('part-0.csv').toFile().withWriter { w ->
            for (int i = 0; i < rows; i++) {
                float price = (float) (1 + rnd.nextInt(20000) / 100.0d)
                String qty = rnd.nextInt(10) == 0 ? 'NULL' : Float.toString((float) (1 + rnd.nextInt(20)))
                float tax = (float) (rnd.nextInt(4) * 0.05d)
                double lat = 50 + rnd.nextDouble() * 5, lon = -5 + rnd.nextDouble() * 6
                w << "$i,${rnd.nextInt(8)},$price,$qty,$tax,$lat,$lon,${cats[rnd.nextInt(cats.size())]}\n"
            }
        }
    }
}
