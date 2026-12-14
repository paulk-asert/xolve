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
package xolve.pinot

import xolve.Query
import xolve.ai.FraudModel
import xolve.ai.TransactionData

import java.nio.file.Files
import java.nio.file.Path

/**
 * The fraud story with Apache Pinot, against a QuickStart on localhost:
 * Xolve scores the transactions and writes hourly rows with sketches; Pinot ingests them and answers
 * the serving questions (any hours, any regions) in milliseconds, merging the sketches at query time.
 * Usage: PinotFraudDemo [rows=N] (per file; 4 files) [backend=cpu|gpu]
 */
class PinotFraudDemo {
    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '250000') as int
        def backend = Query.backend((String) (opts.backend ?: 'cpu'))
        if (!PinotRest.up()) throw new IllegalStateException('no Pinot controller at http://127.0.0.1:9000 (see DESIGN.md §5zf)')
        def dir = Path.of('build/pinot-demo').toAbsolutePath()
        def txDir = dir.resolve("tx-$rows")
        if (!Files.exists(txDir)) TransactionData.write(txDir, rows, 4)
        def tx = [txDir]                                              // Query.parquet takes the directory
        def model = FraudModel.load()
        def file = dir.resolve('fraud_hourly.parquet')
        long t = System.nanoTime()
        def written = PinotFraudJob.hourly(model, tx as Object[]).write(file, backend)
        printf 'Xolve: %,d transactions scored and aggregated into %,d hourly rows with sketches, %.0f ms (%s), %,d bytes%n',
                4L * rows, written.rows, (System.nanoTime() - t) / 1e6d, opts.backend ?: 'cpu', Files.size(file)

        def pinot = new PinotRest()
        pinot.drop(PinotFraudJob.TABLE)
        pinot.addSchema(PinotFraudJob.schemaJson())
        pinot.addTable(PinotFraudJob.tableJson())
        t = System.nanoTime()
        pinot.ingest('fraud_hourly_OFFLINE', file)
        for (int i = 0; i < 60; i++) {
            try { if (((Number) pinot.query('SELECT COUNT(*) FROM fraud_hourly').rows[0][0]).longValue() == written.rows) break } catch (IllegalStateException ignored) { }
            Thread.sleep(250)
        }
        printf 'Pinot: ingested in %.0f ms%n', (System.nanoTime() - t) / 1e6d

        [['Every hour, by region', ''], ['The night (00:00 to 05:59), by region', 'WHERE hour < 6']].each { List q ->
            String sql = """SELECT region, SUM(n) AS txns, SUM(expected_frauds) AS frauds, SUM(at_risk) AS at_risk,
                    PERCENTILEKLL(kll_score, 99) AS p99_score, PERCENTILEKLL(kll_amount, 50) AS median_amount,
                    DISTINCTCOUNTCPCSKETCH(cpc_txn) AS distinct_txns
                    FROM fraud_hourly ${q[1]} GROUP BY region ORDER BY at_risk DESC LIMIT 10"""
            pinot.query(sql)          // the first of a query shape warms Pinot up
            def r = pinot.query(sql)
            println "\n${q[0]}: Pinot ${r.timeUsedMs} ms, merging ${q[1] ? 6 : 24} hourly sketches per region"
            println String.format('  %-9s %9s %8s %12s %9s %9s %10s', 'region', 'txns', 'frauds', 'at risk', 'p99 score', 'median $', 'distinct')
            (r.rows as List<List>).each { List row ->
                println String.format('  %-9s %,9d %,8.0f %,12.0f %9.3f %9.2f %,10d', TransactionData.REGIONS[((Number) row[0]).intValue()],
                        ((Number) row[1]).longValue(), (double) row[2], (double) row[3], (double) row[4], (double) row[5], ((Number) row[6]).longValue())
            }
        }
    }
}
