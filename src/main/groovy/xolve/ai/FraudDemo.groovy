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
package xolve.ai

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.IntVector
import xolve.Query
import xolve.Result
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.memory.DeviceBatch

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.sum

/**
 * Analytics and AI in one query: per region, the transactions, the money, the frauds a neural
 * network expects and the money it puts at risk, with the network compiled into the query's kernel.
 * Against the usual JVM alternative, a model called once per row (as a scoring UDF in an engine
 * would). The Python alternatives are in xolve-flight (fraud_python.py).
 * Usage: FraudDemo [rows=N] [files=N] [runs=N] [backends=cpu,gpu] [batch=rows]
 */
class FraudDemo {
    static final List<String> INPUTS = ['region', 'amount', 'distance', 'merchant_risk', 'hour_of_day', 'txns_24h', 'account_age']

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int, files = (opts.files ?: '4') as int, runs = (opts.runs ?: '5') as int
        int batch = (opts.batch ?: '65536') as int
        List<String> backends = ((String) (opts.backends ?: (TornadoBackend.available() ? 'cpu,gpu' : 'cpu'))).tokenize(',')
        Path dir = Path.of("build/fraud-$rows-$files").toAbsolutePath()
        if (!Files.exists(dir)) TransactionData.write(dir, rows, files)
        def model = FraudModel.load()
        long total = (long) rows * files
        printf '%,d transactions in %d Parquet file(s); the model: %d tanh units, held-out AUC %.3f (logistic regression %.3f, best possible %.3f)%n',
                total, files, model.hidden, model.metrics.aucHeldOut, model.metrics.aucLogisticRegression, model.metrics.aucBestPossible

        Map<String, Object> answers = [:]
        Map<String, Double> times = [:]
        backends.each { String name ->
            Backend backend = name == 'gpu' ? new TornadoBackend() : new CpuBackend()
            List<Result> rs = (1..runs).collect { model.byRegionQuery(dir).batchSize(batch).execute(backend) }
            def best = rs.min { it.nanos }
            times["Xolve, one fused query, $name${batch == 65536 ? '' : ", ${batch >> 10}K-row batches"}".toString()] = best.nanos / 1e6d
            answers[name] = best.rows.collectEntries { [(it.region): it] }
            if (name == backends.last()) {
                println "\nXolve's plan ($name):"
                // the network is a 109-weight expression: show the operators, not the expression
                best.profile.each { String line -> println '  ' + line.replaceAll(/\[(.{60}).{200,}\]/) { all, head -> "[$head ...]" } }
            }
        }
        // the usual alternative inside a JVM: Xolve scans, a model is called for every row
        double perRow = (1..runs).collect {
            long t = System.nanoTime()
            answers.perRow = perRowScoring(model, dir)
            (System.nanoTime() - t) / 1e6d
        }.min()
        times['Xolve scans, the model called per row (a JVM scoring UDF)'] = perRow

        // the same answers, every way (float kernels against double per-row scoring)
        Map<Integer, Map> reference = (Map<Integer, Map>) answers.perRow
        answers.each { String how, Object a ->
            reference.each { Integer region, Map e ->
                def r = (Map) ((Map) a)[region]
                assert r.n == e.n, "$how: region $region count"
                ['total', 'expected_frauds', 'at_risk'].each { String c ->
                    double x = e[c] as double, y = r[c] as double
                    assert Math.abs(x - y) <= 1e-4 * Math.abs(x), "$how: region $region $c: $y vs $x"
                }
            }
        }

        // how well calibrated: the frauds the model expects against the labels
        Map<Integer, Double> actual = Query.parquet(dir).project(region: 'region', fraud: 'fraud')
                .aggregate(['region'], sum('fraud', 'frauds')).execute(new CpuBackend()).rows
                .collectEntries { [(it.region): (it.frauds as double)] }
        println "\nper region (the same from every path):"
        printf '  %-9s %12s %16s %16s %14s %16s%n', 'region', 'transactions', 'amount', 'expected frauds', 'actual frauds', 'amount at risk'
        reference.sort { -((it.value.at_risk) as double) }.each { Integer region, Map r ->
            printf '  %-9s %,12d %,16.0f %,16.0f %,14.0f %,16.0f%n', TransactionData.REGIONS[region], r.n, r.total, r.expected_frauds, actual[region], r.at_risk
        }
        println "\nbest of $runs:"
        times.each { String how, Double ms -> printf '  %-62s %,8.0f ms  (%,.1f M rows/s)%n', how, ms, total / ms / 1000 }
    }

    /** per region: n, total, expected_frauds, at_risk; the model in double, one call per row */
    static Map<Integer, Map> perRowScoring(FraudModel model, Path dir) {
        long[] n = new long[8]
        double[] tot = new double[8], exp = new double[8], risk = new double[8]
        new RootAllocator().withCloseable { alloc ->
            Query.parquet(dir).columns(INPUTS as String[]).build(new CpuBackend(), alloc).withCloseable { op ->
                DeviceBatch b
                while ((b = op.next()) != null) {
                    def region = (IntVector) b.vector('region'), hour = (IntVector) b.vector('hour_of_day'), txns = (IntVector) b.vector('txns_24h')
                    def amount = (Float4Vector) b.vector('amount'), distance = (Float4Vector) b.vector('distance')
                    def merchant = (Float4Vector) b.vector('merchant_risk'), age = (Float4Vector) b.vector('account_age')
                    for (int r = 0; r < b.rowCount; r++) {
                        double a = amount.get(r)
                        if (!(a > 0)) continue
                        double s = model.score(a, distance.get(r), merchant.get(r), hour.get(r), txns.get(r), age.get(r))
                        int g = region.get(r)
                        n[g]++; tot[g] += a; exp[g] += s; risk[g] += a * s
                    }
                }
            }
        }
        (0..<8).findAll { n[it] > 0 }.collectEntries { int g -> [g, [n: n[g], total: tot[g], expected_frauds: exp[g], at_risk: risk[g]]] }
    }
}
