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
package xolve.fluss

import xolve.Query
import org.apache.fluss.client.Connection
import org.apache.fluss.client.ConnectionFactory
import org.apache.fluss.client.admin.OffsetSpec
import org.apache.fluss.client.table.scanner.ScanRecord
import org.apache.fluss.metadata.TablePath
import org.apache.fluss.row.InternalRow
import org.apache.fluss.server.testutils.FlussClusterExtension
import xolve.exec.CpuBackend

import java.time.Duration

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * A GROUP BY over a Fluss log table, two ways: Xolve over Fluss's Arrow record batches, and a JVM
 * loop over Fluss's row scanner (what a JVM consumer of Fluss writes today). An in-process Fluss
 * cluster (ZooKeeper, a coordinator and a tablet server) holds the table; both read the same
 * bounded snapshot and must give the same answer.
 * <p>
 * Usage: FlussDemo [rows=N] [buckets=N] [runs=N] [client.option=value ...] (Fluss client options, for the writer, say)
 */
class FlussDemo {
    static void main(String[] argv) {
        // the in-process cluster swallows System.err, where an uncaught exception would be printed
        try { run(argv) } catch (Throwable t) {
            t.printStackTrace(System.out)
            System.exit(1)
        }
    }

    static void run(String[] argv) {
        def opts = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (opts.rows ?: '1000000') as int, buckets = (opts.buckets ?: '4') as int, runs = (opts.runs ?: '5') as int

        def cluster = FlussClusterExtension.builder().setNumOfTabletServers(1).build()
        cluster.start()
        try {
            def conf = cluster.clientConfig
            opts.findAll { k, v -> k.toString().startsWith('client.') }.each { k, v -> conf.setString(k.toString(), v.toString()) }
            Connection c = ConnectionFactory.createConnection(conf)
            try {
                long t0 = System.nanoTime()
                TablePath path = FlussSales.create(c, 'sales', rows, buckets)
                printf('%,d rows appended to a Fluss log table (%d buckets, ARROW log format) in %.1f s%n', rows, buckets, (System.nanoTime() - t0) / 1e9)
                def fluss = new XolveFluss(c, path)
                println "columns Xolve reads: ${fluss.fields()*.name}; left out: ${fluss.skipped()}"
                println "query: SELECT region, COUNT(*), SUM(price), SUM(price * qty) FROM sales WHERE price > 20 AND qty IS NOT NULL GROUP BY region\n"

                List<Map> engine = null, plain = null
                long xolveBest = Long.MAX_VALUE, plainBest = Long.MAX_VALUE
                XolveFluss.FlussScan lastScan = null
                runs.times {
                    long s = System.nanoTime()
                    def scan = fluss.scan()
                    engine = Query.from(scan)
                            .filter('price > 20 && qty != null')
                            .project(region: 'region', price: 'price', revenue: 'price * qty')
                            .aggregate(['region'], count(), sum('price'), sum('revenue'))
                            .execute(new CpuBackend()).rows.sort { it.region }
                    xolveBest = Math.min(xolveBest, System.nanoTime() - s)
                    lastScan = scan

                    s = System.nanoTime()
                    plain = rowByRow(c, path)
                    plainBest = Math.min(plainBest, System.nanoTime() - s)
                }

                boolean same = engine.size() == plain.size() && [engine, plain].transpose().every { List pair ->
                    Map a = (Map) pair[0], b = (Map) pair[1]
                    a.region == b.region && a.count == b.count && close(a.sum_price, b.sum_price) && close(a.sum_revenue, b.sum_revenue)
                }
                println 'region  count      sum(price)         sum(price * qty)'
                engine.each { printf('%-7d %-10d %-18.2f %.2f%n', it.region, it.count, it.sum_price as double, it.sum_revenue as double) }
                println "\nresults  : ${same ? 'the same both ways' : "DIFFERENT: Xolve ${engine.take(2)} vs rows ${plain.take(2)}"}"
                printf('read     : %s;%n           %,d Fluss batches (about %,d rows each) gathered into %d Xolve batches; last run: %.0f ms polling Fluss, %.0f ms copying%n',
                        lastScan.stats.detail, lastScan.flussBatches, lastScan.flussBatches ? (long) (lastScan.stats.rowsOut / lastScan.flussBatches) : 0,
                        lastScan.stats.batches, lastScan.pollNanos / 1e6, lastScan.copyNanos / 1e6)
                printf('time     : Xolve over Fluss\'s Arrow batches %.0f ms; a JVM loop over Fluss\'s row scanner %.0f ms (best of %d)%n',
                        xolveBest / 1e6, plainBest / 1e6, runs)
                if (!same) throw new IllegalStateException('Xolve and the row scanner disagree')
            } finally {
                c.close()
            }
        } finally {
            cluster.close()
        }
        System.exit(0)                                            // the cluster's ZooKeeper leaves threads behind
    }

    static boolean close(Object a, Object b) {
        double x = a as double, y = b as double
        Math.abs(x - y) <= 1e-6 * Math.max(1d, Math.abs(y))
    }

    /** the same GROUP BY as a JVM consumer of Fluss writes it: the row scanner, then a loop */
    static List<Map> rowByRow(Connection c, TablePath path) {
        def info = c.admin.getTableInfo(path).get()
        int buckets = info.numBuckets
        Map<Integer, Long> ends = c.admin.listOffsets(path, (0..<buckets).toList(), new OffsetSpec.LatestSpec()).all().get()
        long[] counts = new long[8]
        double[] prices = new double[8], revenues = new double[8]
        c.getTable(path).withCloseable { t ->
            def scanner = t.newScan().createLogScanner()
            Set<Integer> pending = (0..<buckets).findAll { ends[it] > 0 } as Set
            Map<Integer, Long> reached = [:]
            pending.each { scanner.subscribeFromBeginning(it) }
            while (pending) {
                def records = scanner.poll(Duration.ofSeconds(30))
                for (tb in records.buckets()) {
                    long end = ends[tb.bucket]
                    for (ScanRecord rec : records.records(tb)) {
                        reached[tb.bucket] = Math.max(reached[tb.bucket] ?: 0L, rec.logOffset() + 1)
                        if (rec.logOffset() >= end) continue
                        InternalRow r = rec.row
                        float price = r.getFloat(2)
                        if (price > 20f && !r.isNullAt(3)) {
                            int region = r.getInt(1)
                            counts[region]++
                            prices[region] += price
                            revenues[region] += (float) (price * r.getFloat(3))
                        }
                    }
                }
                FlussSales.done(records, pending, reached, ends, info.tableId)
            }
            scanner.close()
        }
        (0..<8).findAll { counts[it] > 0 }.collect { int g -> [region: g, count: counts[g], sum_price: prices[g], sum_revenue: revenues[g]] }
    }
}
