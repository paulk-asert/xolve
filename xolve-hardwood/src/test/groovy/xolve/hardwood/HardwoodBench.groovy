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
package xolve.hardwood

import org.apache.arrow.memory.RootAllocator
import xolve.Query
import xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * Reading and writing the sales files with Hardwood against Xolve's own scan and parquet-java's writer.
 * Usage: HardwoodBench [rows=N] (per file; 8 files) [runs=N]
 */
class HardwoodBench {
    static final os = (com.sun.management.OperatingSystemMXBean) java.lang.management.ManagementFactory.operatingSystemMXBean

    /** [the best time, the processor time of a run on average], in ms: Hardwood decodes and encodes on threads of its own */
    static List<Double> best(int runs, Closure work) {
        long cpu = os.processCpuTime
        double ms = (1..runs).collect { long t = System.nanoTime(); work(); (System.nanoTime() - t) / 1e6d }.min()
        [ms, (os.processCpuTime - cpu) / 1e6d / runs]
    }

    /** the scan alone: every batch decoded, nothing done with it */
    static volatile long sink

    static long scan(Query q) {
        long rows = 0, ids = 0
        new RootAllocator().withCloseable { a -> q.build(Query.backend('cpu'), a).withCloseable { op ->
            def b
            while ((b = op.next()) != null) {
                rows += b.rowCount
                def id = (org.apache.arrow.vector.IntVector) b.vector('id')
                ids += id.get(0) + id.get(b.rowCount - 1)             // the batch is there, first row to last
            }
        } }
        sink += ids
        rows
    }

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '2000000') as int, runs = (opts.runs ?: '5') as int
        Path base = Path.of("build/hardwood-bench-$rows").toAbsolutePath()
        Map<String, Path> data = ['uncompressed', 'snappy', 'zstd'].collectEntries { [it, base.resolve(it)] }
        System.setProperty('xolve.parquet', 'xolve')          // Query.parquet and a plain write are Xolve's own here
        if (!Files.exists(base)) {
            SalesData.write(data.uncompressed, rows, 8)
            ['snappy', 'zstd'].each { Query.parquet(data.uncompressed).write(data[it], compression: it, parallel: 8) }
        }
        def cpu = Query.backend('cpu')
        Map<String, Closure<Query>> of = [xolve: { Path p -> Query.parquet(p) }, hardwood: { Path p -> HardwoodFormat.query(p) }]
        Map<String, Closure> reads = [
                'scan, all 7 columns'         : { Query q -> scan(q) },
                'scan, 4 numeric columns'     : { Query q -> scan(q.project(id: 'id', region: 'region', price: 'price', qty: 'qty')) },
                'filter and GROUP BY region'  : { Query q -> q.filter('price > 20 && qty != null').aggregate(['region'], count(), sum('tax', 'tax')).execute(cpu).rows.size() },
                "count where category = books": { Query q -> q.filter("category == 'books'").aggregate([], count()).execute(cpu).rows.size() },
                'GROUP BY category'           : { Query q -> q.aggregate(['category'], count(), sum('price', 'price')).execute(cpu).rows.size() },
                'id in 1% of the rows'        : { Query q -> q.filter("id >= ${rows * 3} && id < ${(long) (rows * 3.08)}").aggregate([], count(), sum('price', 'price')).execute(cpu).rows.size() }]
        println "READ (${rows * 8} rows in 8 files, best of $runs, ms)"
        data.each { String codec, Path p ->
            def codecs = HardwoodScan.open(Files.list(p).withCloseable { it.findFirst().get() }).withCloseable { it.fileMetaData.rowGroups()[0].columns()*.metaData()*.codec().unique() }
            println "  $codec: ${Files.list(p).withCloseable { it.mapToLong { Files.size(it) }.sum() }.intdiv(1_000_000)} MB, $codecs"
        }
        println String.format('%-30s %-13s %8s %9s %14s', 'query', 'files', 'Xolve', 'Hardwood', 'CPU ms x/h')
        reads.each { String name, Closure work ->
            data.each { String codec, Path p ->
                def answers = of.collect { String who, Closure<Query> q -> work(q(p)) }
                assert answers.unique().size() == 1 && (!name.startsWith('scan') || answers[0] == rows * 8L)
                def ms = of.collectEntries { String who, Closure<Query> q -> [who, best(runs) { work(q(p)) }] }
                println String.format('%-30s %-13s %8.0f %9.0f %7.0f/%.0f', name, codec, ms.xolve[0], ms.hardwood[0], ms.xolve[1], ms.hardwood[1])
            }
        }
        println "\nWRITE (the uncompressed files copied, best of $runs, ms)"
        println String.format('%-30s %-13s %8s %9s %12s %14s', 'writers', 'compression', 'Xolve', 'Hardwood', 'size MB x/h', 'CPU ms x/h')
        [1, 8].each { int parallel ->
            ['uncompressed', 'snappy', 'zstd'].each { String codec ->
                def sizes = [:]
                def ms = [xolve: null, hardwood: HardwoodFormat.INSTANCE].collectEntries { String who, format ->
                    Path out = base.resolve("out-$who")
                    def o = [compression: codec, parallel: parallel] + (format == null ? [:] : [format: format])
                    def w = { Query.parquet(data.uncompressed).write(o, out, cpu) }
                    def t = best(Math.min(runs, 3), w)
                    sizes[who] = Files.list(out).withCloseable { it.mapToLong { Files.size(it) }.sum() } / 1e6d
                    [who, t]
                }
                println String.format('%-30s %-13s %8.0f %9.0f %6.0f/%-5.0f %7.0f/%.0f', "$parallel at once", codec, ms.xolve[0], ms.hardwood[0], sizes.xolve, sizes.hardwood, ms.xolve[1], ms.hardwood[1])
            }
        }
        System.exit(0)
    }
}
