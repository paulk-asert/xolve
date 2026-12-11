package org.apache.xolve.hop

import org.apache.hop.core.HopEnvironment
import org.apache.xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path

/**
 * The same GROUP BY on Hop's local engine, from Hop's own transforms and as one XolveQuery transform:
 * gradle :xolve-hop:hopDemo -Pargs="rows=1000000 files=4 runs=5 dir=/path/for/data"
 */
class HopDemo {
    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int, nFiles = (opts.files ?: '4') as int, runs = (opts.runs ?: '5') as int
        Path base = Path.of(opts.dir ?: 'build/hop-demo').resolve("sales-${rows}x${nFiles}")
        List<Path> files
        if (Files.isDirectory(base) && org.apache.xolve.io.XolvePaths.dataFiles(base, '.parquet').size() == nFiles) {
            files = org.apache.xolve.io.XolvePaths.dataFiles(base, '.parquet')
        } else {
            println "Writing $nFiles file(s) of ${String.format('%,d', rows)} rows to $base"
            files = SalesData.write(base, rows, nFiles)
        }
        HopEnvironment.init()
        Map<String, List<Double>> times = [hop: [], xolve: []]
        List<Map<String, Object>> last = [:].with { [] }
        runs.times { int i ->
            long t0 = System.nanoTime()
            def h = XolveHopTest.run(XolveHopTest.hopOnly(files), 'out')
            long t1 = System.nanoTime()
            def x = XolveHopTest.run(XolveHopTest.withXolve(XolveHopTest.SQL, base, opts.backend ?: 'cpu'), 'out')
            long t2 = System.nanoTime()
            times.hop << (t1 - t0) / 1e6d
            times.xolve << (t2 - t1) / 1e6d
            if (i == 0) {
                def hb = XolveHopTest.byRegion(h), xb = XolveHopTest.byRegion(x)
                println "Groups: Hop ${hb.size()}, Xolve ${xb.size()}; counts equal: ${hb.every { k, v -> ((Number) v.n).longValue() == ((Number) xb[k].n).longValue() }}"
            }
        }
        println "${String.format('%,d', rows * nFiles)} rows, $runs runs, ms (first, best, median):"
        times.each { String k, List<Double> t ->
            def sorted = t.sort(false)
            println String.format('  %-6s %8.0f %8.0f %8.0f', k, t[0], sorted[0], sorted[sorted.size().intdiv(2)])
        }
        println String.format('Best against best: Xolve %.1fx faster', times.hop.min() / times.xolve.min())
    }
}
