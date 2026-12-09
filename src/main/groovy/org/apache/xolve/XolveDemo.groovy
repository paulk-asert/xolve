package org.apache.xolve

import org.apache.xolve.ai.BatchModel
import org.apache.xolve.codegen.KernelCompiler
import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path

import static org.apache.xolve.ops.HashAggregate.*

/**
 * End-to-end demo: Parquet -> device-visible Arrow batches -> one fused, generated kernel
 * (filter + projections, SQL null semantics) on CPU or GPU -> hash aggregation.
 * <p>
 * Usage: XolveDemo [cpu|gpu|auto] [rows=N] [files=N] [runs=N] [data=dir] [printKernel]
 */
class XolveDemo {
    static void main(String[] argv) {
        def mode = argv ? argv[0] : 'auto'
        def opts = argv.drop(1).collectEntries { String a -> a.contains('=') ? a.split('=', 2).toList() : [a, 'true'] }
        if (opts.bench) { KernelBench.run(Query.backend(mode), opts); return }
        int rows = (opts.rows ?: '1000000') as int
        int files = (opts.files ?: '4') as int
        int runs = (opts.runs ?: '3') as int
        Path dir = Path.of(opts.data ?: 'build/sales')
        KernelCompiler.verbose = opts.printKernel as boolean

        if (!Files.isDirectory(dir) || !Files.list(dir).withCloseable { it.findAny().present }) {
            print "Writing ${files} x ${String.format('%,d', rows)} rows of sales data to $dir ... "
            long t = System.nanoTime()
            SalesData.write(dir, rows, files)
            printf '%.1f s%n', (System.nanoTime() - t) / 1e9d
        }

        def backend = Query.backend(mode)
        println "Backend: ${backend.name}\n"

        def query = Query.parquet(dir)
                .filter('price > 20 && qty != null')
                .project(region: 'region',
                        revenue: 'price * qty * (1 + tax)',
                        discounted: 'qty >= 10 ? price * qty * 0.9 : price * qty',
                        oddRatio: 'sqrt(price) / (qty - 5)')        // qty == 5 divides by zero -> NULL
                .aggregate(['region'], sum('revenue'), avg('discounted'), count(), count('oddRatio'))

        Result result = null
        runs.times { int i ->
            result = query.execute(backend)
            printf 'run %d: %.1f ms%n', i + 1, result.nanos / 1e6d
        }
        println "\n${result.table(['region'])}\n"
        println 'Profile (last run, operator time excludes children):'
        result.profile.each { println "  $it" }

        if (backend.name != 'cpu') {
            def reference = query.execute(new CpuBackend())
            println "\nSame plan on the CPU backend: ${compare(result, reference)}"
        }
        if (query.fuse) {
            query.fuse = false
            Result unfused = null
            runs.times { unfused = query.execute(backend) }
            query.fuse = true
            printf '%nUnfused (FilterProject + HashAggregate): %.1f ms (run %d)%n', unfused.nanos / 1e6d, runs
            unfused.profile.each { println "  $it" }
            println "Fused vs unfused: ${compare(result, unfused)}"
        }

        println '\nIn-process model over filtered rows (stand-in for jitLLM):'
        def enriched = Query.parquet(dir)
                .filter('price > 150')
                .enrich('sentiment', 'review', new KeywordSentiment())
                .aggregate(['sentiment'], count(), avg('price'))
                .execute(backend)
        println enriched.table(['sentiment'])
        if (opts.printKernel) result.kernels.each { println "\n$it" }
    }

    static String compare(Result a, Result b) {
        def key = { Map r -> r.region }
        def bByKey = b.rows.collectEntries { [key(it), it] }
        double worst = 0
        a.rows.each { Map r ->
            Map o = (Map) bByKey[key(r)]
            r.each { k, v ->
                if (v instanceof Number) {
                    double x = (v as Number).doubleValue(), y = (o[k] as Number).doubleValue()
                    worst = Math.max(worst, Math.abs(x - y) / Math.max(1e-9d, Math.abs(y)))
                } else assert v == o[k]
            }
        }
        String.format('%d groups, max relative difference %.2e %s', a.rows.size(), worst, worst == 0 ? '(identical)' : worst < 1e-5 ? '(float rounding)' : '(MISMATCH)')
    }

    /** A trivial model so the operator can be shown without a GGUF file; JitLlmModel is the real thing. */
    static class KeywordSentiment implements BatchModel {
        String getName() { 'keyword-sentiment' }

        List<String> apply(List<String> inputs) {
            inputs.collect { String s ->
                if (s == null) return null
                s =~ /(?i)great|quickly|again/ ? 'positive' : 'negative'
            }
        }
    }
}
