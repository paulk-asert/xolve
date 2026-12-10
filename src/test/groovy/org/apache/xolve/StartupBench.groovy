package org.apache.xolve

import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant

import static org.apache.xolve.ops.HashAggregate.count
import static org.apache.xolve.ops.HashAggregate.sum

/**
 * What a short-lived Xolve process spends before and on its first query: start-up (process start to
 * main), the first query (which generates and compiles its kernel) and the same query again. Run it
 * with and without a Leyden AOT cache (-XX:AOTCache) to see what the cache saves.
 * Usage: StartupBench [data dir] [backend=cpu|gpu]
 */
class StartupBench {
    static void main(String[] args) {
        Instant started = ProcessHandle.current().info().startInstant().orElse(Instant.now())
        double toMain = Duration.between(started, Instant.now()).toNanos() / 1e6d
        Path data = Path.of(args.length > 0 ? args[0] : 'build/startup-data')
        def backend = Query.backend(args.length > 1 ? args[1] : 'cpu')
        if (!Files.exists(data)) SalesData.write(data, 250_000, 4)

        def query = {
            Query.parquet(data).filter('price > 20 && qty != null')
                    .project(region: 'region', revenue: 'price * qty * (1 + tax)')
                    .aggregate(['region'], sum('revenue'), count())
        }
        long t1 = System.nanoTime()
        def first = query().execute(backend)
        double firstMs = (System.nanoTime() - t1) / 1e6d
        long t2 = System.nanoTime()
        def second = query().execute(backend)
        double secondMs = (System.nanoTime() - t2) / 1e6d
        assert first.rows.size() == 8 && second.rows*.count == first.rows*.count
        if (Boolean.getBoolean('bench.profile')) println first.profile.join('\n')
        double compileMs = org.apache.xolve.codegen.KernelCompiler.compileNanos.get() / 1e6d
        int fromDisk = org.apache.xolve.codegen.KernelCompiler.loadedFromDisk.get()
        printf 'start-up %.0f ms | first query %.0f ms (%d kernel(s) %s %.0f ms) | again %.0f ms | %s%n',
                toMain, firstMs, org.apache.xolve.codegen.KernelCompiler.compiled.get(), fromDisk ? 'loaded from disk in' : 'compiled in',
                compileMs, secondMs, first.backend
    }
}
