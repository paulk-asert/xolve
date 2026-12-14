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
package xolve

import groovy.transform.CompileStatic
import org.apache.arrow.memory.RootAllocator
import xolve.exec.CpuBackend

import java.nio.file.Files
import java.nio.file.Path

/**
 * Query.write throughput: a data set scanned (every column) and written back as Parquet with each
 * compression, against the scan alone. {@code ./gradlew writeBench -Pargs="build/sales [runs]"}
 */
@CompileStatic
class WriteBench {
    static void main(String[] args) {
        Path data = Path.of(args.length > 0 ? args[0] : 'build/sales')
        int runs = args.length > 1 ? args[1] as int : 3
        Path out = Files.createTempDirectory('xolve-write')
        def backend = new CpuBackend()
        long rows = 0
        double scan = best(runs) {
            new RootAllocator().withCloseable { a ->
                Query.parquet(data).build(backend, a).withCloseable { op -> long n = 0; def b; while ((b = op.next()) != null) n += b.rowCount; rows = n }
            }
        }
        println String.format('%,d rows; scan alone (every column): %.0f ms', rows, scan)
        ['uncompressed', 'snappy', 'zstd'].each { String codec ->
            Path file = out.resolve(codec + ".parquet")
            double ms = best(runs) { Query.parquet(data).write(file, compression: codec, backend) }
            println String.format('  parquet %-13s %6.0f ms  %6.1f MB  (%.1f M rows/s)', codec, ms, Files.size(file) / 1e6d, rows / ms / 1000)
        }
        Path parts = out.resolve('parts')
        [1, 2, 4, Runtime.runtime.availableProcessors()].unique().each { int n ->
            WriteResult last = null
            double ms = best(runs) { last = Query.parquet(data).write(parts, compression: 'snappy', parallel: n, backend) }
            println String.format('  parquet snappy, a directory, parallel %2d: %6.0f ms  %d files  (%.1f M rows/s)', n, ms, last.files.size(), rows / ms / 1000)
        }
        out.toFile().deleteDir()
    }

    static double best(int runs, Closure work) {
        double best = Double.MAX_VALUE
        (runs + 1).times { int i ->
            long t = System.nanoTime()
            work()
            if (i > 0) best = Math.min(best, (System.nanoTime() - t) / 1e6d)   // the first is warm-up
        }
        best
    }
}
