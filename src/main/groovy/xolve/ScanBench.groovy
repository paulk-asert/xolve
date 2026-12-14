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
import xolve.io.SalesData
import xolve.ops.ParquetScan

import java.nio.file.Files
import java.nio.file.Path

/**
 * Parquet scan throughput, one configuration at a time: parquet-column's ColumnReader (the old
 * path) against the page decoder, with and without row-group prefetch and parallel column decoding.
 * <p>
 * Usage: ScanBench [rows=N] [files=N] [path=dir] [columns=a,b] [batch=N] [runs=N]
 */
@CompileStatic
class ScanBench {
    static void main(String[] argv) {
        Map<String, String> opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int, files = (opts.files ?: '4') as int
        int batch = (opts.batch ?: '65536') as int, runs = (opts.runs ?: '5') as int
        Path dir = opts.path ? Path.of(opts.path) : Path.of("build/sales-$rows-$files")
        if (!opts.path && !Files.exists(dir)) SalesData.write(dir, rows, files)
        def paths = ParquetScan.list(dir)
        List<String> columns = opts.columns ? opts.columns.split(',').toList() : null

        println "Scanning ${paths.size()} file(s) in $dir, columns ${columns ?: 'all'}, batches of $batch, best of $runs"
        def configs = [
            ['ColumnReader (before)', false, false, false],
            ['page decoder', true, false, false],
            ['page decoder + prefetch', true, true, false],
            ['page decoder + prefetch + parallel columns', true, true, true],
        ]
        double base = 0
        configs.each { List c ->
            long best = Long.MAX_VALUE, total = 0
            String detail = ''
            runs.times {
                new RootAllocator().withCloseable { alloc ->
                    def scan = new ParquetScan(paths, columns, alloc, batch)
                    scan.fastDecoder = (boolean) c[1]; scan.prefetch = (boolean) c[2]; scan.parallel = (boolean) c[3]
                    long start = System.nanoTime(), n = 0
                    try {
                        def b
                        while ((b = scan.next()) != null) n += b.rowCount
                    } finally {
                        scan.close()
                    }
                    best = Math.min(best, System.nanoTime() - start)
                    total = n
                    detail = scan.stats.detail
                }
            }
            double ms = best / 1e6d
            if (base == 0) base = ms
            printf '  %-44s %8.1f ms  %7.1f M rows/s  %5.1fx   (%s)%n', c[0], ms, total / ms / 1000, base / ms, detail
        }
    }
}
