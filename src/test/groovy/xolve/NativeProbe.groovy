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

import org.apache.arrow.memory.RootAllocator
import xolve.ops.HashAggregate
import xolve.ops.ParquetScan

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * Does Xolve's data path survive a GraalVM native image? A Parquet scan into Arrow and TornadoVM's
 * arrays, then the host-side hash aggregate: no kernel generated, since an image can't define classes
 * at run time (that part is roadmap item 30). Usage: NativeProbe [data dir]
 */
class NativeProbe {
    /** where the time goes without a JIT: the scan's thread pool, and writes through TornadoVM's arrays */
    @groovy.transform.CompileStatic
    static void diagnose() {
        println "commonPool parallelism ${java.util.concurrent.ForkJoinPool.commonPool().parallelism}, processors ${Runtime.runtime.availableProcessors()}"
        int n = 1_000_000
        def fa = new uk.ac.manchester.tornado.api.types.arrays.FloatArray(n)
        float[] plain = new float[n]
        for (int round = 0; round < 3; round++) {
            long t = System.nanoTime()
            for (int i = 0; i < n; i++) fa.set(i, (float) i)
            long t2 = System.nanoTime()
            for (int i = 0; i < n; i++) plain[i] = (float) i
            long t3 = System.nanoTime()
            printf '1M writes: TornadoVM FloatArray %.1f ms, float[] %.1f ms%n', (t2 - t) / 1e6d, (t3 - t2) / 1e6d
        }
        // Arrow: writing values into a vector, as the decoders do
        new org.apache.arrow.memory.RootAllocator().withCloseable { org.apache.arrow.memory.RootAllocator alloc ->
            def v = new org.apache.arrow.vector.Float4Vector('f', alloc)
            v.allocateNew(n)
            for (int round = 0; round < 3; round++) {
                long t = System.nanoTime()
                for (int i = 0; i < n; i++) v.set(i, (float) i)
                long t2 = System.nanoTime()
                for (int i = 0; i < n; i++) v.setSafe(i, (float) i)
                long t3 = System.nanoTime()
                def buf = v.dataBuffer
                for (int i = 0; i < n; i++) buf.setFloat(((long) i) * 4L, (float) i)
                long t4 = System.nanoTime()
                printf 'Arrow 1M writes: set %.1f ms, setSafe %.1f ms, ArrowBuf.setFloat %.1f ms%n', (t2 - t) / 1e6d, (t3 - t2) / 1e6d, (t4 - t3) / 1e6d
            }
            v.close()
        }
        // parquet-java alone: opening a file (footer), then reading its row groups' pages
        def file = java.nio.file.Files.list(java.nio.file.Path.of('build/startup-data')).withCloseable { s -> s.filter { java.nio.file.Path p -> p.toString().endsWith('.parquet') }.findFirst().get() }
        for (int round = 0; round < 3; round++) {
            long t = System.nanoTime()
            def options = org.apache.parquet.ParquetReadOptions.builder(new org.apache.parquet.conf.PlainParquetConfiguration()).build()
            def reader = org.apache.parquet.hadoop.ParquetFileReader.open(xolve.io.PathInputFiles.inputFile(file), options)
            long t2 = System.nanoTime()
            int groups = reader.rowGroups.size()
            for (int g = 0; g < groups; g++) reader.readRowGroup(g)
            long t3 = System.nanoTime()
            reader.close()
            printf 'parquet-java: open %.1f ms, read %d row group(s) %.1f ms%n', (t2 - t) / 1e6d, groups, (t3 - t2) / 1e6d
        }
    }

    static void main(String[] args) {
        if (args.length > 1 && args[1] == 'diagnose') { diagnose(); return }
        long start = System.nanoTime()
        Path dir = Path.of(args.length > 0 ? args[0] : 'build/startup-data')
        List<Path> files = Files.list(dir).withCloseable { it.filter { it.toString().endsWith('.parquet') }.sorted().toList() }
        new RootAllocator().withCloseable { allocator ->
            def scan = new ParquetScan(files, ['region', 'price', 'qty'], allocator)
            def agg = new HashAggregate(scan, ['region'], [sum('price'), count()], allocator)
            try {
                def out = agg.next()
                def rows = Result.rowsOf(out, Integer.MAX_VALUE).sort { it.region }
                rows.each { println it }
                println agg.stats
                println scan.stats
                println "${rows.size()} groups, ${rows.sum { it.count }} rows, ${String.format('%.0f', (System.nanoTime() - start) / 1e6)} ms"
            } finally {
                agg.close()
            }
        }
    }
}
