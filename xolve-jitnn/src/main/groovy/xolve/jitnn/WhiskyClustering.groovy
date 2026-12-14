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
package xolve.jitnn

import ai.beestream.jitnn.Backend
import ai.beestream.jitnn.JitnnRuntime
import ai.beestream.jitnn.Tensor
import ai.beestream.jitnn.ml.KMeans
import org.apache.arrow.memory.RootAllocator
import xolve.Query
import xolve.Result
import xolve.io.ParquetFiles
import xolve.ops.ParquetScan

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.*

/**
 * Whisky clustering as a query: Parquet -> Xolve scan -> jitNN k-means predict over the Arrow
 * columns (no copy) -> Xolve aggregate per cluster. The 86 real distillery profiles (the data set
 * from the Groovy + Flink + TornadoVM posts) seed a synthetic data set of any size.
 * <p>
 * Usage: WhiskyClustering [rows=N] [k=N] [runs=N]
 */
class WhiskyClustering {
    static final List<String> FLAVOURS = ['Body', 'Sweetness', 'Smoky', 'Medicinal', 'Tobacco', 'Honey',
                                          'Spicy', 'Winey', 'Nutty', 'Malty', 'Fruity', 'Floral']

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (opts.rows ?: '2000000') as int, k = (opts.k ?: '5') as int, runs = (opts.runs ?: '2') as int
        def real = WhiskyClustering.getResource('/whiskey.csv').readLines().tail()*.split(',')
        Path dir = Path.of("build/whiskies-$rows")
        if (!Files.exists(dir.resolve('part-0.parquet'))) generate(dir, real, rows)

        // the same starting centres on every backend (k of the real distilleries), so results compare
        float[] init = (0..<k).collectMany { int c -> real[c * real.size().intdiv(k)][2..-1].collect { it as float } } as float[]

        Map<Backend, Result> results = [:]
        [Backend.TORNADO, Backend.CPU].each { Backend backend ->
            println "\n=== jitNN backend $backend"
            JitnnRuntime.setBackend(backend)
            def model = fit(dir, k, init)
            println "  centres (nearest real distillery):"
            def centres = model.centres().toFloatArray()
            (0..<k).each { int c ->
                float[] centre = centres[(c * 12)..<((c + 1) * 12)] as float[]
                def top = FLAVOURS.withIndex().sort { -centre[it[1]] }.take(3).collect { "${it[0]} ${String.format('%.1f', centre[it[1]])}" }
                println "    $c: ${nearest(real, centre).padRight(14)} ${top.join(', ')}"
            }
            def query = Query.parquet(dir)
                    .then { child, alloc -> new TensorModelOperator(child, FLAVOURS, 'cluster', new KMeansModel(model), alloc) }
                    .aggregate(['cluster'], count(), avg('Smoky'), avg('Medicinal'), avg('Sweetness'), avg('Fruity'))
            Result r = null
            runs.times { r = query.execute(Query.backend('cpu')) }   // Xolve's own kernels aren't used here
            printf '  query: %.0f ms (run %d)%n', r.nanos / 1e6d, runs
            r.profile.each { println "    $it" }
            System.setProperty('xolve.jitnn.copy', 'true')
            Result copied = null
            runs.times { copied = query.execute(Query.backend('cpu')) }
            System.clearProperty('xolve.jitnn.copy')
            def modelMs = { Result x -> x.profile.find { it.contains('TensorModel') }.find(/([\d.]+) ms/) { m, v -> v } }
            printf '  model operator: %s ms with tensors over the Arrow buffers, %s ms with features copied (run %d of each)%n',
                    modelMs(r), modelMs(copied), runs
            println r.table(['cluster']).readLines().collect { '    ' + it }.join('\n')
            results[backend] = r
        }

        def gpu = results[Backend.TORNADO].rows.collectEntries { [it.cluster, it.count] }
        def cpu = results[Backend.CPU].rows.collectEntries { [it.cluster, it.count] }
        long moved = gpu.keySet().sum { Math.abs(((long) gpu[it]) - ((long) (cpu[it] ?: 0L))) } as long
        printf '%nGPU vs CPU backend: cluster sizes differ by %,d of %,d rows in total%n', moved.intdiv(2), rows
    }

    static KMeans fit(Path dir, int k, float[] init) {
        new RootAllocator().withCloseable { alloc ->
            def scan = new ParquetScan(ParquetScan.list(dir), FLAVOURS, alloc, 64 * 1024)
            try {
                def sample = scan.next()   // one batch of 65,536 rows to train on
                long t = System.nanoTime()
                def km = new KMeans(k, 100, 1e-4f, 1, 42L).fit(ColumnTensors.features(sample, FLAVOURS), Tensor.of(init, k, 12))
                printf '  fit on %,d rows: %d iterations, inertia %.0f, %.0f ms%n', sample.rowCount, km.iterations(), km.inertia(), (System.nanoTime() - t) / 1e6d
                km
            } finally {
                scan.close()
            }
        }
    }

    static String nearest(List<String[]> real, float[] centre) {
        real.min { String[] row -> (0..<12).sum { int j -> Math.pow((row[j + 2] as double) - centre[j], 2) } as double }[1]
    }

    static void generate(Path dir, List<String[]> real, int rows) {
        def schema = ParquetFiles.schema("message whisky { required binary distillery (UTF8); ${FLAVOURS.collect { "required float $it;" }.join(' ')} }")
        int files = Math.max(1, rows.intdiv(500_000))
        def r = new Random(42)
        print "Writing ${String.format('%,d', rows)} whisky profiles to $dir ... "
        (0..<files).each { int f ->
            int n = rows.intdiv(files)
            ParquetFiles.write(dir.resolve("part-${f}.parquet"), schema, (0..<n).collect { int i ->
                def row = real[r.nextInt(real.size())]
                Map<String, Object> m = [distillery: row[1]]
                FLAVOURS.eachWithIndex { String fl, int j -> m[fl] = (float) Math.min(4d, Math.max(0d, (row[j + 2] as double) + r.nextGaussian() * 0.5d)) }
                m
            }.iterator())
        }
        println 'done'
    }

    /** k-means prediction: the nearest centre for each row */
    static class KMeansModel implements TensorModelOperator.Model {
        final KMeans km
        KMeansModel(KMeans km) { this.km = km }
        String getName() { 'kmeans' }
        int[] apply(Tensor features) { km.predict(features) }
    }
}
