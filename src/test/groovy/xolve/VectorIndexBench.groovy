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

import xolve.expr.Vectors
import xolve.vectors.VectorIndex

import java.nio.file.Files
import java.nio.file.Path

/**
 * Exact search against an IVF index: clustered vectors (as embeddings are), recall@10 and time
 * per query, exact (every row scored in the kernel) and probing a few lists:
 * gradle vectorIndexBench -Pargs="rows=500000 dim=128 lists=700 dir=/path/for/data [backend=cpu|auto]"
 */
class VectorIndexBench {
    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '500000') as int, dim = (opts.dim ?: '128') as int, centres = (opts.centres ?: '200') as int
        int lists = (opts.lists ?: '700') as int, queries = (opts.queries ?: '20') as int
        Path dir = Path.of(opts.dir ?: 'build/vector-bench').resolve("v-${rows}x${dim}")
        def backend = Query.backend((opts.backend ?: 'cpu') as String)
        def rnd = new Random(31)
        float[][] c = new float[centres][dim]
        for (int i = 0; i < centres; i++) for (int j = 0; j < dim; j++) c[i][j] = (float) rnd.nextGaussian()
        Path source = dir.resolve('source.parquet')
        if (!Files.exists(source)) {
            Files.createDirectories(dir)
            println "Writing ${String.format('%,d', rows)} vectors of $dim to $source"
            def data = (0..<rows).collect { int i ->
                float[] v = new float[dim]
                int k = rnd.nextInt(centres)
                for (int j = 0; j < dim; j++) v[j] = (float) (c[k][j] + 0.35 * rnd.nextGaussian())
                [id: i, category: i % 5, emb: v] as Map<String, Object>
            }
            VectorTest.write(source, data, dim)
        }
        Path ivf = dir.resolve("ivf-$lists")
        VectorIndex index
        if (VectorIndex.exists(ivf)) index = VectorIndex.open(ivf)
        else {
            long t0 = System.nanoTime()
            index = VectorIndex.build(source, 'emb', ivf, lists: lists)
            printf('Index: %d lists built in %.1f s%n', index.lists, (System.nanoTime() - t0) / 1e9)
        }
        def qr = new Random(77)
        List<float[]> qs = (0..<queries).collect {
            float[] q = new float[dim]
            int k = qr.nextInt(centres)
            for (int j = 0; j < dim; j++) q[j] = (float) (c[k][j] + 0.35 * qr.nextGaussian())
            q
        }
        def top = { Query q, float[] v -> q.project(id: 'id', score: Vectors.cosine('emb', v)).topK(10, 'score').execute(backend).rows.collect { it.id } }
        // warm up
        2.times { top(Query.parquet(source), qs[0]); top(index.query(qs[0], 8), qs[0]) }
        List<List<Object>> exact = []
        long t0 = System.nanoTime()
        qs.each { exact << top(Query.parquet(source), it) }
        double exactMs = (System.nanoTime() - t0) / 1e6 / queries
        printf('%,d vectors of %d, %s backend, %d queries:%n', rows, dim, backend.name, queries)
        printf('  exact: %8.1f ms a query, every row scored%n', exactMs)
        [4, 8, 16, 32, 64].findAll { it <= index.lists }.each { int nprobe ->
            double recall = 0
            long read = 0
            long t1 = System.nanoTime()
            qs.eachWithIndex { float[] q, int i ->
                def got = top(index.query(q, nprobe), q)
                recall += got.intersect(exact[i]).size() / 10d
            }
            double ms = (System.nanoTime() - t1) / 1e6 / queries
            qs.each { read += index.rowsProbed(it, nprobe) }
            printf('  nprobe %3d: %8.1f ms a query (%.1fx), recall@10 %.3f, %.1f%% of rows read%n', nprobe, ms, exactMs / ms,
                    recall / queries, 100d * read / queries / rows)
        }
    }
}
