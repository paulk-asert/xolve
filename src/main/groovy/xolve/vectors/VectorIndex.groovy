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
package xolve.vectors

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.types.pojo.Field
import xolve.Query
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.expr.Vectors
import xolve.io.ParquetBatchWriter
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.ops.Operator

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path
import java.util.stream.IntStream

/**
 * An inverted-file (IVF) index over a table's vector column, kept as files beside nothing else:
 * the table clustered. k-means puts the vectors in {@code lists} clusters; each cluster's rows (every
 * column) go to a Parquet file of their own, and the centroids and a description to
 * {@code _centroids.f32} and {@code _index.json}. Those start with '_', so the directory is still an
 * ordinary table, every row in it: an exact search over it reads every list. An approximate search
 * reads only the {@code nprobe} lists whose centroids are nearest the query, and scores their rows
 * exactly; a row in a list not probed is not a candidate, which is where recall is lost.
 * <pre>
 * def index = VectorIndex.build(source, 'embedding', target, lists: 256)
 * index.query(q, 16).project(id: 'id', score: Vectors.cosine('embedding', q)).topK(10, 'score')
 * </pre>
 * Clustering: spherical k-means (unit vectors, by inner product) for cosine and dot product, plain
 * k-means for Euclidean distance, on a sample, from a seeded random start.
 */
@CompileStatic
class VectorIndex {
    static final String DESCRIPTION = '_index.json'
    static final String CENTROIDS = '_centroids.f32'

    final Path dir
    final String column
    /** cosine, dot or euclidean: what the clustering and the probe use */
    final String metric
    final int dim
    final float[][] centroids
    /** each list's file name (null for an empty list) and rows */
    final List<String> files
    final long[] rows

    private VectorIndex(Path dir, String column, String metric, int dim, float[][] centroids, List<String> files, long[] rows) {
        this.dir = dir
        this.column = column
        this.metric = metric
        this.dim = dim
        this.centroids = centroids
        this.files = files
        this.rows = rows
    }

    int getLists() { centroids.length }

    long getTotalRows() { (long) rows.sum() }

    /** the directory holds an index */
    static boolean exists(Path dir) { Files.exists(dir.resolve(DESCRIPTION)) }

    static VectorIndex open(Path dir) {
        def d = (Map) new JsonSlurper().parse(dir.resolve(DESCRIPTION).toFile())
        int dim = ((Number) d.dim).intValue()
        List<Map> lists = (List<Map>) d.lists
        def buf = ByteBuffer.wrap(Files.readAllBytes(dir.resolve(CENTROIDS))).order(ByteOrder.LITTLE_ENDIAN)
        float[][] c = new float[lists.size()][dim]
        for (int i = 0; i < c.length; i++) for (int j = 0; j < dim; j++) c[i][j] = buf.getFloat()
        new VectorIndex(dir, (String) d.column, (String) d.metric, dim, c, lists.collect { (String) it.file },
                lists.collect { ((Number) it.rows).longValue() } as long[])
    }

    /**
     * Builds an index of {@code source}'s {@code column} in {@code target} (a new or empty directory).
     * Options: {@code lists} (clusters, default √rows), {@code metric} (cosine, dot or euclidean,
     * default cosine), {@code sample} (vectors k-means learns from, default 64 per list),
     * {@code iterations} (default 12), {@code seed}.
     */
    static VectorIndex build(Map<String, Object> options = [:], Object source, String column, Path target) {
        def unknown = options.keySet() - ['lists', 'metric', 'sample', 'iterations', 'seed']
        if (unknown) throw new IllegalArgumentException("index: unknown options $unknown (lists, metric, sample, iterations, seed)")
        String metric = (options.metric ?: 'cosine') as String
        if (!(metric in ['cosine', 'dot', 'euclidean'])) throw new IllegalArgumentException("index: metric cosine, dot or euclidean, not $metric")
        if (Files.isDirectory(target) && Files.list(target).withCloseable { it.findAny().present }) {
            throw new IllegalArgumentException("index: $target is not empty")
        }
        Files.createDirectories(target)
        long seed = options.seed == null ? 17L : ((Number) options.seed).longValue()
        int iterations = options.iterations == null ? 12 : ((Number) options.iterations).intValue()
        Backend cpu = new CpuBackend()

        // 1. a sample, reservoir-style, in one pass over the column
        long total = 0
        int dim = 0
        Integer listsAsked = options.lists == null ? null : ((Number) options.lists).intValue()
        int sampleSize = Math.max(256, 64 * (listsAsked ?: 1024))
        if (options.sample != null) sampleSize = ((Number) options.sample).intValue()
        List<float[]> sample = []
        def rnd = new Random(seed)
        forEachBatch(query(source).columns(column), cpu) { DeviceBatch b ->
            def col = b.device(column)
            FieldVector v = b.vector(column)
            if (dim == 0) dim = DeviceColumn.dimension(v.field)
            for (int r = 0; r < b.rowCount; r++) {
                if (!b.isSelected(r) || v.isNull(r)) continue
                total++
                if (sample.size() < sampleSize) sample << prepare(read(col, r, dim), metric)
                else {
                    long at = (long) (rnd.nextDouble() * total)
                    if (at < sampleSize) sample[(int) at] = prepare(read(col, r, dim), metric)
                }
            }
        }
        if (total == 0) throw new IllegalArgumentException("index: no vectors in $column")
        int lists = listsAsked ?: (int) Math.max(1L, Math.round(Math.sqrt((double) total)))
        lists = (int) Math.min((long) lists, (long) sample.size())

        // 2. k-means on the sample
        float[][] centroids = kmeans(sample, lists, dim, metric, iterations, rnd)

        // 3. every row to its list's file: one pass, one writer per list
        long[] counts = new long[lists]
        Map<Integer, ParquetBatchWriter> writers = [:]
        Map<String, Field> fields = null
        try {
            new RootAllocator().withCloseable { BufferAllocator allocator ->
                Operator root = query(source).build(cpu, allocator)
                try {
                    fields = root.outputFields
                    DeviceBatch b
                    DeviceBatch view = null
                    DeviceBatch viewOf = null
                    while ((b = root.next()) != null) {
                        if (b !== viewOf) {
                            if (view != null) { view.close() }
                            view = new DeviceBatch(b.capacity)
                            DeviceBatch src = b
                            src.columnNames.each { String c -> src.device(c) ? view.addDevice(src.device(c), false) : view.addVector(src.vector(c), false) }
                            view.selection = new DeviceBatch.Bitmap(allocator, Math.max(8, (b.capacity + 7) & ~7))
                            viewOf = b
                        }
                        view.rowCount = b.rowCount
                        def col = b.device(column)
                        FieldVector v = b.vector(column)
                        Map<Integer, List<Integer>> byList = [:]
                        for (int r = 0; r < b.rowCount; r++) {
                            if (!b.isSelected(r)) continue
                            // a NULL vector is in no list's neighbourhood: list 0 keeps it, so the table keeps every row
                            int l = v.isNull(r) ? 0 : nearest(centroids, prepare(read(col, r, dim), metric), metric)
                            byList.computeIfAbsent(l) { [] } << r
                        }
                        byList.each { Integer l, List<Integer> rs ->
                            def sel = view.selection
                            for (int i = 0; i < (b.rowCount + 7) >> 3; i++) sel.buf.setByte(DeviceColumn.HEADER + i, 0)
                            for (int r : rs) {
                                long off = DeviceColumn.HEADER + (r >> 3)
                                sel.buf.setByte(off, sel.buf.getByte(off) | (1 << (r & 7)))
                            }
                            def w = writers.computeIfAbsent(l) { Integer k -> new ParquetBatchWriter(target.resolve(listFile(k)), root.outputFields, [:]) }
                            w.write(view)
                            counts[l] += rs.size()
                        }
                    }
                    view?.close()
                } finally {
                    root.close()
                }
            }
        } finally {
            writers.values().each { it.close() }
        }

        // 4. the centroids and the description
        def out = ByteBuffer.allocate(lists * dim * 4).order(ByteOrder.LITTLE_ENDIAN)
        centroids.each { float[] c -> c.each { out.putFloat(it) } }
        Files.write(target.resolve(CENTROIDS), out.array())
        List<String> names = (0..<lists).collect { int l -> counts[l] > 0 ? listFile(l) : null }
        Files.writeString(target.resolve(DESCRIPTION), JsonOutput.prettyPrint(JsonOutput.toJson([
                version: 1, column: column, metric: metric, dim: dim, rows: (long) counts.sum(),
                lists  : (0..<lists).collect { int l -> [file: names[l], rows: counts[l]] }])))
        new VectorIndex(target, column, metric, dim, centroids, names, counts)
    }

    static String listFile(int l) { String.format('list-%05d.parquet', l) }

    /** the files of the {@code nprobe} lists nearest the query (empty lists left out) */
    List<Path> probe(float[] q, int nprobe) {
        if (q.length != dim) throw new IllegalArgumentException("a query of ${q.length} dimensions for an index of $dim")
        float[] p = prepare(q, metric)
        def order = (0..<lists).findAll { int l -> files[l] != null }
                .sort { int l -> metric == 'euclidean' ? (double) l2(centroids[l], p) : -(double) dot(centroids[l], p) }
        order.take(Math.max(1, nprobe)).collect { int l -> dir.resolve(files[l]) }
    }

    /** the same query over the probed lists only (then add the score and the top-k) */
    Query query(float[] q, int nprobe) {
        def probed = probe(q, nprobe)
        Query.parquet(probed as Object[])
    }

    /** the rows the probe of a query reads, of the index's */
    long rowsProbed(float[] q, int nprobe) {
        def probed = probe(q, nprobe)*.fileName*.toString() as Set
        long n = 0
        files.eachWithIndex { String f, int l -> if (f != null && probed.contains(f)) n += rows[l] }
        n
    }

    // ---- k-means

    static float[][] kmeans(List<float[]> sample, int k, int dim, String metric, int iterations, Random rnd) {
        // a random start: k distinct sample vectors
        List<Integer> picks = (0..<sample.size()).toList()
        Collections.shuffle(picks, rnd)
        float[][] c = new float[k][]
        for (int i = 0; i < k; i++) c[i] = sample[picks[i]].clone()
        int[] assign = new int[sample.size()]
        for (int it = 0; it < iterations; it++) {
            final float[][] cs = c
            IntStream.range(0, sample.size()).parallel().forEach { int i -> assign[i] = nearest(cs, sample[i], metric) }
            double[][] sums = new double[k][dim]
            int[] n = new int[k]
            for (int i = 0; i < sample.size(); i++) {
                int a = assign[i]
                n[a]++
                float[] x = sample[i]
                for (int j = 0; j < dim; j++) sums[a][j] += x[j]
            }
            for (int l = 0; l < k; l++) {
                if (n[l] == 0) { c[l] = sample[rnd.nextInt(sample.size())].clone(); continue }   // an empty cluster restarts
                float[] m = new float[dim]
                for (int j = 0; j < dim; j++) m[j] = (float) (sums[l][j] / n[l])
                c[l] = metric == 'euclidean' ? m : unit(m)
            }
        }
        c
    }

    static int nearest(float[][] centroids, float[] x, String metric) {
        int best = 0
        if (metric == 'euclidean') {
            float d = Float.MAX_VALUE
            for (int l = 0; l < centroids.length; l++) { float e = l2(centroids[l], x); if (e < d) { d = e; best = l } }
        } else {
            float s = -Float.MAX_VALUE
            for (int l = 0; l < centroids.length; l++) { float e = dot(centroids[l], x); if (e > s) { s = e; best = l } }
        }
        best
    }

    /** a vector as the clustering sees it: unit length for cosine and dot product */
    static float[] prepare(float[] v, String metric) { metric == 'euclidean' ? v : unit(v) }

    static float[] unit(float[] v) {
        float n = Vectors.norm(v)
        if (n == 0f) return v.clone()
        float[] u = new float[v.length]
        for (int j = 0; j < v.length; j++) u[j] = (float) (v[j] / n)
        u
    }

    static float dot(float[] a, float[] b) {
        float s = 0f
        for (int j = 0; j < a.length; j++) s += a[j] * b[j]
        s
    }

    static float l2(float[] a, float[] b) {
        float s = 0f
        for (int j = 0; j < a.length; j++) { float d = a[j] - b[j]; s += d * d }
        s
    }

    private static float[] read(DeviceColumn col, int r, int dim) {
        float[] v = new float[dim]
        int base = r * dim
        def floats = col.floats
        for (int j = 0; j < dim; j++) v[j] = floats.get(base + j)
        v
    }

    private static Query query(Object source) {
        source instanceof Query ? (Query) source : Query.parquet(source)
    }

    private static void forEachBatch(Query q, Backend backend, Closure body) {
        new RootAllocator().withCloseable { BufferAllocator allocator ->
            Operator root = q.build(backend, allocator)
            try {
                DeviceBatch b
                while ((b = root.next()) != null) body.call(b)
            } finally {
                root.close()
            }
        }
    }
}
