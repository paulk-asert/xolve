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
import ai.beestream.jitnn.F
import ai.beestream.jitnn.JitnnRuntime
import ai.beestream.jitnn.Tensor
import groovy.transform.CompileStatic
import org.apache.ignite.Ignite
import org.apache.ignite.lang.IgniteCallable
import org.apache.ignite.resources.IgniteInstanceResource
import xolve.ignite.IgniteScan
import xolve.ignite.XolveIgnite

import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

/**
 * k-means over an Ignite cache, where its partitions are: Lloyd's algorithm, as jitNN's KMeans has it,
 * with each iteration's work done on every node. A node turns its rows into one tensor once and keeps it
 * for the fit; then each iteration sends it the centres, and it sends back each cluster's row count and
 * sums. Only those cross the network, never the rows. The sums are added in the order of the nodes' ids.
 * <p>
 * It stops as jitNN's does: when no row changes cluster, or the centres move less than tol times the
 * mean variance of the features.
 */
@CompileStatic
class IgniteKMeans {
    final XolveIgnite table
    final List<String> features
    final int k, maxIter
    final float tol
    int threads = 4
    Backend backend = Backend.CPU

    float[] centres
    double inertia
    int iterations
    long rows, loadNanos, stepNanos

    IgniteKMeans(XolveIgnite table, List<String> features, int k, int maxIter = 100, float tol = 1e-4f) {
        this.table = table
        this.features = features
        this.k = k
        this.maxIter = maxIter
        this.tol = tol
    }

    IgniteKMeans fit(float[] init) {
        int d = features.size()
        def id = UUID.randomUUID()
        try {
            long t = System.nanoTime()
            List<Moments> loaded = run(new Load(id: id, cache: table.cache, type: table.type, features: features, threads: threads, backend: backend))
            loadNanos = System.nanoTime() - t
            rows = loaded.sum { Moments m -> m.rows } as long
            double variance = 0
            for (int j = 0; j < d; j++) {
                double sum = 0, squares = 0
                for (Moments m : loaded) { sum += m.sums[j]; squares += m.squares[j] }
                variance += squares / rows - (sum / rows) * (sum / rows)
            }
            double enough = tol * variance / d

            float[] c = init.clone()
            t = System.nanoTime()
            iterations = 0
            while (iterations < maxIter) {
                List<Sums> steps = run(new Step(id: id, centres: c, k: k))
                iterations++
                float[] next = c.clone()
                double shift = 0
                for (int i = 0; i < k; i++) {
                    double n = 0
                    for (Sums s : steps) n += s.counts[i]
                    if (n == 0) continue                     // an empty cluster keeps its centre
                    for (int j = 0; j < d; j++) {
                        double sum = 0
                        for (Sums s : steps) sum += s.sums[i * d + j]
                        next[i * d + j] = (float) (sum / n)
                        shift += Math.pow((double) next[i * d + j] - c[i * d + j], 2)
                    }
                }
                c = next
                if (shift <= enough || steps.every { Sums s -> s.changed == 0L }) break
            }
            centres = c
            List<Sums> last = run(new Step(id: id, centres: c, k: k))
            inertia = last.sum { Sums s -> s.inertia } as double
            stepNanos = System.nanoTime() - t
        } finally {
            table.ignite.compute(table.ignite.cluster().forDataNodes(table.cache)).broadcast(new Free(id: id))
        }
        this
    }

    private <T> List<T> run(IgniteCallable<XolveIgnite.Part> job) {
        (List<T>) table.onEachNode(job).sort(false) { it.partitions[0] }.collect { it.value }
    }

    @CompileStatic
    static class Moments implements Serializable {
        private static final long serialVersionUID = 1
        long rows
        double[] sums, squares
    }

    @CompileStatic
    static class Sums implements Serializable {
        private static final long serialVersionUID = 1
        float[] counts, sums
        double inertia
        long changed
    }

    /** a node's rows for one fit; jitNN's work stays on one thread, as its engine records per thread */
    @CompileStatic
    static class Held {
        final ExecutorService jitnn = Executors.newSingleThreadExecutor()
        List<Integer> partitions
        Tensor x
        int[] labels

        public <T> T on(Callable<T> body) { jitnn.submit(body).get() }
    }

    /** by fit and node: a JVM can hold several nodes */
    private static final Map<String, Held> HELD = new ConcurrentHashMap<>()

    private static String key(UUID fit, Ignite node) { "$fit@${node.cluster().localNode().id()}".toString() }

    @CompileStatic
    static class Load implements IgniteCallable<XolveIgnite.Part> {
        private static final long serialVersionUID = 1
        UUID id
        String cache, type
        List<String> features
        int threads
        Backend backend
        @IgniteInstanceResource
        private transient Ignite ignite

        XolveIgnite.Part call() {
            long start = System.nanoTime()
            def table = new XolveIgnite(ignite, cache, type)
            def fields = features.collect { String c -> table.fields.find { it.name == c } }
            def splits = XolveIgnite.split(ignite, cache, threads)
            int d = features.size()
            def blocks = XolveIgnite.parallel(splits) { List<Integer> partitions ->
                List<float[]> out = []
                def scan = new IgniteScan(ignite, cache, type, fields, partitions, 65536, true)
                try {
                    for (def b = scan.next(); b != null; b = scan.next()) {
                        if (features.any { b.vector(it).nullCount > 0 }) throw new IllegalArgumentException("a feature is null in $cache".toString())
                        float[] data = new float[b.rowCount * d]
                        for (int j = 0; j < d; j++) {
                            def v = b.device(features[j]).floats
                            for (int r = 0; r < b.rowCount; r++) data[r * d + j] = v.get(r)
                        }
                        out << data
                    }
                } finally {
                    scan.close()
                }
                out
            }.collectMany { it }
            long values = 0
            for (float[] b : blocks) values += b.length
            float[] all = new float[Math.toIntExact(values)]
            def m = new Moments(rows: values.intdiv(d), sums: new double[d], squares: new double[d])
            int at = 0
            for (float[] b : blocks) {
                System.arraycopy(b, 0, all, at, b.length)
                at += b.length
                for (int i = 0; i < b.length; i++) {
                    m.sums[i % d] += b[i]
                    m.squares[i % d] += ((double) b[i]) * b[i]
                }
            }
            def held = new Held(partitions: splits.collectMany { it })
            HELD[key(id, ignite)] = held
            held.on {
                JitnnRuntime.setBackend(backend)
                held.x = Tensor.of(all, all.length.intdiv(d), d)
            }
            new XolveIgnite.Part(partitions: held.partitions, value: m, nanos: System.nanoTime() - start)
        }
    }

    /** one iteration over the node's rows: the operations of jitNN's KMeans, up to the division */
    @CompileStatic
    static class Step implements IgniteCallable<XolveIgnite.Part> {
        private static final long serialVersionUID = 1
        UUID id
        float[] centres
        int k
        @IgniteInstanceResource
        private transient Ignite ignite

        XolveIgnite.Part call() {
            long start = System.nanoTime()
            def held = HELD[key(id, ignite)]
            def sums = held.on {
                Tensor x = held.x, c = Tensor.of(centres, k, centres.length.intdiv(k))
                Tensor distances = x.square().sum(1, true).add(c.square().sum(1, false).unsqueeze(0)).sub(x.matmul(c, false, true).mul(2.0f)).relu()
                Tensor assign = distances.neg().argmax(1)
                Tensor oneHot = F.oneHot(assign, k)
                Tensor counts = oneHot.sum(0, false), sum = oneHot.matmul(x, true, false), in = distances.min(1, false).sum()
                def s = new Sums(sums: sum.toFloatArray(), counts: counts.toFloatArray(), inertia: in.item())
                int[] now = assign.toIntArray()
                s.changed = now.length
                if (held.labels != null) {
                    s.changed = 0
                    for (int i = 0; i < now.length; i++) if (now[i] != held.labels[i]) s.changed++
                }
                held.labels = now
                s
            }
            new XolveIgnite.Part(partitions: held.partitions, value: sums, nanos: System.nanoTime() - start)
        }
    }

    @CompileStatic
    static class Free implements IgniteCallable<Boolean> {
        private static final long serialVersionUID = 1
        UUID id
        @IgniteInstanceResource
        private transient Ignite ignite

        Boolean call() {
            def held = HELD.remove(key(id, ignite))
            held?.on { held.x?.close() }
            held?.jitnn?.shutdown()
            held != null
        }
    }
}
