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
import org.apache.ignite.ml.clustering.kmeans.KMeansTrainer
import org.apache.ignite.ml.dataset.impl.cache.CacheBasedDatasetBuilder
import org.apache.ignite.ml.dataset.feature.extractor.impl.BinaryObjectVectorizer
import xolve.ignite.LocalCluster
import xolve.ignite.XolveIgnite

/**
 * The whisky clustering from the Groovy and Apache Ignite post, with Ignite holding the rows and sending
 * the work, and jitNN doing it on each node. Each node is a JVM of its own on this machine, so they share its
 * cores and its GPU. Compared with jitNN over all the rows in one JVM, and with Ignite's former ML library
 * (which can't be given its starting centres: only its time per iteration compares).
 * Usage: IgniteWhiskyDemo [rows=N] [nodes=N] [k=N] [gpu=true] [ml=true]
 */
class IgniteWhiskyDemo {
    static void main(String[] argv) {
        def o = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (o.rows ?: '3000000') as int, nodes = (o.nodes ?: '3') as int, k = (o.k ?: '5') as int, threads = (o.threads ?: '4') as int
        boolean gpu = (o.gpu ?: 'true') as boolean && o.gpu != 'false', ml = o.ml != 'false'
        def x = IgniteWhiskies.profiles(rows), start = IgniteWhiskies.start(k)
        new LocalCluster(nodes).withCloseable { cluster ->
            def ignite = cluster.client
            long t = System.nanoTime()
            IgniteWhiskies.store(ignite, x)
            printf '%,d whisky profiles on %d nodes, loaded in %.1f s%n%n', rows, nodes, (System.nanoTime() - t) / 1e9d
            def table = new XolveIgnite(ignite, 'whiskies', 'Whisky')

            double[] exact = null
            def backends = gpu ? [Backend.CPU, Backend.TORNADO] : [Backend.CPU]
            backends.each { Backend backend ->
                def km = new IgniteKMeans(table, WhiskyClustering.FLAVOURS, k)
                km.threads = threads
                km.backend = backend
                def runs = (1..3).collect { km.fit(start); [km.loadNanos / 1e6d, km.stepNanos / 1e6d] }.drop(1)
                def best = runs.min { it[1] }
                printf 'jitNN %-7s on %d nodes   rows to tensors %6.0f ms, then %2d iterations in %7.0f ms (%6.1f ms each)  inertia %.0f%n',
                        backend, nodes, runs*.getAt(0).min(), km.iterations, best[1], best[1] / (km.iterations + 1), km.inertia
                if (exact == null) exact = IgniteWhiskies.lloyd(x, start, k, km.iterations)
                printf '%32s furthest centre from double precision: %.1e%n', '', IgniteWhiskies.furthest(exact, km.centres)
                if (backend == backends[0]) {
                    def c = km.centres
                    (0..<k).each { int i ->
                        float[] centre = c[(i * 12)..<((i + 1) * 12)] as float[]
                        println "${' ' * 33}$i: like ${WhiskyClustering.nearest(IgniteWhiskies.REAL, centre)}"
                    }
                }
            }
            backends.each { Backend backend ->
                JitnnRuntime.setBackend(backend)
                def all = Tensor.of(x, rows, 12)
                KMeans km = null
                double best = (1..3).collect { long s = System.nanoTime(); km = new KMeans(k, 100, 1e-4f, 1, 42L).fit(all, Tensor.of(start, k, 12)); (System.nanoTime() - s) / 1e6d }.drop(1).min()
                printf 'jitNN %-7s on 1 node    rows already in memory,       %2d iterations in %7.0f ms (%6.1f ms each)  inertia %.0f%n',
                        backend, km.iterations(), best, best / (km.iterations() + 1), km.inertia()
                printf '%32s furthest centre from double precision: %.1e%n', '', IgniteWhiskies.furthest(IgniteWhiskies.lloyd(x, start, k, km.iterations()), km.centres().toFloatArray())
            }
            if (ml) {
                int its = 10
                def vectorizer = new BinaryObjectVectorizer<Integer>(WhiskyClustering.FLAVOURS as String[]).labeled('Body')
                def trainer = new KMeansTrainer().withAmountOfClusters(k).withMaxIterations(its).withEpsilon(0d)
                def ms = (1..2).collect { long s = System.nanoTime(); trainer.fit(new CacheBasedDatasetBuilder(ignite, ignite.cache('whiskies')).withKeepBinary(true), vectorizer); (System.nanoTime() - s) / 1e6d }
                printf 'Ignite ML 1.0 on %d nodes  with its own loading,         %2d iterations in %7.0f ms%n', nodes, its, ms.min()
            }
        }
        System.exit(0)
    }
}
