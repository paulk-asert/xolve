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
import org.apache.ignite.Ignition
import xolve.ignite.LocalCluster
import xolve.ignite.XolveIgnite
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/** k-means on three nodes (in this JVM, jitNN's CPU backend) against Lloyd's in double, and jitNN's KMeans over all the rows at once. */
class IgniteKMeansTest {
    @Test
    void agreesWithOneNode(@TempDir Path work) {
        int rows = 20_000, k = 5
        def x = IgniteWhiskies.profiles(rows)
        def nodes = (0..2).collect { Ignition.start(LocalCluster.configuration("node$it", work, 48700, 256)) }
        try {
            IgniteWhiskies.store(nodes[0], x, 1)
            def spread = new IgniteKMeans(new XolveIgnite(nodes[0], 'whiskies', 'Whisky'), WhiskyClustering.FLAVOURS, k).fit(IgniteWhiskies.start(k))
            assert spread.rows == rows
            JitnnRuntime.setBackend(Backend.CPU)
            def one = new KMeans(k, 100, 1e-4f, 1, 42L).fit(Tensor.of(x, rows, 12), Tensor.of(IgniteWhiskies.start(k), k, 12))
            assert spread.iterations == one.iterations()
            assert Math.abs(spread.inertia - one.inertia()) < 1e-4 * one.inertia()
            // float sums over all the rows tip a few that lie between two centres, so jitNN's own centres end up to
            // 0.003 away; each node's sums, added in double, stay with the double-precision answer
            double[] exact = IgniteWhiskies.lloyd(x, IgniteWhiskies.start(k), k, spread.iterations)
            assert IgniteWhiskies.furthest(exact, spread.centres) < 1e-5
            assert IgniteWhiskies.furthest(exact, one.centres().toFloatArray()) < 1e-2
        } finally {
            Ignition.stopAll(true)
        }
    }
}
