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

import groovy.transform.CompileStatic
import org.apache.ignite.Ignite
import org.apache.ignite.configuration.CacheConfiguration

/** Whisky profiles seeded from the 86 real distilleries, as in WhiskyClustering, in memory and in a cache. */
@CompileStatic
class IgniteWhiskies {
    static final int D = WhiskyClustering.FLAVOURS.size()
    static final List<String[]> REAL = WhiskyClustering.getResource('/whiskey.csv').readLines().tail().collect { it.split(',') }

    /** [rows * 12], row by row */
    static float[] profiles(int rows) {
        double[][] real = REAL.collect { String[] r -> (0..<D).collect { Double.parseDouble(r[it + 2]) } as double[] } as double[][]
        def r = new Random(42)
        float[] out = new float[rows * D]
        for (int i = 0; i < rows; i++) {
            double[] row = real[r.nextInt(real.length)]
            for (int j = 0; j < D; j++) out[i * D + j] = (float) Math.min(4d, Math.max(0d, row[j] + r.nextGaussian() * 0.5d))
        }
        out
    }

    /** k of the real distilleries, as WhiskyClustering starts */
    static float[] start(int k) {
        float[] out = new float[k * D]
        for (int c = 0; c < k; c++) for (int j = 0; j < D; j++) out[c * D + j] = Float.parseFloat(REAL[c * REAL.size().intdiv(k)][j + 2])
        out
    }

    static void store(Ignite ignite, float[] x, int backups = 0) {
        def c = new CacheConfiguration<Object, Object>('whiskies')
        c.backups = backups
        ignite.createCache(c)
        ignite.dataStreamer('whiskies').withCloseable { s ->
            s.keepBinary(true)
            for (int i = 0; i < x.length.intdiv(D); i++) {
                def b = ignite.binary().builder('Whisky')
                for (int j = 0; j < D; j++) b.setField(WhiskyClustering.FLAVOURS[j], (Float) x[i * D + j])
                s.addData(i, b.build())
            }
        }
    }

    /** Lloyd's algorithm in double, for a fixed number of iterations: the reference */
    static double[] lloyd(float[] x, float[] start, int k, int iterations) {
        int d = D, n = x.length.intdiv(d)
        double[] c = new double[k * d]
        for (int i = 0; i < c.length; i++) c[i] = start[i]
        for (int it = 0; it < iterations; it++) {
            double[] sums = new double[k * d]
            long[] counts = new long[k]
            for (int r = 0; r < n; r++) {
                int best = 0
                double least = Double.MAX_VALUE
                for (int a = 0; a < k; a++) {
                    double q = 0
                    for (int j = 0; j < d; j++) { double e = x[r * d + j] - c[a * d + j]; q += e * e }
                    if (q < least) { least = q; best = a }
                }
                counts[best]++
                for (int j = 0; j < d; j++) sums[best * d + j] += x[r * d + j]
            }
            for (int a = 0; a < k; a++) if (counts[a] > 0) for (int j = 0; j < d; j++) c[a * d + j] = sums[a * d + j] / counts[a]
        }
        c
    }

    static double furthest(double[] a, float[] b) { (0..<a.length).collect { int i -> Math.abs(a[i] - b[i]) }.max() }
}
