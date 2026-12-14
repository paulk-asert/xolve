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
package xolve.ai

import groovy.transform.CompileStatic

import java.nio.file.Files
import java.nio.file.Path

/**
 * Trains FraudModel's network on synthetic transactions, in plain Groovy (it is small: 7 inputs, 12
 * tanh units, 109 weights), deterministic for its seeds, and writes the weights as JSON. Reports
 * the AUC on held-out rows, against the best possible (scoring by the true probability of fraud)
 * and against logistic regression on the same features (the network has to earn its hidden layer).
 * Usage: FraudModelTrainer output.json [trainRows] [epochs]
 */
@CompileStatic
class FraudModelTrainer {
    static final int FEATURES = 7

    static double[] features(Map<String, Object> r) {
        double amount = ((Number) r.amount).doubleValue(), distance = ((Number) r.distance).doubleValue()
        int hour = (int) r.hour_of_day
        [Math.log(amount + 1), Math.log(distance + 1), ((Number) r.merchant_risk).doubleValue(),
         Math.cos(hour * 0.2617994d), Math.sin(hour * 0.2617994d),
         Math.log(((Number) r.txns_24h).doubleValue() + 1), Math.log(((Number) r.account_age).doubleValue() + 1)] as double[]
    }

    static List load(int count, long seed) {
        List<double[]> x = []
        List<Integer> y = []
        List<Double> p = []
        def it = TransactionData.rows(count, seed)
        while (it.hasNext()) {
            def r = it.next()
            x << features(r)
            y << (Integer) r.fraud
            p << TransactionData.fraudProbability(((Number) r.amount).doubleValue(), (int) r.hour_of_day, ((Number) r.distance).doubleValue(),
                    ((Number) r.merchant_risk).doubleValue(), (int) r.txns_24h, ((Number) r.account_age).doubleValue(), (int) r.region)
        }
        [x, y, p]
    }

    /** area under the ROC curve: the chance a random fraud scores above a random non-fraud */
    static double auc(List<Double> scores, List<Integer> labels) {
        Integer[] order = (0..<scores.size()).toArray(new Integer[0])
        Arrays.sort(order, { Integer a, Integer b -> Double.compare(scores[a], scores[b]) } as Comparator<Integer>)
        double rankSum = 0
        long pos = 0, neg = 0
        int i = 0
        while (i < order.length) {   // average ranks over ties
            int j = i
            while (j + 1 < order.length && scores[order[j + 1]] == scores[order[i]]) j++
            double rank = (i + j) / 2d + 1
            for (int k = i; k <= j; k++) if (labels[order[k]] == 1) { rankSum += rank; pos++ } else neg++
            i = j + 1
        }
        (rankSum - pos * (pos + 1) / 2d) / (pos * (double) neg)
    }

    /** a network with `hidden` tanh units (0: logistic regression), trained by Adam on standardized inputs */
    static class Net {
        final int hidden
        final double[][] w1
        final double[] b1, w2
        double b2
        // Adam state, one flat vector over all parameters
        final double[] m, v
        int t = 0

        Net(int hidden, Random random) {
            this.hidden = hidden
            w1 = new double[hidden][FEATURES]
            b1 = new double[hidden]
            w2 = new double[Math.max(hidden, FEATURES)]
            double s1 = Math.sqrt(1d / FEATURES), s2 = Math.sqrt(1d / Math.max(1, hidden))
            for (int j = 0; j < hidden; j++) {
                for (int i = 0; i < FEATURES; i++) w1[j][i] = random.nextGaussian() * s1
                w2[j] = random.nextGaussian() * s2
            }
            int n = hidden * FEATURES + hidden + w2.length + 1
            m = new double[n]; v = new double[n]
        }

        double forward(double[] x, double[] h) {
            double z = b2
            if (hidden == 0) {
                for (int i = 0; i < FEATURES; i++) z += w2[i] * x[i]
            } else {
                for (int j = 0; j < hidden; j++) {
                    double a = b1[j]
                    for (int i = 0; i < FEATURES; i++) a += w1[j][i] * x[i]
                    h[j] = Math.tanh(a)
                    z += w2[j] * h[j]
                }
            }
            1d / (1d + Math.exp(-z))
        }

        void step(List<double[]> xs, List<Integer> ys, int from, int to, double lr) {
            int n = m.length
            double[] g = new double[n]
            double[] h = new double[Math.max(1, hidden)]
            for (int r = from; r < to; r++) {
                double[] x = xs[r]
                double d = forward(x, h) - ys[r]   // dLoss/dz for cross-entropy through a sigmoid
                int k = 0
                if (hidden == 0) {
                    k = hidden * FEATURES + hidden
                    for (int i = 0; i < FEATURES; i++) g[k + i] += d * x[i]
                } else {
                    for (int j = 0; j < hidden; j++) {
                        double dh = d * w2[j] * (1 - h[j] * h[j])
                        for (int i = 0; i < FEATURES; i++) g[j * FEATURES + i] += dh * x[i]
                        g[hidden * FEATURES + j] += dh
                        g[hidden * FEATURES + hidden + j] += d * h[j]
                    }
                }
                g[n - 1] += d
            }
            t++
            double b1c = 1 - Math.pow(0.9d, t), b2c = 1 - Math.pow(0.999d, t)
            for (int p = 0; p < n; p++) {
                double gp = g[p] / (to - from)
                m[p] = 0.9d * m[p] + 0.1d * gp
                v[p] = 0.999d * v[p] + 0.001d * gp * gp
                double delta = lr * (m[p] / b1c) / (Math.sqrt(v[p] / b2c) + 1e-8d)
                if (p < hidden * FEATURES) w1[p.intdiv(FEATURES)][p % FEATURES] -= delta
                else if (p < hidden * FEATURES + hidden) b1[p - hidden * FEATURES] -= delta
                else if (p < n - 1) w2[p - hidden * FEATURES - hidden] -= delta
                else b2 -= delta
            }
        }
    }

    static List<double[]> standardize(List<double[]> xs, double[] mean, double[] sd) {
        xs.collect { double[] x -> (0..<FEATURES).collect { int i -> (x[i] - mean[i]) / sd[i] } as double[] }
    }

    static Net train(int hidden, List<double[]> xs, List<Integer> ys, int epochs, long seed) {
        def random = new Random(seed)
        def net = new Net(hidden, random)
        List<Integer> order = (0..<xs.size()).toList()
        int batch = 256
        for (int e = 0; e < epochs; e++) {
            Collections.shuffle(order, random)
            List<double[]> bx = order.collect { xs[it] }
            List<Integer> by = order.collect { ys[it] }
            double lr = 0.01d * Math.pow(0.7d, e)
            for (int from = 0; from < bx.size(); from += batch) net.step(bx, by, from, Math.min(from + batch, bx.size()), lr)
        }
        net
    }

    static void main(String[] args) {
        Path out = Path.of(args.length > 0 ? args[0] : 'src/main/resources/xolve/ai/fraud-mlp.json')
        int trainRows = args.length > 1 ? args[1] as int : 400_000
        int epochs = args.length > 2 ? args[2] as int : 8
        int hidden = 12
        def (List<double[]> trainX, List<Integer> trainY, List<Double> ignored) = load(trainRows, 1001L)
        def (List<double[]> testX, List<Integer> testY, List<Double> testP) = load(100_000, 2002L)
        double[] mean = new double[FEATURES], sd = new double[FEATURES]
        for (int i = 0; i < FEATURES; i++) {
            mean[i] = trainX.sum { double[] x -> x[i] } as double / trainX.size()
            sd[i] = Math.sqrt((trainX.sum { double[] x -> (x[i] - mean[i]) * (x[i] - mean[i]) } as double) / trainX.size())
        }
        def zTrain = standardize(trainX, mean, sd), zTest = standardize(testX, mean, sd)
        long t0 = System.nanoTime()
        Net net = train(hidden, zTrain, trainY, epochs, 7L)
        Net logistic = train(0, zTrain, trainY, epochs, 7L)
        double seconds = (System.nanoTime() - t0) / 1e9d
        double[] h = new double[hidden]
        double aucNet = auc(zTest.collect { net.forward(it, h) }, testY)
        double aucLogistic = auc(zTest.collect { logistic.forward(it, h) }, testY)
        double aucBest = auc(testP, testY)

        // fold the standardization into the first layer: w' = w / sd, b' = b - sum(w * mean / sd)
        float[][] w1 = new float[hidden][FEATURES]
        float[] b1 = new float[hidden]
        for (int j = 0; j < hidden; j++) {
            double b = net.b1[j]
            for (int i = 0; i < FEATURES; i++) {
                w1[j][i] = (float) (net.w1[j][i] / sd[i])
                b -= net.w1[j][i] * mean[i] / sd[i]
            }
            b1[j] = (float) b
        }
        def metrics = [trainRows: trainRows, epochs: epochs, hidden: hidden, fraudRate: ((Number) trainY.sum()).doubleValue() / trainY.size(),
                       aucHeldOut: aucNet, aucLogisticRegression: aucLogistic, aucBestPossible: aucBest] as Map<String, Object>
        def model = new FraudModel(w1, b1, net.w2[0..<hidden] as float[], (float) net.b2, metrics)
        // the folded float model must still agree with the network
        int k = 0
        def it = TransactionData.rows(1000, 2002L)
        double worst = 0
        while (it.hasNext()) {
            def r = it.next()
            double a = net.forward(zTest[k++], h)
            double b = model.score(((Number) r.amount).doubleValue(), ((Number) r.distance).doubleValue(), ((Number) r.merchant_risk).doubleValue(),
                    (int) r.hour_of_day, ((Number) r.txns_24h).doubleValue(), ((Number) r.account_age).doubleValue())
            worst = Math.max(worst, Math.abs(a - b))
        }
        Files.createDirectories(out.toAbsolutePath().parent)
        Files.writeString(out, model.toJson())
        printf 'trained in %.1f s; fraud rate %.2f%%; held-out AUC %.4f (logistic regression %.4f, best possible %.4f); folded model within %.1e%n',
                seconds, 100 * (double) metrics.fraudRate, aucNet, aucLogistic, aucBest, worst
        println "wrote $out"
    }
}
