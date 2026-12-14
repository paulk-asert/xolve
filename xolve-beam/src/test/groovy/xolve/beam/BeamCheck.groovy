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
package xolve.beam

import org.apache.beam.sdk.Pipeline
import org.apache.beam.sdk.options.PipelineOptionsFactory
import org.apache.beam.sdk.transforms.DoFn
import org.apache.beam.sdk.transforms.ParDo
import org.apache.beam.sdk.values.PCollection
import org.apache.beam.sdk.values.Row

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue

/** Running pipelines in this JVM (the Direct runner) and collecting what they produce. */
class BeamCheck {
    static final Map<String, Queue<List<Object>>> collected = new ConcurrentHashMap<>()

    static class Collect extends DoFn<Row, Void> {
        final String key
        Collect(String key) { this.key = key }

        @ProcessElement
        void processElement(@Element Row r) { collected.computeIfAbsent(key) { new ConcurrentLinkedQueue<>() } << r.values.toList() }
    }

    /** pipeline options for a runner: direct, flink (an embedded Flink cluster) or spark (local[4]), all in this JVM */
    static String[] options(String runner) {
        switch (runner) {
            case 'flink': return ['--runner=FlinkRunner', '--flinkMaster=[local]', '--parallelism=4'] as String[]
            case 'spark': return ['--runner=SparkRunner', '--sparkMaster=local[4]'] as String[]
            default: return ['--runner=DirectRunner', '--targetParallelism=4'] as String[]
        }
    }

    /** builds a pipeline with {@code build}, runs it on the runner, returns its rows and the wall time */
    static Map run(String runner = 'direct', Closure<PCollection<Row>> build) {
        String key = UUID.randomUUID().toString()
        def pipeline = Pipeline.create(PipelineOptionsFactory.fromArgs(options(runner)).create())
        build(pipeline).apply('Collect', ParDo.of(new Collect(key)))
        long start = System.nanoTime()
        pipeline.run().waitUntilFinish()
        [rows: (collected.remove(key) ?: []).toList(), ms: (System.nanoTime() - start) / 1e6d]
    }

    /** same row sets; numbers within 1e-5 relative (different summation orders) */
    static String compare(List<List> a, List<List> b) {
        def key = { List r -> r.collect { it instanceof Number ? String.format('%.5g', ((Number) it).doubleValue()) : String.valueOf(it) }.join('|') }
        def x = a.toSorted { key(it) }, y = b.toSorted { key(it) }
        if (x.size() != y.size()) return "DIFFERENT: ${x.size()} vs ${y.size()} rows"
        double worst = 0
        for (int r = 0; r < x.size(); r++) {
            if (x[r].size() != y[r].size()) return "DIFFERENT arity, row $r: ${x[r]} vs ${y[r]}"
            for (int c = 0; c < x[r].size(); c++) {
                def u = x[r][c], v = y[r][c]
                if (u instanceof Number && v instanceof Number) {
                    double p = ((Number) u).doubleValue(), q = ((Number) v).doubleValue()
                    double rel = Math.abs(p - q) / Math.max(1d, Math.abs(p))
                    if (rel > 1e-5) return "DIFFERENT row $r col $c: $u vs $v"
                    worst = Math.max(worst, rel)
                } else if (String.valueOf(u) != String.valueOf(v)) return "DIFFERENT row $r col $c: $u vs $v"
            }
        }
        "same ${x.size()} rows (numbers within ${String.format('%.0e', worst)})"
    }
}
