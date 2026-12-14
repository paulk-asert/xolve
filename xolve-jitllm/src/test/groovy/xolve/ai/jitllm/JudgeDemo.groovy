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
package xolve.ai.jitllm

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import xolve.Query
import xolve.exec.CpuBackend

import java.nio.file.Files
import java.nio.file.Path

/**
 * A semantic filter judged in-process by jitLLM: P(yes) from a GGUF model's next-token logits, no
 * service, no text generated. Any GGUF file will do, Ollama's blobs included:
 * gradle :xolve-jitllm:judgeDemo -PjvmFlags="-Duse.tornadovm=true -Dtornado.device.memory=12GB" \
 *        -Pargs="gguf=/path/to/model.gguf name=mistral:7b threshold=0.5"
 * With {@code classify}, it classifies the reviews instead: a probability per label, then the query
 * ({@code describe} adds what each label means to the prompt).
 */
class JudgeDemo {
    static final List<List<Object>> REVIEWS = [
        [1, 'The parcel turned up two weeks late and the box was soaked.', true],
        [2, 'Tastes of cardboard, I will not buy it again.', false],
        [1, 'Courier left it at the wrong house, I had to chase it for days.', true],
        [3, 'Fine, but far too sweet for my liking.', false],
        [2, 'Tracking said delivered but nothing arrived.', true],
        [1, 'Way overpriced for such a small jar.', false],
        [2, 'Arrived on time but the lid was cracked.', false],
        [3, 'Shipping was slow, otherwise a good product.', true],
        [5, 'Fast delivery, lovely product!', false],
        [1, 'Smells odd and the colour is wrong.', false],
        [2, 'Still waiting for my order after a month.', true],
        [4, 'Good value, would recommend.', false],
    ]
    static final String QUESTION = 'Is this review complaining about delivery or shipping (late, lost, or not arrived)?'

    static final List<String> LABELS = ['delivery', 'taste', 'price', 'quality']
    static final String TOPIC_QUESTION = 'What is this review mainly about?'
    /** the hand labels, one per review; review 8 ("Fast delivery, lovely product!") fits two */
    static final List<List<String>> TOPICS = [['delivery'], ['taste'], ['delivery'], ['taste'], ['delivery'], ['price'],
                                              ['quality'], ['delivery'], ['delivery', 'quality'], ['quality'], ['delivery'], ['price']]

    /** what each label means, for the prompt (with {@code describe}) */
    static final Map<String, String> DESCRIBED = [
        delivery: 'getting the order: late, lost, sent to the wrong place, or not arrived',
        taste   : 'the flavour',
        price   : 'the cost, or value for money',
        quality : 'the product itself: damaged, broken, faulty, or not as described']

    static void classify(JitLlmJudge judge, boolean describe) {
        List<String> descriptions = describe ? LABELS.collect { DESCRIBED[it] } : null
        println describe ? 'With label descriptions' : 'Labels only'
        long t = System.nanoTime()
        def ps = judge.classify(TOPIC_QUESTION, LABELS, descriptions, REVIEWS.collect { (String) it[1] })
        println "Probabilities for all ${REVIEWS.size()} reviews, one batch: ${String.format('%.0f', (System.nanoTime() - t) / 1e6)} ms"
        println '  ' + LABELS.collect { String.format('%-8s', it) }.join(' ')
        REVIEWS.eachWithIndex { r, int i -> println '  ' + ps[i].collect { String.format('%-8.3f', it) }.join(' ') + "  ${r[1]}" }

        def path = Files.createTempDirectory('xolve-classify').resolve('reviews.parquet')
        def type = MessageTypeParser.parseMessageType('message r { required int32 id; required int32 stars; required binary text (UTF8); }')
        def f = new SimpleGroupFactory(type)
        def w = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration()).withType(type).build()
        REVIEWS.eachWithIndex { r, int i -> w.write(f.newGroup().append('id', i).append('stars', (int) r[0]).append('text', (String) r[1])) }
        w.close()
        long start = System.nanoTime()
        def result = Query.parquet(path)
                .semanticClassify(column: 'text', output: 'topic', confidence: 'p', labels: describe ? DESCRIBED : LABELS, model: judge,
                        batch: 16, TOPIC_QUESTION)
                .execute(new CpuBackend())
        println "\nThe query: ${String.format('%.0f', (System.nanoTime() - start) / 1e6)} ms"
        int right = 0
        result.rows.sort { it.id }.each { row ->
            boolean ok = row.topic != null && row.topic.toString() in TOPICS[(int) row.id]
            if (ok) right++
            println String.format('  %-9s %.3f %s %s', row.topic ?: 'NULL', (row.p ?: 0f) as float, ok ? ' ' : 'x', row.text)
        }
        result.profile.each { println "  $it" }
        println "Agrees with the hand labels on $right of ${result.rows.size()} reviews"
    }

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        if (!opts.gguf) throw new IllegalArgumentException('give gguf=PATH')
        double threshold = (opts.threshold ?: '0.5') as double
        long load = System.nanoTime()
        // a judge reads a question and one text: a short context keeps the KV cache (and device memory) small
        int context = (opts.context ?: '1024') as int
        def judge = new JitLlmJudge(Path.of((String) opts.gguf), org.beehive.jitllm.api.ModelOptions.builder().contextLength(context).build(),
                2000, (String) opts.name)
        println "Loaded ${judge.name} in ${String.format('%.1f', (System.nanoTime() - load) / 1e9)} s"
        if (opts.classify) {
            try { classify(judge, opts.describe as boolean) } finally { judge.close() }
            return
        }
        try {
            // the probabilities themselves, one scored batch
            long t = System.nanoTime()
            def ps = judge.judge(QUESTION, REVIEWS.collect { (String) it[1] })
            println "P(yes) for all ${REVIEWS.size()} reviews, one batch: ${String.format('%.0f', (System.nanoTime() - t) / 1e6)} ms"
            REVIEWS.eachWithIndex { r, int i -> println String.format('  %.3f %s  %s', ps[i], r[2] ? '(delivery)' : '          ', r[1]) }

            def path = Files.createTempDirectory('xolve-judge').resolve('reviews.parquet')
            def type = MessageTypeParser.parseMessageType('message r { required int32 id; required int32 stars; required binary text (UTF8); }')
            def f = new SimpleGroupFactory(type)
            def w = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration()).withType(type).build()
            REVIEWS.eachWithIndex { r, int i -> w.write(f.newGroup().append('id', i).append('stars', (int) r[0]).append('text', (String) r[1])) }
            w.close()
            long start = System.nanoTime()
            def result = Query.parquet(path).filter('stars <= 3')
                    .semanticFilter(column: 'text', model: judge, threshold: threshold, batch: 16, QUESTION)
                    .execute(new CpuBackend())
            println "\nThe query, threshold $threshold: ${String.format('%.0f', (System.nanoTime() - start) / 1e6)} ms"
            result.rows.each { println "  [${it.stars}*] ${it.text}" }
            result.profile.each { println "  $it" }
            def kept = result.rows*.id as Set
            def candidates = REVIEWS.withIndex().findAll { r, int i -> (int) r[0] <= 3 }
            println "Agrees with the labels on ${candidates.count { r, int i -> kept.contains(i) == r[2] }} of ${candidates.size()} reviews the star filter kept"
        } finally {
            judge.close()
        }
    }
}
