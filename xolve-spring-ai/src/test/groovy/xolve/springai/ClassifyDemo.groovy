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
package xolve.springai

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import xolve.Query
import xolve.exec.CpuBackend
import org.springframework.ai.ollama.OllamaChatModel
import org.springframework.ai.ollama.api.OllamaApi
import org.springframework.ai.ollama.api.OllamaChatOptions

import java.nio.file.Files

/**
 * Semantic classification with a real model, through Spring AI's Ollama ChatModel (a local Ollama, no keys):
 * gradle :xolve-spring-ai:classifyDemo -Pargs="model=qwen3:8b"
 */
class ClassifyDemo {
    static final List<String> LABELS = ['delivery', 'taste', 'price', 'quality']
    static final String QUESTION = 'What is this review mainly about?'
    /** what each label means, for the prompt (with {@code describe}; the same as JudgeDemo's) */
    static final Map<String, String> DESCRIBED = [
        delivery: 'getting the order: late, lost, sent to the wrong place, or not arrived',
        taste   : 'the flavour',
        price   : 'the cost, or value for money',
        quality : 'the product itself: damaged, broken, faulty, or not as described']
    /** the hand labels, one per review of SemanticDemo.REVIEWS; review 8 ("Fast delivery, lovely product!") fits two */
    static final List<List<String>> TOPICS = [['delivery'], ['taste'], ['delivery'], ['taste'], ['delivery'], ['price'],
                                              ['quality'], ['delivery'], ['delivery', 'quality'], ['quality'], ['delivery'], ['price']]

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        String model = opts.model ?: 'qwen3:8b'
        def chat = OllamaChatModel.builder().ollamaApi(OllamaApi.builder().baseUrl(opts.url ?: 'http://localhost:11434').build())
                .options(OllamaChatOptions.builder().model(model).temperature(0.0d).build()).build()
        def path = Files.createTempDirectory('xolve-classify').resolve('reviews.parquet')
        def type = MessageTypeParser.parseMessageType('message r { required int32 id; required int32 stars; required binary text (UTF8); }')
        def f = new SimpleGroupFactory(type)
        def w = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration()).withType(type).build()
        SemanticDemo.REVIEWS.eachWithIndex { r, int i -> w.write(f.newGroup().append('id', i).append('stars', (int) r[0]).append('text', (String) r[1])) }
        w.close()

        def classifier = new SpringAiSemanticModel(chat, model)
        long start = System.nanoTime()
        def result = Query.parquet(path)
                .semanticClassify(column: 'text', output: 'topic', model: classifier, batch: 12, QUESTION,
                        labels: opts.describe ? DESCRIBED : LABELS)
                .execute(new CpuBackend())
        double ms = (System.nanoTime() - start) / 1e6
        println "Model: $model (Ollama, through Spring AI), ${String.format('%.0f', ms)} ms"
        int right = 0
        result.rows.sort { it.id }.each { row ->
            def want = TOPICS[(int) row.id]
            boolean ok = row.topic != null && row.topic.toString() in want
            if (ok) right++
            println String.format('  %-9s %s %s', row.topic ?: 'NULL', ok ? ' ' : 'x', row.text)
        }
        println 'Profile:'
        result.profile.each { println "  $it" }
        println "Agrees with the hand labels on $right of ${result.rows.size()} reviews"
        println "By topic: ${result.rows.countBy { it.topic?.toString() }}"
    }
}
