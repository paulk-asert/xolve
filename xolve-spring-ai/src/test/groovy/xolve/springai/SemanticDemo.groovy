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
 * A semantic filter with a real model, through Spring AI's Ollama ChatModel (a local Ollama, no keys):
 * gradle :xolve-spring-ai:semanticDemo -Pargs="model=qwen3:8b"
 */
class SemanticDemo {
    // [stars, text, about delivery?]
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

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        String model = opts.model ?: 'qwen3:8b'
        def chat = OllamaChatModel.builder().ollamaApi(OllamaApi.builder().baseUrl(opts.url ?: 'http://localhost:11434').build())
                .options(OllamaChatOptions.builder().model(model).temperature(0.0d).build()).build()
        def dir = Files.createTempDirectory('xolve-semantic')
        def path = dir.resolve('reviews.parquet')
        def type = MessageTypeParser.parseMessageType('message r { required int32 id; required int32 stars; required binary text (UTF8); }')
        def f = new SimpleGroupFactory(type)
        def w = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration()).withType(type).build()
        REVIEWS.eachWithIndex { r, int i -> w.write(f.newGroup().append('id', i).append('stars', (int) r[0]).append('text', (String) r[1])) }
        w.close()

        long start = System.nanoTime()
        def result = Query.parquet(path).filter('stars <= 3')
                .semanticFilter(column: 'text', model: new SpringAiSemanticModel(chat, model), batch: 8,
                        'Is this review complaining about delivery or shipping (late, lost, or not arrived)?')
                .execute(new CpuBackend())
        double ms = (System.nanoTime() - start) / 1e6
        println "Model: $model (Ollama, through Spring AI), ${String.format('%.0f', ms)} ms"
        println 'Kept:'
        result.rows.each { println "  [${it.stars}*] ${it.text}" }
        println 'Profile:'
        result.profile.each { println "  $it" }
        def kept = result.rows*.id as Set
        def candidates = REVIEWS.withIndex().findAll { r, int i -> (int) r[0] <= 3 }
        int right = candidates.count { r, int i -> (kept.contains(i)) == r[2] }
        println "Agrees with the labels on $right of ${candidates.size()} reviews the star filter kept"
    }
}
