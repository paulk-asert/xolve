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
import xolve.exec.CpuBackend
import xolve.sql.XolveSql
import org.springframework.ai.ollama.OllamaChatModel
import org.springframework.ai.ollama.api.OllamaApi
import org.springframework.ai.ollama.api.OllamaChatOptions

import java.nio.file.Files

/**
 * AI_FILTER and AI_CLASSIFY in SQL with a real model, through Spring AI's Ollama ChatModel (a local
 * Ollama, no keys): SemanticDemo's and ClassifyDemo's questions, asked in SQL.
 * gradle :xolve-spring-ai:sqlAiDemo -Pargs="model=qwen3:8b [batch=3] [parallel=4]"
 */
class SqlAiDemo {
    static final String FILTER = """SELECT id, stars, text FROM reviews
WHERE stars <= 3 AND AI_FILTER(text, 'Is this review complaining about delivery or shipping (late, lost, or not arrived)?')"""
    static final String CLASSIFY = """SELECT AI_CLASSIFY(text, ARRAY['delivery', 'taste', 'price', 'quality'], 'What is this review mainly about?') AS topic,
       COUNT(*) AS n, MIN(stars) AS lowest
FROM reviews GROUP BY AI_CLASSIFY(text, ARRAY['delivery', 'taste', 'price', 'quality'], 'What is this review mainly about?')"""

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        String model = opts.model ?: 'qwen3:8b'
        def chat = OllamaChatModel.builder().ollamaApi(OllamaApi.builder().baseUrl(opts.url ?: 'http://localhost:11434').build())
                .options(OllamaChatOptions.builder().model(model).temperature(0.0d).build()).build()
        def path = Files.createTempDirectory('xolve-sql-ai').resolve('reviews.parquet')
        def type = MessageTypeParser.parseMessageType('message r { required int32 id; required int32 stars; required binary text (UTF8); }')
        def f = new SimpleGroupFactory(type)
        def w = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration()).withType(type).build()
        SemanticDemo.REVIEWS.eachWithIndex { r, int i -> w.write(f.newGroup().append('id', i).append('stars', (int) r[0]).append('text', (String) r[1])) }
        w.close()

        def sql = new XolveSql().table('reviews', path).model(model, new SpringAiSemanticModel(chat, model))
        Map<String, Object> ai = [batch: (opts.batch ?: '3') as int]
        if (opts.parallel) ai.parallel = opts.parallel as int
        sql.ai(ai)
        println "Model: $model (Ollama, through Spring AI), options $ai"

        [FILTER, CLASSIFY].each { String q ->
            println "\n$q"
            def r = sql.execute(q, new CpuBackend())
            println r.table()
            println "${String.format('%.0f', r.millis)} ms. Profile:"
            r.profile.each { println "  $it" }
            if (q == FILTER) {
                def kept = r.rows.collect { it[0] } as Set
                def candidates = SemanticDemo.REVIEWS.withIndex().findAll { rv, int i -> (int) rv[0] <= 3 }
                int right = candidates.count { rv, int i -> kept.contains(i) == rv[2] }
                println "Agrees with the labels on $right of ${candidates.size()} reviews the star filter kept"
            }
        }
    }
}
