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
package xolve.langchain4j

import com.qxotic.jinfer.langchain4j.JinferDecisionModel
import com.qxotic.jinfer.langchain4j.JinferEmbeddingModel
import xolve.Query
import xolve.io.ParquetFiles

import java.nio.file.Files
import java.nio.file.Path

import static xolve.expr.Vectors.cosine

/**
 * Models in this JVM, with no service and no GPU needed: jinfer (qxoticai/qxotic), through LangChain4j. A query that keeps
 * the reviews that complain of delivery, one that labels each review, and one that finds the reviews most like a text.
 * <pre>
 * gradle :xolve-langchain4j:jinferDemo -Pargs="decide=d1-2B-Q8_0.gguf embed=Qwen3-Embedding-0.6B-Q8_0.gguf"
 * </pre>
 * Each is a file, or a Hugging Face reference such as {@code Qwen/Qwen3-Embedding-0.6B-GGUF:Q8_0}, which jinfer downloads and
 * keeps. Either can be left out, and its queries with it.
 */
class JinferDemo {
    static final List<List<Object>> REVIEWS = DecisionReviews.REVIEWS
    static final Map<String, String> LABELS = [
            delivery: 'getting the order: late, lost, sent to the wrong place, or not arrived',
            taste   : 'the flavour',
            price   : 'the cost, or value for money',
            quality : 'the product itself: damaged, broken, faulty, or not as described']

    static void main(String[] argv) {
        def options = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        if (!options.decide && !options.embed) throw new IllegalArgumentException('give decide= (a decision model, such as d1-2B) or embed= (an embedding model), or both')
        def file = ParquetFiles.write(Files.createTempDirectory('xolve-jinfer').resolve('reviews.parquet'),
                ParquetFiles.schema('message r { required int32 id; required int32 stars; required binary text (UTF8); }'),
                REVIEWS.withIndex().collect { List<Object> r, int i -> [id: i, stars: r[0], text: r[1]] as Map<String, Object> }.iterator())
        if (options.decide) decide(file, options.decide)
        if (options.embed) embed(file, options.embed, options.like ?: 'It came in pieces.')
    }

    private static void decide(Path file, String model) {
        def builder = JinferDecisionModel.builder()
        def decisions = timed("loading $model") { (Files.exists(Path.of(model)) ? builder.modelPath(Path.of(model)) : builder.model(model)).build() }
        try {
            def judge = LangChain4jSemanticModels.of(decisions)
            def kept = timed('the filter') {
                Query.parquet(file).filter('stars <= 3')
                        .semanticFilter(column: 'text', model: judge, 'Is this review complaining about delivery or shipping (late, lost, or not arrived)?')
                        .execute()
            }
            kept.rows.each { println "  [${it.stars}*] $it.text" }
            kept.profile.each { println "    $it" }
            def asked = REVIEWS.withIndex().findAll { r, i -> r[0] <= 3 }
            println "  right on ${asked.count { r, i -> (i in kept.rows*.id) == r[2] }} of ${asked.size()}"

            def labelled = timed('the labels') {
                Query.parquet(file).semanticClassify(column: 'text', output: 'topic', confidence: 'p', labels: LABELS, model: judge, 'What is this review mainly about?').execute()
            }
            labelled.rows.sort { it.id }.each { println String.format('  %-9s %.2f  %s', it.topic, it.p, it.text) }
            println "  right on ${labelled.rows.count { it.topic.toString() in DecisionReviews.TOPICS[it.id] }} of ${REVIEWS.size()}"
        } finally {
            decisions.close()
        }
    }

    private static void embed(Path file, String model, String like) {
        def builder = JinferEmbeddingModel.builder()
        def embeddings = timed("loading $model") { (Files.exists(Path.of(model)) ? builder.modelPath(Path.of(model)) : builder.model(model)).build() }
        try {
            def embedder = LangChain4jSemanticModels.embedder(embeddings)
            float[] wanted = LangChain4jSemanticModels.queryEmbedder(embeddings).embed([like])[0]
            def nearest = timed("the reviews most like '$like'") {
                Query.parquet(file).embed('v', 'text', embedder).project(text: 'text', score: cosine('v', wanted)).topK(3, 'score').execute()
            }
            nearest.rows.sort { -it.score }.each { println String.format('  %.3f  %s', it.score, it.text) }
            nearest.profile.each { println "    $it" }
        } finally {
            embeddings.close()
        }
    }

    private static <T> T timed(String what, Closure<T> work) {
        long start = System.nanoTime()
        T made = work()
        println String.format('%s: %.1f s', what, (System.nanoTime() - start) / 1e9)
        made
    }
}
