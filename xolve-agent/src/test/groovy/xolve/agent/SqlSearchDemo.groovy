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
package xolve.agent

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import xolve.Query
import xolve.ai.TextEmbedder
import xolve.ai.jitllm.JitLlmEmbedder
import xolve.sql.XolveSql

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path

/**
 * Semantic search in Xolve SQL with a real model: reviews embedded where Xolve scans them
 * (Query.embed, Qwen3-Embedding through jitLLM on the GPU), then searched with
 * COSINE_SIMILARITY(embedding, EMBED('...')), the question embedded with Qwen3-Embedding's query
 * instruction, filtered and ranked in one query:
 * gradle :xolve-agent:sqlSearchDemo -Pargs="embed=Qwen3-Embedding-0.6B-Q8_0.gguf [reviews=300] [dir=...]"
 */
class SqlSearchDemo {
    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int count = (opts.reviews ?: '300') as int
        Path dir = Path.of(opts.dir ?: 'build/sql-search')
        Files.createDirectories(dir)
        def reviews = ReviewData.write(dir.resolve("reviews-${count}.parquet"), count)
        def embedder = new JitLlmEmbedder(Path.of((String) opts.embed))
        try {
            Path embedded = dir.resolve("reviews-${count}-embedded.parquet")
            if (!Files.exists(embedded)) {
                long t0 = System.nanoTime()
                def result = Query.parquet(reviews).embed('embedding', 'text', embedder).execute(Query.backend('cpu'))
                printf('Embedded %d reviews in %.1f s (%d dimensions)%n', result.rows.size(), (System.nanoTime() - t0) / 1e9, embedder.dimensions)
                write(embedded, result.rows, embedder.dimensions)
            }
            // the question as a query, with Qwen3-Embedding's instruction; the reviews were embedded as documents
            def asQuery = new TextEmbedder() {
                String getName() { 'qwen3-query' }
                int getDimensions() { embedder.dimensions }
                List<float[]> embed(List<String> texts) { texts.collect { embedder.embedOne(it, AgentLoopDemo.QUERY_PREFIX) } }
            }
            def sql = new XolveSql().table('reviews', embedded).model('qwen3-query', asQuery)
            [
                "SELECT region, stars, text, COSINE_SIMILARITY(embedding, EMBED('a garden hose that leaks')) AS score FROM reviews ORDER BY score DESC LIMIT 5",
                "SELECT id, category, text, COSINE_SIMILARITY(embedding, EMBED('the item was damaged in delivery')) AS score FROM reviews WHERE stars <= 2 AND category <> 'garden' ORDER BY score DESC LIMIT 5",
                "SELECT region, COUNT(*) AS n FROM reviews WHERE COSINE_SIMILARITY(embedding, EMBED('a garden hose that leaks')) > 0.6 GROUP BY region ORDER BY n DESC",
            ].each { String q ->
                long t0 = System.nanoTime()
                def r = sql.execute(q, Query.backend('cpu'))
                printf('%n%s%n%s%n%.0f ms (the question embedded while planning, once)%n', q, r.table(), (System.nanoTime() - t0) / 1e6)
                r.profile.each { println "  $it" }
            }
        } finally {
            embedder.close()
        }
    }

    static void write(Path path, List<Map<String, Object>> rows, int dim) {
        def type = MessageTypeParser.parseMessageType("""message reviews { required int32 id; required int32 region; required binary category (UTF8);
            required int32 stars; required binary text (UTF8); required fixed_len_byte_array(${dim * 4}) embedding; }""")
        def f = new SimpleGroupFactory(type)
        ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration()).withType(type)
                .withDictionaryEncoding(false).build().withCloseable { w ->
            rows.each { Map r ->
                def b = ByteBuffer.allocate(dim * 4).order(ByteOrder.LITTLE_ENDIAN)
                ((List) r.embedding).each { b.putFloat(((Number) it).floatValue()) }
                w.write(f.newGroup().append('id', (int) r.id).append('region', (int) r.region).append('category', r.category.toString())
                        .append('stars', (int) r.stars).append('text', r.text.toString()).append('embedding', Binary.fromConstantByteArray(b.array())))
            }
        }
    }
}
