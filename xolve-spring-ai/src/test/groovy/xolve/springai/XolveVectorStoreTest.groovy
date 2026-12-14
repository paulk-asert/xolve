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

import xolve.exec.CpuBackend
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.springframework.ai.document.Document
import org.springframework.ai.embedding.Embedding
import org.springframework.ai.embedding.EmbeddingModel
import org.springframework.ai.embedding.EmbeddingRequest
import org.springframework.ai.embedding.EmbeddingResponse
import org.springframework.ai.vectorstore.SearchRequest
import org.springframework.ai.vectorstore.SimpleVectorStore
import org.springframework.ai.vectorstore.VectorStore
import org.springframework.ai.vectorstore.filter.Filter
import org.springframework.ai.vectorstore.filter.FilterExpressionBuilder

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.*

/**
 * XolveVectorStore against Spring AI's own SimpleVectorStore, the same documents and embeddings in
 * both: every search (filters on strings, ints, doubles and booleans, IN, NIN, NOT, thresholds) gives
 * the same documents, best first, with the same scores, before and after deletes, a delete by filter,
 * a replaced document, and reopening the store from its files.
 */
class XolveVectorStoreTest {
    @TempDir
    static Path dir

    static final List<String> WORDS = ('river mountain rain sun forest city music art paint science physics ' +
            'chemistry sport football tennis coffee tea bread market train bridge ocean island storm snow wind ' +
            'garden flower poem novel history castle robot engine cloud data ocean-liner harbour lighthouse festival').split(' ').toList()
    static final List<String> CATEGORIES = ['science', 'art', 'sport', 'travel', 'food']

    /** words hashed into 48 dimensions with a sign, plus a little of the text's own hash: deterministic, no service */
    static class HashingEmbeddings implements EmbeddingModel {
        static final int DIM = 48

        EmbeddingResponse call(EmbeddingRequest request) {
            new EmbeddingResponse(request.instructions.withIndex().collect { String t, int i -> new Embedding(embed(t), i) })
        }

        float[] embed(Document document) { embed(document.getText()) }

        float[] embed(String text) {
            float[] v = new float[DIM]
            text.toLowerCase().split(/\W+/).findAll().each { String w ->
                int h = w.hashCode()
                v[Math.floorMod(h, DIM)] += (h & 1) ? 1f : -1f
                v[Math.floorMod(h * 31 + 7, DIM)] += 0.5f
            }
            def rnd = new Random(text.hashCode())
            for (int j = 0; j < DIM; j++) v[j] += (float) (rnd.nextGaussian() * 0.05)
            float n = (float) Math.sqrt(v.collect { it * it }.sum() as double)
            for (int j = 0; j < DIM; j++) v[j] /= n
            v
        }

        int dimensions() { DIM }
    }

    static EmbeddingModel model = new HashingEmbeddings()
    static List<Document> documents

    @BeforeAll
    static void corpus() {
        def rnd = new Random(23)
        documents = (0..<1500).collect { int i ->
            String text = (0..<5).collect { WORDS[rnd.nextInt(WORDS.size())] }.join(' ')
            Map<String, Object> m = [category: CATEGORIES[rnd.nextInt(5)], year: 2000 + rnd.nextInt(25),
                                     rating: Math.round(rnd.nextDouble() * 500) / 100d, published: rnd.nextBoolean(), author: "author ${i % 37}".toString()]
            Document.builder().id("doc-$i").text(text).metadata(m).build()
        }
    }

    static VectorStore engine(Path path) {
        XolveVectorStore.builder(model, path).metadata(category: 'string', year: 'int', rating: 'double', published: 'boolean')
                .backend(new CpuBackend()).build()
    }

    static VectorStore simple() { SimpleVectorStore.builder(model).build() }

    static final FilterExpressionBuilder b = new FilterExpressionBuilder()
    static final List<Filter.Expression> FILTERS = [
        null,
        b.eq('category', 'science').build(),
        b.and(b.eq('category', 'science'), b.gte('year', 2010)).build(),
        b.or(b.gt('rating', 3.5), b.in('category', 'art', 'sport')).build(),
        b.not(b.eq('published', true)).build(),
        b.and(b.in('year', 2001, 2005, 2010, 2020), b.nin('category', 'art', 'food')).build(),
        b.and(b.lte('rating', 2.0), b.lt('year', 2005)).build(),
        b.ne('category', 'nonexistent').build(),
    ]
    static final List<String> QUERIES = ['rain storm ocean', 'music art poem', 'football tennis sport', 'bread coffee market', 'robot data engine cloud']

    static void same(VectorStore expected, VectorStore actual, String why) {
        int compared = 0
        QUERIES.each { String q ->
            FILTERS.each { Filter.Expression f ->
                [0.0d, 0.25d].each { double threshold ->
                    def builder = SearchRequest.builder().query(q).topK(7).similarityThreshold(threshold)
                    if (f != null) builder.filterExpression(f)
                    def request = builder.build()
                    def e = expected.similaritySearch(request), a = actual.similaritySearch(request)
                    String where = "$why: '$q' where $f, threshold $threshold"
                    assertEquals(e.size(), a.size(), "$where: ${e*.id} vs ${a*.id}")
                    e.eachWithIndex { Document d, int i ->
                        def x = a[i]
                        assertEquals(d.score, x.score, 1e-5d, "$where, rank $i")
                        // two documents scoring the same may come in either order
                        if (d.id != x.id) assertTrue(e.any { it.id == x.id && Math.abs(it.score - x.score) < 1e-5 }, "$where, rank $i: ${d.id} vs ${x.id}")
                        else {
                            assertEquals(d.getText(), x.getText(), where)
                            ['category', 'year', 'published', 'author'].each { assertEquals(d.metadata[it], x.metadata[it], "$where: $it") }
                            assertEquals(d.metadata.rating, x.metadata.rating, where)          // a Double in both
                            assertEquals(((Number) d.metadata.distance).doubleValue(), ((Number) x.metadata.distance).doubleValue(), 1e-5d, where)
                        }
                    }
                    compared += e.size()
                }
            }
        }
        assertTrue(compared > 300, "documents compared: $compared")
    }

    @Test
    void searchesAgreeWithSpringAisSimpleVectorStore() {
        def path = dir.resolve('store')
        def x = engine(path), s = simple()
        [s, x].each { VectorStore v -> v.add(documents.take(900)); v.add(documents.drop(900)) }   // two files
        same(s, x, 'as added')

        // deletes, a delete by filter, and a document added again (replacing the old one)
        [s, x].each { VectorStore v ->
            v.delete((0..<1500).findAll { it % 7 == 0 }.collect { "doc-$it".toString() })
            v.delete(b.eq('year', 2003).build())
            v.add([Document.builder().id('doc-1').text('rain storm ocean island').metadata(category: 'travel', year: 2024, rating: 4.9d, published: true, author: 'new').build()])
        }
        same(s, x, 'after deletes')

        // the store reopened from its files
        same(s, engine(path), 'reopened')
    }

    @Test
    void filtersXolveCannotRunAreRefusedWithTheReason() {
        def x = engine(dir.resolve('small'))
        x.add(documents.take(20))
        def ordering = assertThrows(UnsupportedOperationException) {
            x.similaritySearch(SearchRequest.builder().query('rain').filterExpression(b.gt('category', 'm').build()).build())
        }
        assertTrue(ordering.message.contains('equality or IN only'), ordering.message)
        def undeclared = assertThrows(IllegalArgumentException) {
            x.similaritySearch(SearchRequest.builder().query('rain').filterExpression(b.eq('author', 'author 1').build()).build())
        }
        assertTrue(undeclared.message.contains("'author' is not one of the store's filterable fields"), undeclared.message)
    }

    /**
     * The one difference: a document without the field compared never matches (SQL's NULL, and the
     * database-backed stores'), where SimpleVectorStore's SpEL orders a missing value below every number.
     */
    @Test
    void aMissingFieldNeverMatchesAComparison() {
        def unrated = Document.builder().id('unrated').text('rain storm ocean').metadata(category: 'travel', year: 2002, published: true).build()
        def rated = Document.builder().id('rated').text('rain storm ocean river').metadata(category: 'travel', year: 2002, rating: 1.0d, published: true).build()
        def x = engine(dir.resolve('missing')), s = simple()
        [x, s].each { it.add([unrated, rated]) }
        def request = SearchRequest.builder().query('rain storm ocean').filterExpression(b.lte('rating', 2.0).build()).build()
        assertEquals(['rated'], x.similaritySearch(request)*.id)
        assertEquals(['unrated', 'rated'] as Set, s.similaritySearch(request)*.id as Set)
        def isNull = SearchRequest.builder().query('rain').filterExpression(b.isNull('rating').build()).build()
        assertEquals(['unrated'], x.similaritySearch(isNull)*.id)
    }

    @Test
    void anEmptyStoreFindsNothing() {
        assertEquals([], engine(dir.resolve('empty')).similaritySearch(SearchRequest.builder().query('rain').build()))
    }
}
