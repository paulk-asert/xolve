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

import dev.langchain4j.data.document.Metadata
import dev.langchain4j.data.embedding.Embedding
import dev.langchain4j.data.segment.TextSegment
import dev.langchain4j.store.embedding.EmbeddingMatch
import dev.langchain4j.store.embedding.EmbeddingSearchRequest
import dev.langchain4j.store.embedding.EmbeddingStore
import dev.langchain4j.store.embedding.filter.Filter
import dev.langchain4j.store.embedding.inmemory.InMemoryEmbeddingStore
import xolve.exec.CpuBackend
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static dev.langchain4j.store.embedding.filter.MetadataFilterBuilder.metadataKey
import static org.junit.jupiter.api.Assertions.*

/**
 * XolveEmbeddingStore against LangChain4j's InMemoryEmbeddingStore, the same segments and embeddings
 * in both: every search (filters on strings, ints and doubles, IN, NOT IN, NOT, a key most segments
 * lack, minScore) gives the same matches, best first, with the same relevance scores and embeddings,
 * before and after removals, and reopened from the files.
 */
class XolveEmbeddingStoreTest {
    @TempDir
    static Path dir

    static final List<String> WORDS = ('river mountain rain sun forest city music art paint science physics chemistry sport ' +
            'football tennis coffee tea bread market train bridge ocean island storm snow wind garden flower poem novel').split(' ').toList()
    static final List<String> CATEGORIES = ['science', 'art', 'sport', 'travel', 'food']
    static final int DIM = 40

    static float[] embed(String text) {
        float[] v = new float[DIM]
        text.split(' ').each { String w -> int h = w.hashCode(); v[Math.floorMod(h, DIM)] += (h & 1) ? 1f : -1f; v[Math.floorMod(h * 31 + 7, DIM)] += 0.5f }
        def rnd = new Random(text.hashCode())
        for (int j = 0; j < DIM; j++) v[j] += (float) (rnd.nextGaussian() * 0.05)
        v
    }

    static List<String> ids
    static List<Embedding> embeddings
    static List<TextSegment> segments

    @BeforeAll
    static void corpus() {
        def rnd = new Random(31)
        ids = []; embeddings = []; segments = []
        (0..<1200).each { int i ->
            String text = (0..<5).collect { WORDS[rnd.nextInt(WORDS.size())] }.join(' ')
            def m = new Metadata().put('category', CATEGORIES[rnd.nextInt(5)]).put('year', 2000 + rnd.nextInt(25))
                    .put('rating', Math.round(rnd.nextDouble() * 500) / 100d)
            if (i % 3 == 0) m.put('tag', ['red', 'green', 'blue'][i % 9 / 3 as int])
            ids << "seg-$i".toString()
            embeddings << Embedding.from(embed(text))
            segments << TextSegment.from(text, m)
        }
    }

    static EmbeddingStore<TextSegment> engine(Path path) {
        XolveEmbeddingStore.builder(path).metadata(category: 'string', year: 'int', rating: 'double', tag: 'string').backend(new CpuBackend()).build()
    }

    static final List<Filter> FILTERS = [
        null,
        metadataKey('category').isEqualTo('science'),
        metadataKey('category').isEqualTo('science').and(metadataKey('year').isGreaterThanOrEqualTo(2010)),
        metadataKey('rating').isGreaterThan(3.5d).or(metadataKey('category').isIn('art', 'sport')),
        Filter.not(metadataKey('category').isEqualTo('art')),
        metadataKey('year').isIn([2001, 2005, 2010, 2020]).and(metadataKey('category').isNotIn('art', 'food')),
        metadataKey('rating').isLessThanOrEqualTo(2.0d).and(metadataKey('year').isLessThan(2005)),
        // a key two thirds of the segments lack: not-equal and not-in hold for them (LangChain4j's semantics)
        metadataKey('tag').isNotEqualTo('red'),
        metadataKey('tag').isNotIn('red', 'green').and(metadataKey('year').isGreaterThan(2015)),
        metadataKey('tag').isEqualTo('blue'),
    ]
    static final List<String> QUERIES = ['rain storm ocean', 'music art poem', 'football tennis sport', 'bread coffee market']

    static void same(EmbeddingStore<TextSegment> expected, EmbeddingStore<TextSegment> actual, String why) {
        int compared = 0
        QUERIES.each { String q ->
            FILTERS.each { Filter f ->
                [0.0d, 0.6d].each { double minScore ->
                    def request = EmbeddingSearchRequest.builder().queryEmbedding(Embedding.from(embed(q))).maxResults(6).minScore(minScore).filter(f).build()
                    def e = expected.search(request).matches(), a = actual.search(request).matches()
                    String where = "$why: '$q' where $f, minScore $minScore"
                    assertEquals(e.size(), a.size(), "$where: ${e*.embeddingId()} vs ${a*.embeddingId()}")
                    e.eachWithIndex { EmbeddingMatch<TextSegment> m, int i ->
                        def x = a[i]
                        assertEquals(m.score(), x.score(), 1e-5d, "$where, rank $i")
                        if (m.embeddingId() != x.embeddingId()) {
                            assertTrue(e.any { it.embeddingId() == x.embeddingId() && Math.abs(it.score() - x.score()) < 1e-5 }, "$where, rank $i: ${m.embeddingId()} vs ${x.embeddingId()}")
                        } else {
                            assertEquals(m.embedded().text(), x.embedded().text(), where)
                            assertEquals(m.embedded().metadata().getString('category'), x.embedded().metadata().getString('category'), where)
                            assertEquals(m.embedded().metadata().getInteger('year'), x.embedded().metadata().getInteger('year'), where)
                            assertEquals(m.embedded().metadata().getDouble('rating'), x.embedded().metadata().getDouble('rating'), where)
                            assertEquals(m.embedded().metadata().getString('tag'), x.embedded().metadata().getString('tag'), where)
                            assertArrayEquals(m.embedding().vector(), x.embedding().vector(), where)
                        }
                    }
                    compared += e.size()
                }
            }
        }
        assertTrue(compared > 250, "matches compared: $compared")
    }

    @Test
    void searchesAgreeWithLangChain4jsInMemoryEmbeddingStore() {
        def path = dir.resolve('store')
        def x = engine(path), m = new InMemoryEmbeddingStore<TextSegment>()
        [m, x].each { EmbeddingStore<TextSegment> s ->
            s.addAll(ids.take(700), embeddings.take(700), segments.take(700))
            s.addAll(ids.drop(700), embeddings.drop(700), segments.drop(700))
        }
        same(m, x, 'as added')

        [m, x].each { EmbeddingStore<TextSegment> s ->
            s.removeAll((0..<1200).findAll { it % 5 == 0 }.collect { "seg-$it".toString() })
            s.removeAll(metadataKey('year').isEqualTo(2003))
            s.remove('seg-1')
        }
        same(m, x, 'after removals')
        same(m, engine(path), 'reopened')

        // removeAll(): nothing left
        x.removeAll()
        assertEquals([], x.search(EmbeddingSearchRequest.builder().queryEmbedding(Embedding.from(embed('rain'))).build()).matches())
    }

    @Test
    void addingWithoutSegmentsAndGeneratedIds() {
        def x = engine(dir.resolve('bare'))
        def id = x.add(Embedding.from(embed('rain storm')))
        x.add('mine', Embedding.from(embed('sun forest')))
        def found = x.search(EmbeddingSearchRequest.builder().queryEmbedding(Embedding.from(embed('rain storm'))).maxResults(2).build()).matches()
        assertEquals([id, 'mine'], found*.embeddingId())
        assertNull(found[0].embedded())
        assertEquals(1d, found[0].score(), 1e-6d)
    }

    @Test
    void filtersXolveCannotRunAreRefused() {
        def x = engine(dir.resolve('small'))
        x.addAll(ids.take(10), embeddings.take(10), segments.take(10))
        def q = Embedding.from(embed('rain'))
        def contains = assertThrows(UnsupportedOperationException) {
            x.search(EmbeddingSearchRequest.builder().queryEmbedding(q).filter(metadataKey('category').containsString('sci')).build())
        }
        assertTrue(contains.message.contains("don't search inside strings"), contains.message)
        def ordering = assertThrows(UnsupportedOperationException) {
            x.search(EmbeddingSearchRequest.builder().queryEmbedding(q).filter(metadataKey('category').isGreaterThan('m')).build())
        }
        assertTrue(ordering.message.contains('equality or IN only'), ordering.message)
    }
}
