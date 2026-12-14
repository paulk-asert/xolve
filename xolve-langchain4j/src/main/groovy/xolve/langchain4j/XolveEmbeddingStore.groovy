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
import dev.langchain4j.store.embedding.EmbeddingSearchResult
import dev.langchain4j.store.embedding.EmbeddingStore
import dev.langchain4j.store.embedding.filter.Filter
import groovy.transform.CompileStatic
import xolve.Query
import xolve.exec.Backend
import xolve.vectors.VectorTable

import java.nio.file.Path

/**
 * A LangChain4j {@link EmbeddingStore} whose search is a Xolve query: LangChain4j's metadata filter
 * and the cosine similarity are one kernel (CPU or GPU) over Parquet, then the k best (Xolve's
 * {@link VectorTable}, shared with the Spring AI VectorStore).
 * <pre>
 * EmbeddingStore&lt;TextSegment> store = XolveEmbeddingStore.builder(Path.of('build/store'))
 *         .metadata(category: 'string', year: 'int', rating: 'double').build()
 * store.addAll(embeddings, segments)
 * store.search(EmbeddingSearchRequest.builder().queryEmbedding(q).maxResults(5).minScore(0.7)
 *         .filter(metadataKey('year').isGreaterThanOrEqualTo(2020)).build())
 * </pre>
 * Scores are as LangChain4j's InMemoryEmbeddingStore gives them: the relevance score
 * (cosine + 1) / 2, kept if at least minScore, best first, with the stored embedding. Filters follow
 * LangChain4j's semantics, including for a missing key: {@code isNotEqualTo} and {@code isNotIn} hold
 * for it, comparisons don't. Only declared fields can be filtered on (INT, DOUBLE, BOOLEAN, and
 * STRING by equality and IN; ordering strings and {@code containsString} are refused).
 */
@CompileStatic
class XolveEmbeddingStore implements EmbeddingStore<TextSegment> {
    final VectorTable table

    @CompileStatic
    static class Builder {
        private final Path directory
        private final Map<String, String> fields = new LinkedHashMap<>()
        private Backend backend = Query.backend('auto')

        Builder(Path directory) { this.directory = directory }

        /** the metadata keys searches may filter on, name: type (int, double, boolean or string) */
        Builder metadata(Map<String, String> declared) { fields.putAll(declared); this }

        Builder backend(Backend b) { backend = b; this }

        XolveEmbeddingStore build() { new XolveEmbeddingStore(new VectorTable(directory, fields, backend)) }
    }

    static Builder builder(Path directory) { new Builder(directory) }

    private XolveEmbeddingStore(VectorTable table) { this.table = table }

    // ---- adding

    String add(Embedding embedding) { add(embedding, null) }

    void add(String id, Embedding embedding) { addAll([id], [embedding], [null]) }

    String add(Embedding embedding, TextSegment segment) {
        String id = generateIds(1)[0]
        addAll([id], [embedding], [segment])
        id
    }

    List<String> addAll(List<Embedding> embeddings) {
        def ids = generateIds(embeddings.size())
        addAll(ids, embeddings, embeddings.collect { (TextSegment) null })
        ids
    }

    void addAll(List<String> ids, List<Embedding> embeddings, List<TextSegment> segments) {
        if (!ids) return
        table.add((0..<ids.size()).collect { int i ->
            def s = segments == null ? null : segments[i]
            new VectorTable.Entry(id: ids[i], text: s?.text(), metadata: s == null ? [:] : new LinkedHashMap<String, Object>(s.metadata().toMap()),
                    embedding: embeddings[i].vector())
        })
    }

    // ---- removing

    void removeAll(Collection<String> ids) { table.delete(ids) }

    void removeAll(Filter filter) { table.delete(LangChain4jFilters.toXolve(filter, table)) }

    void removeAll() { table.clear() }

    // ---- searching

    EmbeddingSearchResult<TextSegment> search(EmbeddingSearchRequest request) {
        def filter = request.filter() == null ? null : LangChain4jFilters.toXolve(request.filter(), table)
        // relevance = (cosine + 1) / 2, so relevance >= minScore is cosine >= 2 * minScore - 1
        def matches = table.search(request.queryEmbedding().vector(), filter, 2d * request.minScore() - 1d, request.maxResults(), true)
        new EmbeddingSearchResult<TextSegment>(matches.collect { VectorTable.Match m ->
            def segment = m.text == null ? null : TextSegment.from(m.text, Metadata.from(m.metadata))
            new EmbeddingMatch<TextSegment>((m.cosine + 1d) / 2d, m.id, Embedding.from(m.embedding), segment)
        })
    }
}
