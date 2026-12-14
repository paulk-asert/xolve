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

import groovy.transform.CompileStatic
import xolve.Query
import xolve.exec.Backend
import xolve.vectors.VectorTable
import org.springframework.ai.document.Document
import org.springframework.ai.embedding.EmbeddingModel
import org.springframework.ai.vectorstore.SearchRequest
import org.springframework.ai.vectorstore.VectorStore
import org.springframework.ai.vectorstore.filter.Filter

import java.nio.file.Path

/**
 * A Spring AI {@link VectorStore} whose similarity search is a Xolve query: the Spring AI filter
 * expression and the cosine score are one kernel (CPU or GPU) over Parquet, then the k best
 * (Xolve's {@link VectorTable}).
 * <pre>
 * VectorStore store = XolveVectorStore.builder(embeddingModel, Path.of('build/store'))
 *         .metadata(category: 'string', year: 'int', rating: 'double', published: 'boolean')
 *         .build()
 * store.add(documents)
 * store.similaritySearch(SearchRequest.builder().query('rain').topK(5).filterExpression("year >= 2020").build())
 * </pre>
 * Scores are as Spring AI's SimpleVectorStore gives them: cosine similarity, kept if at least the
 * request's threshold, best first, with metadata {@code distance} = 1 - score. Only the declared
 * metadata fields can be filtered on (INT, DOUBLE, BOOLEAN, and STRING by equality and IN); a
 * document without the field compared doesn't match (SQL's NULL).
 */
@CompileStatic
class XolveVectorStore implements VectorStore {
    final EmbeddingModel embeddingModel
    final VectorTable table

    @CompileStatic
    static class Builder {
        private final EmbeddingModel model
        private final Path directory
        private final Map<String, String> fields = new LinkedHashMap<>()
        private Backend backend = Query.backend('auto')

        Builder(EmbeddingModel model, Path directory) { this.model = model; this.directory = directory }

        /** the metadata fields searches may filter on, name: type (int, double, boolean or string) */
        Builder metadata(Map<String, String> declared) { fields.putAll(declared); this }

        /** where searches run: Query.backend('cpu'), ('gpu') or ('auto', the default) */
        Builder backend(Backend b) { backend = b; this }

        XolveVectorStore build() { new XolveVectorStore(model, new VectorTable(directory, fields, backend)) }
    }

    static Builder builder(EmbeddingModel model, Path directory) { new Builder(model, directory) }

    private XolveVectorStore(EmbeddingModel model, VectorTable table) {
        this.embeddingModel = model
        this.table = table
    }

    String getName() { 'XolveVectorStore' }

    Map<String, String> getFields() { table.fields }

    void add(List<Document> documents) {
        if (!documents) return
        List<float[]> embeddings = embeddingModel.embed(documents.collect { Document d -> d.getText() })
        table.add(documents.withIndex().collect { Document d, int i ->
            new VectorTable.Entry(id: d.id, text: d.getText(), metadata: d.metadata, embedding: embeddings[i])
        })
    }

    void delete(List<String> ids) { table.delete(ids) }

    void delete(Filter.Expression filter) { table.delete(FilterExpressions.toXolve(filter, table)) }

    List<Document> similaritySearch(SearchRequest request) {
        similaritySearch(embeddingModel.embed(request.query), request)
    }

    List<Document> similaritySearch(float[] embedding, SearchRequest request) {
        def filter = request.hasFilterExpression() ? FilterExpressions.toXolve(request.filterExpression, table) : null
        table.search(embedding, filter, request.similarityThreshold, request.topK).collect { VectorTable.Match m ->
            Map<String, Object> metadata = new LinkedHashMap<>(m.metadata)
            metadata['distance'] = 1d - m.cosine                                 // as SimpleVectorStore gives it
            Document.builder().id(m.id).text(m.text).metadata(metadata).score(m.cosine).build()
        }
    }
}
