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

import dev.langchain4j.data.embedding.Embedding
import dev.langchain4j.data.segment.TextSegment
import dev.langchain4j.model.decision.DecisionModel
import dev.langchain4j.model.decision.request.ChoiceQuestion
import dev.langchain4j.model.decision.request.DecisionRequest
import dev.langchain4j.model.decision.request.TextInput
import dev.langchain4j.model.decision.response.ChoiceAnswer
import dev.langchain4j.model.decision.response.DecisionResponse
import dev.langchain4j.model.decision.response.RefusalAnswer
import dev.langchain4j.model.decision.response.YesNoAnswer
import dev.langchain4j.model.embedding.EmbeddingModel
import dev.langchain4j.model.embedding.request.EmbeddingInputType
import dev.langchain4j.model.embedding.request.EmbeddingParameter
import dev.langchain4j.model.embedding.request.EmbeddingRequest
import dev.langchain4j.model.embedding.request.EmbeddingRequestParameters
import dev.langchain4j.model.embedding.response.EmbeddingResponse
import dev.langchain4j.model.output.Response
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.exec.CpuBackend
import xolve.io.ParquetFiles

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows

/** LangChain4j's decision and embedding models in queries, by scripted ones that record what they are asked */
class LangChain4jSemanticModelsTest {
    static final List<String> TEXTS = ['late and wet', 'too dear', 'late but cheap', null, 'no comment', 'late and wet', '  ']
    @TempDir
    static Path dir
    static Path file

    @BeforeAll
    static void reviews() {
        file = ParquetFiles.write(dir.resolve('reviews.parquet'), ParquetFiles.schema('message t { required int32 id; optional binary text (UTF8); }'),
                TEXTS.withIndex().collect { String t, int i -> [id: i, text: t] as Map<String, Object> }.iterator())
    }

    /** late is for delivery, dear or cheap for price; it refuses to comment */
    static class Decisions implements DecisionModel {
        final List<DecisionRequest> asked = [].asSynchronized()
        boolean bare

        DecisionResponse doDecide(DecisionRequest request) {
            asked << request
            String text = ((TextInput) request.input()).text()
            def q = request.questions().answer
            def answer
            if (text.contains('no comment')) answer = RefusalAnswer.of()
            else if (q instanceof ChoiceQuestion) {
                double late = text.contains('late') ? 0.6d : 0.1d
                def b = ChoiceAnswer.builder().value(late > 0.5d ? 'delivery' : 'price')
                answer = (bare ? b : b.probabilities([price: 0.9d - late, delivery: late, other: 0.1d])).build()
            } else answer = YesNoAnswer.from(text.contains('late') ? 0.8d : 0.2d)
            DecisionResponse.builder().answers([answer: answer]).build()
        }
    }

    static List<List<Object>> classified(Decisions model, Object labels, Map more = [:]) {
        Query.parquet(file).semanticClassify([column: 'text', output: 'topic', confidence: 'p', labels: labels, model: LangChain4jSemanticModels.of(model, 'scripted')] + more, 'What is it about?')
                .execute(new CpuBackend()).rows.sort { it.id }.collect { [it.topic?.toString(), it.p == null ? null : Math.round((it.p as double) * 100) / 100d] }
    }

    @Test
    void aDecisionModelLabels() {
        def model = new Decisions()
        def labels = ['delivery', 'price', 'other']
        // a NULL, a refusal and a blank text have no label
        assert classified(model, labels) == [['delivery', 0.6d], ['price', 0.8d], ['delivery', 0.6d], [null, null], [null, null], ['delivery', 0.6d], [null, null]]
        assert model.asked.size() == 4                                                       // each distinct text once
        def q = model.asked[0].questions().answer as ChoiceQuestion
        assert q.text() == 'What is it about?' && q.options().keySet().toList() == labels
        assert classified(new Decisions(), labels, [minProbability: 0.7d])*.get(0) == [null, 'price', null, null, null, null, null]
        assert classified(new Decisions(), labels, [parallel: 4, batch: 1]) == classified(new Decisions(), labels)
    }

    @Test
    void whatALabelMeansIsPassedOn() {
        def model = new Decisions()
        assert classified(model, [delivery: 'getting the order', price: null, other: 'anything else'])*.get(0) == ['delivery', 'price', 'delivery', null, null, 'delivery', null]
        assert (model.asked[0].questions().answer as ChoiceQuestion).options() == [delivery: 'getting the order', price: 'price', other: 'anything else']
    }

    @Test
    void aModelThatOnlyNamesItsChoice() {
        assert classified(new Decisions(bare: true), ['delivery', 'price', 'other'])[0..2] == [['delivery', 1d], ['price', 1d], ['delivery', 1d]]
    }

    @Test
    void theSameModelFilters() {
        def r = Query.parquet(file).semanticFilter(column: 'text', model: LangChain4jSemanticModels.of(new Decisions()), threshold: 0.5, 'Is it late?').execute(new CpuBackend())
        assert r.rows*.id.sort() == [0, 2, 5]
    }

    /** a vector of 3 and 4 times the text's length, so 0.6 and 0.8 of it */
    static class Lengths implements EmbeddingModel {
        final List<List<String>> asked = []
        int short_

        Response<List<Embedding>> embedAll(List<TextSegment> segments) {
            asked << segments*.text()
            Response.from(segments.drop(short_).collect { Embedding.from([3f * it.text().length(), 4f * it.text().length()] as float[]) })
        }
    }

    @Test
    void anEmbeddingModelEmbeds() {
        def model = new Lengths()
        def embedder = LangChain4jSemanticModels.embedder(model, 'lengths', 2)
        def rows = Query.parquet(file).embed('v', 'text', embedder).execute(new CpuBackend()).rows.sort { it.id }
        rows.each { row ->
            if (row.id in [3, 6]) assert row.v == null : row
            else assert Math.abs(row.v[0] - 0.6f) < 1e-6 && Math.abs(row.v[1] - 0.8f) < 1e-6 : row
        }
        assert embedder.dimensions == 2
        // its size, by a text of its own, once; then two texts at a time
        assert model.asked.size() == 4 && model.asked.drop(1)*.size() == [2, 2, 1] && model.asked.drop(1).flatten() == TEXTS.findAll { it?.trim() }
        assert embedder.embed([]) == []
        def e = assertThrows(IllegalStateException) { LangChain4jSemanticModels.embedder(new Lengths(short_: 1), 'lengths').embed(['a', 'b']) }
        assert e.message == 'lengths gave 1 vectors for 2 texts'
    }

    /** a model that puts a query and a document differently: 1 and 0, and 0 and 1 */
    static class Searching implements EmbeddingModel {
        Set<EmbeddingParameter<?>> supportedParameters() { [EmbeddingRequestParameters.INPUT_TYPE] as Set }

        EmbeddingResponse doEmbed(EmbeddingRequest request) {
            boolean query = request.inputType() == EmbeddingInputType.QUERY
            EmbeddingResponse.builder().embeddings(request.inputs().collect { Embedding.from([query ? 1f : 0f, query ? 0f : 1f] as float[]) }).build()
        }
    }

    @Test
    void aModelForSearchIsToldWhichIsTheQuery() {
        assert LangChain4jSemanticModels.embedder(new Searching()).embed(['a', null, 'b'])*.toList() == [[0f, 1f], null, [0f, 1f]]
        assert LangChain4jSemanticModels.queryEmbedder(new Searching()).embed(['a'])*.toList() == [[1f, 0f]]
        // one that takes no such word is asked as before
        assert LangChain4jSemanticModels.queryEmbedder(new Lengths()).embed(['a'])[0][1] == 0.8f
    }
}
