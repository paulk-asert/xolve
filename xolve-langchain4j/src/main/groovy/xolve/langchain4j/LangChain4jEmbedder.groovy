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
import dev.langchain4j.model.embedding.EmbeddingModel
import dev.langchain4j.model.embedding.request.EmbeddingInputType
import dev.langchain4j.model.embedding.request.EmbeddingRequest
import dev.langchain4j.model.embedding.request.EmbeddingRequestParameters
import groovy.transform.CompileStatic
import xolve.ai.TextEmbedder

/**
 * A LangChain4j {@code EmbeddingModel}, of any provider, as Xolve's {@link TextEmbedder}. The vectors are made of length 1,
 * so that an inner product is their cosine. A text with nothing in it but spaces, which LangChain4j doesn't take, has no vector (NULL).
 * A model made for search may put a question differently from the texts that could answer it: {@code type} says which these are,
 * to a model that takes it. The model is the caller's to close.
 */
@CompileStatic
class LangChain4jEmbedder implements TextEmbedder {
    final EmbeddingModel model
    final String name
    final EmbeddingInputType type
    private final int batch
    private final boolean typed
    private int dimensions

    LangChain4jEmbedder(EmbeddingModel model, String name, EmbeddingInputType type = EmbeddingInputType.DOCUMENT, int batch = 32) {
        if (batch < 1) throw new IllegalArgumentException("batch: at least 1, not $batch")
        this.model = model
        this.name = name
        this.type = type
        this.batch = batch
        this.typed = EmbeddingRequestParameters.INPUT_TYPE in model.supportedParameters()
    }

    /** a model that doesn't say is asked for a vector, once */
    synchronized int getDimensions() {
        if (dimensions == 0) dimensions = model.dimension()
        dimensions
    }

    List<float[]> embed(List<String> texts) {
        float[][] out = new float[texts.size()][]
        List<Integer> asked = (0..<texts.size()).findAll { int i -> texts[i] != null && !texts[i].isBlank() }
        asked.collate(batch).each { List<Integer> some ->
            List<TextSegment> segments = some.collect { int i -> TextSegment.from(texts[i]) }
            List<Embedding> made = typed ? model.embed(EmbeddingRequest.builder().textSegments(segments).inputType(type).build()).embeddings() : model.embedAll(segments).content()
            if (made.size() != some.size()) throw new IllegalStateException("$name gave ${made.size()} vectors for ${some.size()} texts")
            some.eachWithIndex { int i, int k -> out[i] = unit(made[k].vector()) }
        }
        out.toList()
    }

    private static float[] unit(float[] v) {
        double squares = 0d
        for (int i = 0; i < v.length; i++) squares += (double) v[i] * v[i]
        if (squares == 0d) return v
        double length = Math.sqrt(squares)
        float[] u = new float[v.length]
        for (int i = 0; i < v.length; i++) u[i] = (float) (v[i] / length)
        u
    }
}
