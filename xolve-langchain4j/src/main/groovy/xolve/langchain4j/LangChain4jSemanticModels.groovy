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

import dev.langchain4j.model.chat.ChatModel
import dev.langchain4j.model.decision.DecisionModel
import dev.langchain4j.model.decision.request.ChoiceQuestion
import dev.langchain4j.model.decision.request.DecisionRequest
import dev.langchain4j.model.decision.request.YesNoQuestion
import dev.langchain4j.model.embedding.EmbeddingModel
import dev.langchain4j.model.embedding.request.EmbeddingInputType
import groovy.transform.CompileStatic
import xolve.ai.ChatJudge
import xolve.ai.SemanticClassifier
import xolve.ai.SemanticModel
import xolve.ai.TextEmbedder

/**
 * LangChain4j's models behind Xolve's semantic steps:
 * <ul>
 *   <li>{@link #of(ChatModel)}: a chat model, for {@code semanticFilter} and {@code semanticClassify}, a batch of texts
 *   per prompt (see {@link ChatJudge}); a yes or a label it picks has the probability 1;</li>
 *   <li>{@link #of(DecisionModel)}: a decision model, for both (TypeSafe's System One API, served locally by
 *   Ollama for models such as tev1, or one in this JVM, as jinfer's): one question per text, answered with calibrated
 *   probabilities, which the filter's threshold then decides on. A refusal is no answer (not kept, no label), and neither has a blank text one;</li>
 *   <li>{@link #embedder} and {@link #queryEmbedder}: an embedding model, for {@code Query.embed} and for what is searched for.</li>
 * </ul>
 */
@CompileStatic
class LangChain4jSemanticModels {
    static ChatJudge of(ChatModel chatModel, String name = 'langchain4j') {
        new ChatJudge(name, { String prompt -> chatModel.chat(prompt) } as java.util.function.Function<String, String>)
    }

    static DecisionJudge of(DecisionModel decisionModel, String name = null) {
        new DecisionJudge(decisionModel, name ?: (decisionModel.modelName() ?: 'decision-model'))
    }

    /** for the texts to be searched; {@code batch}: how many in each call to the model */
    static TextEmbedder embedder(EmbeddingModel model, String name = null, int batch = 32) {
        new LangChain4jEmbedder(model, name ?: (model.modelName() ?: 'embedding-model'), EmbeddingInputType.DOCUMENT, batch)
    }

    /** for what is searched for: the same model, told that the text is a query, where it takes that. It is the one for SQL's {@code EMBED('text')} */
    static TextEmbedder queryEmbedder(EmbeddingModel model, String name = null) {
        new LangChain4jEmbedder(model, name ?: (model.modelName() ?: 'embedding-model'), EmbeddingInputType.QUERY)
    }

    @CompileStatic
    static class DecisionJudge implements SemanticModel, SemanticClassifier {
        final DecisionModel model
        final String name

        DecisionJudge(DecisionModel model, String name) { this.model = model; this.name = name }

        String getName() { name }

        /** one request per text, as a remote chat model's: several may be in flight */
        int getMaxParallel() { 4 }

        List<Double> judge(String question, List<String> texts) {
            texts.collect { String t ->
                if (t.isBlank()) return (Double) null               // LangChain4j takes no such text, and there's nothing to judge
                def response = model.decide(DecisionRequest.builder().input(t).question('answer', YesNoQuestion.from(question)).build())
                response.isRefused('answer') ? (Double) null : (Double) response.yesNo('answer').probability()
            }
        }

        List<List<Double>> classify(String question, List<String> labels, List<String> descriptions, List<String> texts) {
            // a label that has no description among some that do stands for itself
            def options = descriptions?.any() ? ChoiceQuestion.from(question, (0..<labels.size()).collectEntries { int i -> [labels[i], descriptions[i] ?: labels[i]] } as Map<String, String>)
                    : ChoiceQuestion.from(question, labels)
            texts.collect { String t ->
                if (t.isBlank()) return (List<Double>) null
                def response = model.decide(DecisionRequest.builder().input(t).question('answer', options).build())
                if (response.isRefused('answer')) return (List<Double>) null
                def answer = response.choice('answer')
                def given = answer.probabilities()
                // a model may only name its choice
                labels.collect { String l -> given ? (Double) (given[l] ?: 0d) : (Double) (l == answer.value() ? 1d : 0d) }
            }
        }
    }
}
