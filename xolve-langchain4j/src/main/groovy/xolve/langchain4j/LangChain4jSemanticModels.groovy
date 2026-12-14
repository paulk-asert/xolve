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
import dev.langchain4j.model.decision.request.DecisionRequest
import dev.langchain4j.model.decision.request.YesNoQuestion
import groovy.transform.CompileStatic
import xolve.ai.ChatJudge
import xolve.ai.SemanticModel

/**
 * LangChain4j's models behind Xolve's semantic filters:
 * <ul>
 *   <li>{@link #of(ChatModel)}: a chat model, a batch of texts per prompt (see {@link ChatJudge}), yes 1, no 0;</li>
 *   <li>{@link #of(DecisionModel)}: a decision model (TypeSafe's System One API, served locally by
 *   Ollama for models such as tev1): one yes/no question per text, answered with a calibrated
 *   probability, which the filter's threshold then decides on. A refusal is no answer (not kept).</li>
 * </ul>
 */
@CompileStatic
class LangChain4jSemanticModels {
    static SemanticModel of(ChatModel chatModel, String name = 'langchain4j') {
        new ChatJudge(name, { String prompt -> chatModel.chat(prompt) } as java.util.function.Function<String, String>)
    }

    static SemanticModel of(DecisionModel decisionModel, String name = null) {
        new DecisionJudge(decisionModel, name ?: (decisionModel.modelName() ?: 'decision-model'))
    }

    @CompileStatic
    static class DecisionJudge implements SemanticModel {
        final DecisionModel model
        final String name

        DecisionJudge(DecisionModel model, String name) { this.model = model; this.name = name }

        String getName() { name }

        /** one request per text, as a remote chat model's: several may be in flight */
        int getMaxParallel() { 4 }

        List<Double> judge(String question, List<String> texts) {
            texts.collect { String t ->
                def response = model.decide(DecisionRequest.builder().input(t).question('answer', YesNoQuestion.from(question)).build())
                response.isRefused('answer') ? (Double) null : (Double) response.yesNo('answer').probability()
            }
        }
    }
}
