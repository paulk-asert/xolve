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
import xolve.ai.ChatJudge
import org.springframework.ai.chat.model.ChatModel
import org.springframework.ai.chat.prompt.Prompt

/**
 * A Spring AI {@link ChatModel} as Xolve's {@link xolve.ai.SemanticModel}, for semantic filters:
 * <pre>
 * Query.parquet('reviews').filter('stars <= 2')
 *      .semanticFilter(column: 'text', model: new SpringAiSemanticModel(chatModel), 'Is this about late delivery?')
 * </pre>
 * Batches go in one prompt each, as {@link ChatJudge} asks; chat models give no probability, so yes is 1, no 0.
 */
@CompileStatic
class SpringAiSemanticModel extends ChatJudge {
    final ChatModel chatModel

    SpringAiSemanticModel(ChatModel chatModel, String name = 'spring-ai') {
        // through call(Prompt), which every ChatModel implements itself
        super(name, { String prompt -> chatModel.call(new Prompt(prompt))?.result?.output?.text } as java.util.function.Function<String, String>)
        this.chatModel = chatModel
    }
}
