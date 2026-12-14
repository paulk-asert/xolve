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
package xolve.ai

import groovy.transform.CompileStatic

/**
 * A model that answers a yes/no question about each of a batch of texts, with the probability
 * of yes: what a semantic filter asks. Adapters put a chat model behind it (Spring AI's
 * {@code ChatModel}, LangChain4j's {@code ChatModel} or {@code DecisionModel}: see xolve-spring-ai
 * and xolve-langchain4j), or a local one; the core depends on none of them.
 */
@CompileStatic
interface SemanticModel extends ParallelCalls {
    String getName()

    /** one probability of "yes" (0 to 1) per text, in order; null where the model gave no answer */
    List<Double> judge(String question, List<String> texts)
}
