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
 * A model that puts each of a batch of texts into one of a fixed set of labels: what a semantic
 * classification asks ({@code Query.semanticClassify}). Adapters put a chat model behind it
 * ({@link ChatJudge}, so Spring AI's and LangChain4j's chat models), a decision model (LangChain4j's:
 * see xolve-langchain4j), or a local one; the core depends on none of them.
 */
@CompileStatic
interface SemanticClassifier extends ParallelCalls {
    String getName()

    /**
     * Per text, in order, a probability for each label (in the labels' order, summing to at most 1),
     * or null where the model gave no answer among the labels. A model that picks one label without
     * a probability gives that label 1 and the others 0. {@code descriptions} (null, or one per label,
     * each possibly null) say what a label means, for the prompt: the answer is still the label.
     */
    List<List<Double>> classify(String question, List<String> labels, List<String> descriptions, List<String> texts)

    /** without descriptions */
    default List<List<Double>> classify(String question, List<String> labels, List<String> texts) {
        classify(question, labels, null, texts)
    }

    /** a label as an option in a prompt: the label, then what it means if that's given */
    static String option(List<String> labels, List<String> descriptions, int i) {
        String d = descriptions == null ? null : descriptions[i]
        d ? "${labels[i]}: ${d}".toString() : labels[i]
    }
}
