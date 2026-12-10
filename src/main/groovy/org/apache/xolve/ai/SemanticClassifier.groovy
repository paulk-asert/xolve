package org.apache.xolve.ai

import groovy.transform.CompileStatic

/**
 * A model that puts each of a batch of texts into one of a fixed set of labels: what a semantic
 * classification asks ({@code Query.semanticClassify}). Adapters put a chat model behind it
 * ({@link ChatJudge}, so Spring AI's and LangChain4j's chat models), or a local one; the core
 * depends on none of them.
 */
@CompileStatic
interface SemanticClassifier {
    String getName()

    /**
     * Per text, in order, a probability for each label (in the labels' order, summing to at most 1),
     * or null where the model gave no answer among the labels. A model that picks one label without
     * a probability gives that label 1 and the others 0.
     */
    List<List<Double>> classify(String question, List<String> labels, List<String> texts)
}
