package org.apache.xolve.ai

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
