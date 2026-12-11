package org.apache.xolve.ai

import groovy.transform.CompileStatic

/**
 * How many calls a model may take at once: what a semantic step's {@code parallel} option (default
 * 1, opt-in) is capped at. The default, 1, is for models that aren't safe to call from several threads, or gain nothing
 * from it (one in-process GPU session, as {@code JitLlmJudge}). Remote chat models ({@link ChatJudge},
 * so Spring AI's and LangChain4j's) take several, each batch a request of its own.
 */
@CompileStatic
interface ParallelCalls {
    default int getMaxParallel() { 1 }
}
