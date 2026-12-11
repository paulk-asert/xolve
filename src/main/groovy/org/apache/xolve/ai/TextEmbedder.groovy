package org.apache.xolve.ai

import groovy.transform.CompileStatic

/**
 * An in-process embedding model, batch at a time: text in, a float vector out. What
 * {@code Query.embed} runs over a string column, so documents are embedded where they are scanned
 * (on the GPU, through jitLLM in {@code xolve-jitllm}) and the vectors land in a vector column, the
 * type Xolve's similarity kernels read.
 */
@CompileStatic
interface TextEmbedder extends AutoCloseable {
    String getName()

    int getDimensions()

    /** one vector per input; a null input yields a null vector */
    List<float[]> embed(List<String> texts)

    default void close() {}
}
