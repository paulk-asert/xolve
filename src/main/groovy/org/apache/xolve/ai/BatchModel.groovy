package org.apache.xolve.ai

import groovy.transform.CompileStatic

/**
 * An in-process model applied to a column, batch at a time: the SPI that jitLLM (text
 * generation, embeddings) and jitNN plug into, so inference runs in the same JVM as the scan and
 * kernels, without a Python worker or an HTTP hop.
 * <p>
 * The core has no dependency on any model runtime; adapters live in their own modules
 * (see {@code xolve-jitllm}).
 */
@CompileStatic
interface BatchModel extends AutoCloseable {
    String getName()

    /** one output per input; a null input yields a null output */
    List<String> apply(List<String> inputs)

    default void close() {}
}
