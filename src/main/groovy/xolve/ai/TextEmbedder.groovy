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
 * An embedding model, batch at a time: text in, a float vector out. What
 * {@code Query.embed} runs over a string column, so documents are embedded where they are scanned
 * (on the GPU, through jitLLM in {@code xolve-jitllm}, or by any of LangChain4j's, in {@code xolve-langchain4j}) and the vectors land in a vector column, the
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
