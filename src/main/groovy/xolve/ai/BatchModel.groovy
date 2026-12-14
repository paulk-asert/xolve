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
