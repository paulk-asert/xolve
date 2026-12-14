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
 * How many calls a model may take at once: what a semantic step's {@code parallel} option (default
 * 1, opt-in) is capped at. The default, 1, is for models that aren't safe to call from several threads, or gain nothing
 * from it (one in-process GPU session, as {@code JitLlmJudge}). Remote chat models ({@link ChatJudge},
 * so Spring AI's and LangChain4j's) take several, each batch a request of its own.
 */
@CompileStatic
interface ParallelCalls {
    default int getMaxParallel() { 1 }
}
