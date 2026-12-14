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
package xolve.ai.jitllm

import groovy.transform.CompileStatic
import xolve.ai.BatchModel
import org.beehive.jitllm.api.GenerationRequest
import org.beehive.jitllm.api.GenerationSession
import org.beehive.jitllm.api.LocalModel
import org.beehive.jitllm.api.LocalModels
import org.beehive.jitllm.api.ModelOptions
import org.beehive.jitllm.api.TextGenerationModel

import java.nio.file.Path

/**
 * A {@link BatchModel} backed by jitLLM: a GGUF model running on the same GPU, in the same JVM,
 * as the scan and the kernels. The prompt template gets the row's text as {@code %s}:
 * <pre>
 * def model = new JitLlmModel(Path.of('qwen3-1.7b-q4_k_m.gguf'),
 *         'Classify the sentiment of this review as positive or negative, one word: %s', 4)
 * Query.parquet('sales').filter('price > 150').enrich('sentiment', 'review', model)
 * </pre>
 * Rows are generated one at a time in a reused session; jitLLM's batched decode (see its
 * BATCHED_DECODE.md) is the obvious next step for throughput.
 */
@CompileStatic
class JitLlmModel implements BatchModel {
    private final LocalModel model
    private final GenerationSession session
    private final String template
    private final int maxNewTokens

    JitLlmModel(Path gguf, String template, int maxNewTokens = 32, ModelOptions options = ModelOptions.defaults()) {
        this.model = LocalModels.load(gguf, options)
        this.session = ((TextGenerationModel) model).newSession()
        this.template = template
        this.maxNewTokens = maxNewTokens
    }

    String getName() { "jitllm:${model.info()}" }

    List<String> apply(List<String> inputs) {
        inputs.collect { String text ->
            if (text == null) return null
            session.reset()
            session.generate(GenerationRequest.builder()
                    .prompt(String.format(template, text))
                    .maxNewTokens(maxNewTokens)
                    .temperature(0f)
                    .build()).text().trim()
        }
    }

    void close() {
        session.close()
        model.close()
    }
}
