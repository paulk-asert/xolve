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
package xolve.agent

import org.beehive.jitllm.api.*

import java.nio.file.Path

/** Can this GGUF model call tools through jitLLM, and embed? Args: gguf=PATH [embed=true] */
class AgentProbe {
    static void main(String[] args) {
        Map<String, String> opts = args.collectEntries { it.split('=', 2) as List }
        def model = LocalModels.load(Path.of(opts.gguf), ModelOptions.builder().contextLength(4096).build())
        try {
            println "model: ${model.info()}"
            if (model instanceof TextGenerationModel) {
                def tm = (TextGenerationModel) model
                if (opts.embed == 'true') {
                    def e = EmbeddingSession.open(tm)
                    long t = System.nanoTime()
                    def vs = e.embedAll(['The book arrived damaged', 'Pages were torn on delivery', 'Great garden hose'])
                    printf('embeddings: dim %d, 3 texts in %.0f ms%n', e.dimension(), (System.nanoTime() - t) / 1e6d)
                    def cos = { float[] a, float[] b -> double d = 0, na = 0, nb = 0; for (int i = 0; i < a.length; i++) { d += a[i] * b[i]; na += a[i] * a[i]; nb += b[i] * b[i] }; d / Math.sqrt(na * nb) }
                    printf('cosine: damaged~torn %.3f, damaged~hose %.3f%n', cos(vs[0], vs[1]), cos(vs[0], vs[2]))
                    e.close()
                    return
                }
                def tool = new ToolSpec('query', 'Run a SQL query over the sales table (columns: region INTEGER, category VARCHAR, price REAL, qty REAL) and return its rows',
                        '{"type":"object","properties":{"sql":{"type":"string","description":"the SQL query"}},"required":["sql"]}')
                def session = tm.newSession(SessionOptions.builder().thinkingMode(ThinkingMode.DISABLED).build())
                long t = System.nanoTime()
                def r = session.generate(GenerationRequest.builder()
                        .messages([ChatMessage.of(ChatRole.USER, 'Which region has the most revenue (price * qty) from books?')])
                        .tools([tool]).maxNewTokens(200).temperature(0f).build())
                printf('%.1f s, finish %s, %d prompt / %d generated tokens%n', (System.nanoTime() - t) / 1e9, r.finishReason(), r.promptTokens(), r.generatedTokens())
                println "text: ${r.text()}"
                println "tool calls: ${r.toolCalls()?.collect { "${it.name()}(${it.argumentsJson()})" }}"
                session.close()
            }
        } finally {
            model.close()
        }
    }
}
