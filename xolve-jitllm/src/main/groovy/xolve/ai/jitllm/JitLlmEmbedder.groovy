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
import xolve.ai.TextEmbedder
import org.beehive.jitllm.api.EmbeddingSession
import org.beehive.jitllm.api.LocalModel
import org.beehive.jitllm.api.LocalModels
import org.beehive.jitllm.api.ModelOptions
import org.beehive.jitllm.api.TextGenerationModel

import java.nio.file.Path

/**
 * An embedding model in-process through jitLLM (a Qwen3-Embedding GGUF, say), on the GPU with
 * {@code -Duse.tornadovm=true}: Xolve's {@link TextEmbedder}, for {@code Query.embed}. Vectors are
 * L2-normalized by default, so an inner product is their cosine (what a vector index such as
 * Doris's, which has no cosine metric, wants). A {@code prefix} is put before each text: Qwen3's
 * embedding models embed queries with an instruction, documents without.
 * <pre>
 * def embedder = new JitLlmEmbedder(Path.of('Qwen3-Embedding-0.6B-Q8_0.gguf'))
 * Query.parquet('reviews').embed('embedding', 'text', embedder).execute()
 * </pre>
 */
@CompileStatic
class JitLlmEmbedder implements TextEmbedder {
    private final LocalModel model
    private final EmbeddingSession session
    final String name
    final boolean normalize
    String prefix = ''
    /** texts per call into jitLLM */
    int batch = 32

    JitLlmEmbedder(Path gguf, ModelOptions options = ModelOptions.builder().contextLength(512).build(), boolean normalize = true) {
        model = LocalModels.load(gguf, options)
        if (!(model instanceof TextGenerationModel)) throw new IllegalArgumentException("$gguf: not a model jitLLM can embed with")
        session = EmbeddingSession.open((TextGenerationModel) model)
        this.name = "jitllm:${gguf.fileName}"
        this.normalize = normalize
    }

    int getDimensions() { session.dimension() }

    List<float[]> embed(List<String> texts) {
        List<float[]> out = new ArrayList<>(texts.size())
        List<String> chunk = []
        def flush = {
            if (chunk) { session.embedAll(chunk.collect { prefix + it }).each { float[] v -> out << (normalize ? unit(v) : v) }; chunk.clear() }
        }
        for (String t : texts) {
            if (t == null) { flush(); out << (float[]) null; continue }
            chunk << t
            if (chunk.size() >= batch) flush()
        }
        flush()
        out
    }

    /** one text, as a query (with this embedder's prefix, or another) */
    float[] embedOne(String text, String withPrefix = prefix) {
        float[] v = session.embedAll([withPrefix + text])[0]
        normalize ? unit(v) : v
    }

    static float[] unit(float[] v) {
        double n = 0
        for (float x : v) n += x * x
        n = Math.sqrt(n)
        if (n == 0) return v
        float[] u = new float[v.length]
        for (int i = 0; i < v.length; i++) u[i] = (float) (v[i] / n)
        u
    }

    void close() {
        session.close()
        model.close()
    }
}
