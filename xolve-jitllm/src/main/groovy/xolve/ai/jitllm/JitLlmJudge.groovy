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
import xolve.ai.SemanticClassifier
import xolve.ai.SemanticModel
import org.beehive.jitllm.api.ChatMessage
import org.beehive.jitllm.api.ChatRole
import org.beehive.jitllm.api.DecisionSession
import org.beehive.jitllm.api.LocalModel
import org.beehive.jitllm.api.LocalModels
import org.beehive.jitllm.api.ModelOptions
import org.beehive.jitllm.api.TextGenerationModel

import java.nio.file.Path
import java.util.function.Function

/**
 * A semantic filter's judge running in the query's own JVM, on the same GPU: a GGUF model through
 * jitLLM's {@link DecisionSession}, which scores instead of generating. Each text is a branch of one
 * call: the instructions and the question are the shared prefix, prefilled once; for each text, the
 * logits of the first answer token are read for "Yes" and "No", and P(yes) is their softmax, a
 * probability the filter's threshold decides on, with no text generated and no service to call.
 * <pre>
 * def judge = new JitLlmJudge(Path.of('model.gguf'))
 * Query.parquet('reviews').filter('stars <= 3').semanticFilter(column: 'text', model: judge, 'About delivery?')
 * </pre>
 * Throughput comes from the batch (one score call per batch, the prefix shared), not from parallel
 * calls: one in-process GPU is better fed by one session than contended by several.
 * <p>It classifies the same way ({@link SemanticClassifier}): the labels are lettered options in the
 * shared prefix, and each text's probabilities are the softmax of the logits of the first answer
 * token for the letters A to Z. Letters, not numbers: tokenizers such as Mistral's split digits from
 * a leading space, so a model answering " 1" starts with a bare space token, while " A" is one token.
 * The instructions, options and text are one user message: with Mistral 7B, options in a system
 * message gave near-random answers (3 of 12), and in the user message 8 of 12, confident where right.
 */
@CompileStatic
class JitLlmJudge implements SemanticModel, SemanticClassifier, AutoCloseable {
    /** scores conversations: the logits of each branch's candidate tokens (DecisionSession.scoreConversations) */
    @CompileStatic
    static interface Scorer {
        float[][] score(List<List<ChatMessage>> conversations, int[][] candidates)
    }

    static final String INSTRUCTIONS = 'You judge a text. Answer the question about it with Yes or No, nothing else.'
    static final String CLASSIFY = 'You classify a text. Answer with the letter of the one option that fits it best, nothing else.'

    final String name
    private final Scorer scorer
    /** the candidate token ids, and which of them say yes */
    private final int[] candidates
    private final boolean[] yes
    private final int maxChars
    private final Function<String, List<Integer>> encode
    private final Function<Integer, String> decode
    private LocalModel model
    private DecisionSession session

    JitLlmJudge(Path gguf, ModelOptions options = ModelOptions.defaults(), int maxChars = 2000, String name = null) {
        def loaded = LocalModels.load(gguf, options)
        def s = DecisionSession.open((TextGenerationModel) loaded)
        def tokenizer = s.model().tokenizer()
        this.name = "jitllm:${name ?: gguf.fileName}"
        this.model = loaded
        this.session = s
        this.scorer = { List<List<ChatMessage>> c, int[][] k -> s.scoreConversations(c, k).logits() } as Scorer
        this.maxChars = maxChars
        this.encode = { String w -> tokenizer.encodeAsList(w) } as Function<String, List<Integer>>
        this.decode = { Integer id -> tokenizer.decode([id]) } as Function<Integer, String>
        def ids = answerTokens(encode, decode)
        this.candidates = ids.keySet() as int[]
        this.yes = ids.values() as boolean[]
    }

    /** with another scorer and tokenizer (tests) */
    JitLlmJudge(String name, Scorer scorer, Function<String, List<Integer>> encode, Function<Integer, String> decode, int maxChars = 2000) {
        this.name = name
        this.scorer = scorer
        this.maxChars = maxChars
        this.encode = encode
        this.decode = decode
        def ids = answerTokens(encode, decode)
        this.candidates = ids.keySet() as int[]
        this.yes = ids.values() as boolean[]
    }

    /**
     * The first token of each way of writing the answer (Yes, yes, " Yes"... and No), kept only if it
     * decodes to the start of that answer: a bare space or an empty piece would say nothing.
     */
    static Map<Integer, Boolean> answerTokens(Function<String, List<Integer>> encode, Function<Integer, String> decode) {
        Map<Integer, Boolean> ids = new LinkedHashMap<>()
        ['Yes', 'yes', ' Yes', ' yes', 'YES', 'No', 'no', ' No', ' no', 'NO'].each { String w ->
            def tokens = encode.apply(w)
            if (!tokens) return
            int id = tokens[0]
            String piece = decode.apply(id)?.trim()?.toLowerCase()
            boolean isYes = w.trim().toLowerCase() == 'yes'
            if (!piece || !(isYes ? 'yes' : 'no').startsWith(piece)) return
            if (ids.containsKey(id) && ids[id] != isYes) throw new IllegalStateException("token $id starts both yes and no")
            ids[id] = isYes
        }
        if (!ids.values().contains(true) || !ids.values().contains(false)) throw new IllegalStateException("no tokens for yes and no: $ids")
        ids
    }

    String getName() { name }

    List<Double> judge(String question, List<String> texts) {
        String system = "${INSTRUCTIONS}\nQuestion: ${question}"
        List<List<ChatMessage>> conversations = new ArrayList<>(texts.size())
        for (String t : texts) {
            conversations << ([ChatMessage.of(ChatRole.SYSTEM, system),
                               ChatMessage.of(ChatRole.USER, t.length() > maxChars ? t.take(maxChars) : t)] as List<ChatMessage>)
        }
        int[][] wanted = new int[texts.size()][]
        for (int b = 0; b < wanted.length; b++) wanted[b] = candidates
        float[][] logits = scorer.score(conversations, wanted)
        logits.collect { float[] l -> probability(l, yes) }
    }

    List<List<Double>> classify(String question, List<String> labels, List<String> descriptions, List<String> texts) {
        if (labels.size() > 26) throw new IllegalArgumentException("${name}: at most 26 labels (one letter each), not ${labels.size()}")
        Map<Integer, Integer> ids = optionTokens(labels.size(), encode, decode)
        int[] candidates = ids.keySet() as int[]
        int[] labelOf = ids.values() as int[]
        // all in the user message, the text last: chat formats without a system role (Mistral's) don't
        // carry the options otherwise, and the instructions and options are still the shared prefix
        String prefix = "${CLASSIFY}\nQuestion: ${question}\nOptions:\n" +
                labels.indices.collect { int i -> "${letter(i)}. ${SemanticClassifier.option(labels, descriptions, i)}" }.join('\n') + '\nText: '
        List<List<ChatMessage>> conversations = new ArrayList<>(texts.size())
        for (String t : texts) {
            conversations << ([ChatMessage.of(ChatRole.USER, prefix + (t.length() > maxChars ? t.take(maxChars) : t))] as List<ChatMessage>)
        }
        int[][] wanted = new int[texts.size()][]
        for (int b = 0; b < wanted.length; b++) wanted[b] = candidates
        float[][] logits = scorer.score(conversations, wanted)
        logits.collect { float[] l -> probabilities(l, labelOf, labels.size()) }
    }

    static String letter(int i) { String.valueOf((char) (65 + i)) }      // A, B, C...

    /**
     * The first token of each way of writing option k's letter ("A", " A"), kept only if it decodes
     * to exactly that letter: to the label's index. A letter with no token of its own is refused.
     */
    static Map<Integer, Integer> optionTokens(int n, Function<String, List<Integer>> encode, Function<Integer, String> decode) {
        Map<Integer, Integer> ids = new LinkedHashMap<>()
        for (int k = 0; k < n; k++) {
            String l = letter(k)
            for (String w : [l, ' ' + l]) {
                def tokens = encode.apply(w)
                if (!tokens) continue
                int id = tokens[0]
                if (decode.apply(id)?.trim() != l) continue
                if (ids.containsKey(id) && ids[id] != k) throw new IllegalStateException("token $id starts options ${letter(ids[id])} and $l")
                ids[id] = k
            }
            if (!ids.values().contains(k)) throw new IllegalStateException("no token of its own for option $l")
        }
        ids
    }

    /** each label's probability: the softmax of the candidates' logits, summed per label */
    static List<Double> probabilities(float[] logits, int[] labelOf, int n) {
        double max = Double.NEGATIVE_INFINITY
        for (float x : logits) max = Math.max(max, x)
        double[] p = new double[n]
        double total = 0
        for (int i = 0; i < logits.length; i++) {
            double e = Math.exp(logits[i] - max)
            p[labelOf[i]] += e
            total += e
        }
        (0..<n).collect { int j -> p[j] / total }
    }

    /** P(yes): the softmax of the candidates' logits, the yes ones summed against the no ones */
    static double probability(float[] logits, boolean[] yes) {
        double max = Double.NEGATIVE_INFINITY
        for (float x : logits) max = Math.max(max, x)
        double y = 0, n = 0
        for (int i = 0; i < logits.length; i++) {
            double e = Math.exp(logits[i] - max)
            if (yes[i]) y += e else n += e
        }
        y / (y + n)
    }

    void close() {
        session?.close()
        model?.close()
    }
}
