package org.apache.xolve.ai.jitllm

import groovy.transform.CompileStatic
import org.apache.xolve.ai.SemanticModel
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
 */
@CompileStatic
class JitLlmJudge implements SemanticModel, AutoCloseable {
    /** scores conversations: the logits of each branch's candidate tokens (DecisionSession.scoreConversations) */
    @CompileStatic
    static interface Scorer {
        float[][] score(List<List<ChatMessage>> conversations, int[][] candidates)
    }

    static final String INSTRUCTIONS = 'You judge a text. Answer the question about it with Yes or No, nothing else.'

    final String name
    private final Scorer scorer
    /** the candidate token ids, and which of them say yes */
    private final int[] candidates
    private final boolean[] yes
    private final int maxChars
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
        def ids = answerTokens({ String w -> tokenizer.encodeAsList(w) } as Function<String, List<Integer>>,
                { Integer id -> tokenizer.decode([id]) } as Function<Integer, String>)
        this.candidates = ids.keySet() as int[]
        this.yes = ids.values() as boolean[]
    }

    /** with another scorer and tokenizer (tests) */
    JitLlmJudge(String name, Scorer scorer, Function<String, List<Integer>> encode, Function<Integer, String> decode, int maxChars = 2000) {
        this.name = name
        this.scorer = scorer
        this.maxChars = maxChars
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
