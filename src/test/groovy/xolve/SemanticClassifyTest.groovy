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
package xolve

import xolve.ai.ChatJudge
import xolve.ai.SemanticBudgetExceeded
import xolve.ai.SemanticClassifier
import xolve.exec.CpuBackend
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import java.util.function.Function

import static xolve.ops.HashAggregate.count
import static org.junit.jupiter.api.Assertions.*

/**
 * Semantic classification: a label per row from a fixed set, asked only about the rows the cheap
 * filters keep, in batches, each distinct text once, within a budget of calls; a label the model
 * didn't give is NULL, never guessed. The reviews are SemanticFilterTest's.
 */
class SemanticClassifyTest {
    @TempDir
    static Path dir
    static List<Map<String, Object>> reviews

    @BeforeAll
    static void data() {
        reviews = (0..<5000).collect { int i ->
            def texts = SemanticFilterTest.TEXTS
            [id: i, stars: (i * 7) % 5 + 1, text: i % 101 == 0 ? null : (Object) texts[(i * 3) % texts.size()]] as Map<String, Object>
        }
        JoinTest.write(dir.resolve('reviews.parquet'), 'message reviews { required int32 id; required int32 stars; optional binary text (UTF8); }', reviews)
    }

    static Query reviewsQ() { Query.parquet(dir.resolve('reviews.parquet')).batchSize(1024) }

    static final List<String> LABELS = ['delivery', 'taste', 'price', 'packaging']

    /** a label by keyword, with a probability, and a record of what it was asked */
    static class KeywordClassifier implements SemanticClassifier {
        final List<List<String>> calls = []
        String getName() { 'keywords' }

        List<String> descriptionsSeen
        List<List<Double>> classify(String question, List<String> labels, List<String> descriptions, List<String> texts) {
            descriptionsSeen = descriptions
            calls << new ArrayList<String>(texts)
            texts.collect { String t -> probabilities(labels, t) }
        }

        static List<Double> probabilities(List<String> labels, String t) {
            String label = t =~ /late|courier|delivery|arrived/ ? 'delivery' : t =~ /taste|sweet/ ? 'taste' :
                    t.contains('cheaper') ? 'price' : t =~ /box|packaging/ ? 'packaging' : null
            if (label == null) return null                                       // "my kids love it": no answer
            double p = t.contains('box') ? 0.4d : 0.9d                           // a crushed box: an unsure one
            labels.collect { String l -> l == label ? p : (1 - p) / (labels.size() - 1) }
        }
    }

    static String expected(String text, double min = 0) {
        def p = text == null ? null : KeywordClassifier.probabilities(LABELS, text)
        if (p == null) return null
        int best = (0..<p.size()).max { p[it] }
        p[best] >= min ? LABELS[best] : null
    }

    @Test
    void eachRowGetsTheMostProbableLabelOrNull() {
        def model = new KeywordClassifier()
        def r = reviewsQ()
                .semanticClassify(column: 'text', output: 'topic', confidence: 'p', labels: LABELS, model: model, batch: 4,
                        'What is this review mainly about?')
                .filter('stars <= 2')
                .execute(new CpuBackend())
        def want = reviews.findAll { (int) it.stars <= 2 }
        assertEquals(want.size(), r.rows.size())
        Map<Integer, Map> byId = r.rows.collectEntries { [(it.id): it] }
        want.each { Map w ->
            def row = byId[(int) w.id]
            assertEquals(expected((String) w.text), row.topic?.toString(), "row ${w.id}: ${w.text}")
            if (row.topic == null) assertNull(row.p)
            else assertEquals(((String) w.text).contains('box') ? 0.4f : 0.9f, (float) row.p, 1e-6f)
        }
        // the model saw each distinct text of the low-starred reviews once, at most 4 to a call
        def asked = model.calls.flatten()
        assertEquals(asked.size(), (asked as Set).size(), "asked twice: $asked")
        assertTrue(model.calls.every { it.size() <= 4 })
        // the cheap filter ran first, in a kernel, though it was listed after
        def plan = r.profile.join('\n')
        assertTrue(plan.indexOf('SemanticClassify') < plan.indexOf('FilterProject[filter (stars <= 2)'), plan)
        def stats = r.profile.find { it.contains('SemanticClassify') }
        assertTrue(stats.contains("${asked.size()} classified in ${model.calls.size()} call(s)"), stats)
    }

    @Test
    void labelsGroupAndConfidenceFiltersInAKernel() {
        def r = reviewsQ()
                .semanticClassify(column: 'text', output: 'topic', confidence: 'p', labels: LABELS, model: new KeywordClassifier(), 'topic?')
                .filter('p >= 0.5')                                   // reads the confidence: stays after the step
                .aggregate(['topic'], count())
                .execute(new CpuBackend())
        def want = reviews.findAll { it.text != null && expected((String) it.text, 0.5) != null }
                .countBy { expected((String) it.text) }.collectEntries { k, v -> [k, (long) v] }
        assertEquals(want, r.rows.collectEntries { [(it.topic.toString()): ((Number) it.count).longValue()] })
        // the unsure crushed boxes were filtered out; the sure "lovely packaging" stays
        assertEquals(reviews.count { it.text == 'lovely packaging' }, want.packaging)
    }

    @Test
    void minProbabilityLeavesTheUnsureUnlabelled() {
        def r = reviewsQ()
                .semanticClassify(column: 'text', output: 'topic', labels: LABELS, model: new KeywordClassifier(), minProbability: 0.5, 'topic?')
                .aggregate(['topic'], count()).execute(new CpuBackend())
        def counts = r.rows.collectEntries { [(it.topic?.toString()): ((Number) it.count).longValue()] }
        long nulls = reviews.count { expected((String) it.text, 0.5) == null }
        assertEquals(nulls, counts[null])
        assertEquals((long) reviews.count { it.text == 'lovely packaging' }, counts.packaging)    // not the unsure boxes
    }

    @Test
    void aQueryOverItsBudgetOfCallsIsRefusedBeforeTheCall() {
        def model = new KeywordClassifier()
        def e = assertThrows(SemanticBudgetExceeded) {
            reviewsQ().semanticClassify(column: 'text', output: 'topic', labels: LABELS, model: model,
                    batch: 2, maxCalls: 3, 'topic?').execute(new CpuBackend())
        }
        assertEquals(3, model.calls.size())
        assertTrue(e.message.contains('budget of 3'), e.message)
    }

    @Test
    void labelsCanSayWhatTheyMean() {
        def model = new KeywordClassifier()
        def r = reviewsQ().filter('stars == 1')
                .semanticClassify(column: 'text', output: 'topic', model: model, 'topic?',
                        labels: [delivery: 'late, lost or not arrived', taste: 'flavour', price: null, packaging: 'the box'])
                .aggregate(['topic'], count()).execute(new CpuBackend())
        assertEquals(['late, lost or not arrived', 'flavour', null, 'the box'], model.descriptionsSeen)
        assertTrue(r.rows*.topic.every { it == null || it.toString() in LABELS })       // the column holds labels, not descriptions
    }

    @Test
    void chatPromptsCarryTheDescriptions() {
        List<String> prompts = []
        def judge = chat({ String p -> prompts << p; '["delivery"]' } as Function<String, String>)
        judge.classify('topic?', ['delivery', 'price'], ['late or lost', null], ['x'])
        assertTrue(prompts[0].contains('- delivery: late or lost\n- price\n'), prompts[0])
        prompts.clear()
        judge.classify('topic?', ['delivery', 'price'], ['x'])
        assertFalse(prompts[0].contains('What the labels mean'), prompts[0])
    }

    @Test
    void labelsAreChecked() {
        [[], ['only'], ['a', 'a'], ['a', ' ']].each { labels ->
            assertThrows(IllegalArgumentException) {
                reviewsQ().semanticClassify(column: 'text', output: 'topic', labels: labels, model: new KeywordClassifier(), 'q')
            }
        }
    }

    // ---- a chat model's replies, through ChatJudge

    static ChatJudge chat(Function<String, String> reply) { new ChatJudge('chat', reply) }

    @Test
    void aChatModelAnswersABatchAsAJsonArrayOfLabels() {
        List<String> prompts = []
        def judge = chat({ String p -> prompts << p; '```json\n["delivery", "Taste", "price"]\n```' } as Function<String, String>)
        def out = judge.classify('topic?', LABELS, ['late', 'sweet', 'cheaper elsewhere'])
        assertEquals([[1d, 0d, 0d, 0d], [0d, 1d, 0d, 0d], [0d, 0d, 1d, 0d]], out)
        assertEquals(1, prompts.size())
        assertTrue(prompts[0].contains('"delivery", "taste", "price", "packaging"') && prompts[0].contains('3. cheaper elsewhere'), prompts[0])
    }

    @Test
    void aReplyOutsideTheLabelsIsAskedAgainOneTextAtATime() {
        // the batch reply has a label that isn't one: each text is asked on its own; an answer that
        // names no label, or two, is no answer
        def replies = ['["delivery", "shipping"]', 'Delivery.', 'it is about taste and price']
        int i = 0
        def judge = chat({ String p -> replies[i++] } as Function<String, String>)
        def out = judge.classify('topic?', LABELS, ['late', 'sweet and cheap'])
        assertEquals([[1d, 0d, 0d, 0d], null], out)
        assertEquals(3, i)
    }

    @Test
    void labelsMatchAsWholeWords() {
        def judge = chat({ String p -> p.startsWith('Put each') ? 'no idea' : 'I would say non-delivery' } as Function<String, String>)
        assertEquals([null], judge.classify('topic?', LABELS, ['x']))            // "non-delivery" isn't "delivery"
        assertNull(ChatJudge.parseLabels('["delivery"]', LABELS, 2))              // wrong count
        assertNull(ChatJudge.parseLabels('[1, 2]', LABELS, 2))                    // not labels
        assertEquals([3, 0], ChatJudge.parseLabels('Sure: ["Packaging","delivery"]', LABELS, 2))
    }
}
