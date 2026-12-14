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

import xolve.ai.SemanticBudgetExceeded
import xolve.ai.SemanticModel
import xolve.exec.CpuBackend
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static org.junit.jupiter.api.Assertions.*

/**
 * Semantic filters: a model's yes/no per row, asked only about the rows the cheap filters keep (the
 * planner puts them first even when the query lists them after), in batches, each distinct text
 * once, within a budget of calls.
 */
class SemanticFilterTest {
    @TempDir
    static Path dir
    static List<Map<String, Object>> reviews

    static final List<String> TEXTS = ['arrived late and damaged', 'great taste, will buy again', 'the courier lost it',
                                       'too sweet for me', 'delivery took three weeks', 'lovely packaging', 'never arrived',
                                       'cheaper elsewhere', 'box was crushed', 'my kids love it']

    /** says yes to texts about delivery, with a probability, and records what it was asked */
    static class DeliveryJudge implements SemanticModel {
        final List<List<String>> calls = []
        String getName() { 'delivery-judge' }

        List<Double> judge(String question, List<String> texts) {
            calls << new ArrayList<String>(texts)
            texts.collect { String t -> t =~ /late|courier|delivery|arrived|transit/ ? 0.92d : t.contains('box') ? 0.55d : 0.08d }
        }
    }

    @BeforeAll
    static void data() {
        reviews = (0..<5000).collect { int i ->
            [id: i, stars: (i * 7) % 5 + 1, text: i % 101 == 0 ? null : (Object) TEXTS[(i * 3) % TEXTS.size()]] as Map<String, Object>
        }
        JoinTest.write(dir.resolve('reviews.parquet'), 'message reviews { required int32 id; required int32 stars; optional binary text (UTF8); }', reviews)
    }

    static Query reviewsQ() { Query.parquet(dir.resolve('reviews.parquet')).batchSize(1024) }

    @Test
    void onlyWhatTheCheapFilterKeepsIsAskedInBatchesOnce() {
        def judge = new DeliveryJudge()
        // listed after the semantic filter: the planner runs it first anyway
        def r = reviewsQ().semanticFilter(column: 'text', model: judge, batch: 4, 'Is this review about a delivery problem?')
                .filter('stars <= 2').execute(new CpuBackend())
        def want = reviews.findAll { (int) it.stars <= 2 && it.text != null && it.text =~ /late|courier|delivery|arrived|transit|box/ }*.id
        assertEquals(want as Set, r.rows*.id as Set)
        // the model saw each distinct text of the low-starred reviews once, at most 4 to a call
        def asked = judge.calls.flatten()
        assertEquals(asked.size(), (asked as Set).size(), "asked twice: $asked")
        assertTrue(asked.size() <= TEXTS.size())
        assertTrue(judge.calls.every { it.size() <= 4 })
        def stats = r.profile.find { it.contains('SemanticFilter') }
        assertTrue(stats.contains("${asked.size()} judged in ${judge.calls.size()} call(s)"), stats)
        // and the filter ran below it, in a kernel
        def plan = r.profile.join('\n')
        assertTrue(plan.indexOf('SemanticFilter') < plan.indexOf('FilterProject[filter (stars <= 2)'), plan)
    }

    @Test
    void theThresholdDecidesTheMaybes() {
        def strict = reviewsQ().semanticFilter(column: 'text', model: new DeliveryJudge(), threshold: 0.6, 'delivery?').aggregate([], count()).execute(new CpuBackend())
        def lenient = reviewsQ().semanticFilter(column: 'text', model: new DeliveryJudge(), threshold: 0.5, 'delivery?').aggregate([], count()).execute(new CpuBackend())
        long boxes = reviews.count { it.text != null && it.text.contains('box') }
        assertEquals(boxes, ((Number) lenient.rows[0].count).longValue() - ((Number) strict.rows[0].count).longValue())
    }

    @Test
    void aQueryOverItsBudgetOfCallsIsRefusedBeforeTheCall() {
        def judge = new DeliveryJudge()
        def e = assertThrows(SemanticBudgetExceeded) {
            reviewsQ().semanticFilter(column: 'text', model: judge, batch: 2, maxCalls: 3, 'delivery?').execute(new CpuBackend())
        }
        assertEquals(3, judge.calls.size())
        assertTrue(e.message.contains('budget of 3 model call(s)'), e.message)
    }

    /** DeliveryJudge's answers, slowly, from several threads at once: records the most in flight */
    static class SlowJudge extends DeliveryJudge {
        final java.util.concurrent.atomic.AtomicInteger inFlight = new java.util.concurrent.atomic.AtomicInteger()
        volatile int most
        int getMaxParallel() { 8 }

        synchronized void record(List<String> texts) { calls << new ArrayList<String>(texts) }

        List<Double> judge(String question, List<String> texts) {
            int now = inFlight.incrementAndGet()
            synchronized (this) { most = Math.max(most, now) }
            Thread.sleep(50)
            record(texts)
            inFlight.decrementAndGet()
            texts.collect { String t -> t =~ /late|courier|delivery|arrived|transit/ ? 0.92d : t.contains('box') ? 0.55d : 0.08d }
        }
    }

    @Test
    void batchesGoInParallelAndGiveTheSameRows() {
        def serial = reviewsQ().semanticFilter(column: 'text', model: new DeliveryJudge(), batch: 1, 'delivery?')
                .filter('stars <= 2').execute(new CpuBackend())
        def judge = new SlowJudge()
        def r = reviewsQ().semanticFilter(column: 'text', model: judge, batch: 1, parallel: 4, 'delivery?')
                .filter('stars <= 2').execute(new CpuBackend())
        assertEquals(serial.rows*.id as Set, r.rows*.id as Set)
        assertTrue(judge.most > 1 && judge.most <= 4, "at most 4 at once, more than 1: ${judge.most}")
        assertTrue(r.profile.find { it.contains('judged') }.contains('up to 4 at once'), r.profile.join('\n'))
    }

    @Test
    void parallelIsCappedAtTheModelsMost() {
        def judge = new DeliveryJudge()          // a model that says nothing: one call at a time
        def r = reviewsQ().semanticFilter(column: 'text', model: judge, batch: 1, parallel: 8, 'delivery?').execute(new CpuBackend())
        assertFalse(r.profile.join('\n').contains('at once'), r.profile.join('\n'))
    }

    @Test
    void theBudgetIsExactWithCallsInParallel() {
        def judge = new SlowJudge()
        def e = assertThrows(SemanticBudgetExceeded) {
            reviewsQ().semanticFilter(column: 'text', model: judge, batch: 1, maxCalls: 5, parallel: 4, 'delivery?').execute(new CpuBackend())
        }
        assertEquals(5, judge.calls.size())
        assertTrue(e.message.contains('budget of 5 model call(s)'), e.message)
    }

    @Test
    void aProbabilityColumnCanBeReadAfterTheFilter() {
        def r = reviewsQ().semanticFilter(column: 'text', model: new DeliveryJudge(), probability: 'p', 'delivery?')
                .filter('stars <= 2')
                .filter('p >= 0.9')                   // reads the probability: stays after the model
                .execute(new CpuBackend())
        def want = reviews.findAll { (int) it.stars <= 2 && it.text != null && it.text =~ /late|courier|delivery|arrived|transit/ }*.id
        assertEquals(want as Set, r.rows*.id as Set)
        assertTrue(r.rows.every { Math.abs(((Number) it.p).doubleValue() - 0.92d) < 1e-6 })
        def plan = r.profile.join('\n')
        assertTrue(plan.indexOf('SemanticFilter') < plan.indexOf('FilterProject[filter (stars <= 2)'), plan)
        // and the maybes keep their probability
        def boxes = reviewsQ().semanticFilter(column: 'text', model: new DeliveryJudge(), probability: 'p', 'delivery?')
                .filter('p < 0.9').execute(new CpuBackend())
        assertTrue(boxes.rows.every { it.text.contains('box') && Math.abs(((Number) it.p).doubleValue() - 0.55d) < 1e-6 })
        assertFalse(boxes.rows.isEmpty())
    }
}
