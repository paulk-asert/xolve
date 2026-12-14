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
package xolve.sql

import xolve.ai.SemanticBudgetExceeded
import xolve.ai.SemanticClassifier
import xolve.ai.SemanticModel
import xolve.exec.CpuBackend
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.*

/**
 * AI_FILTER and AI_CLASSIFY: SQL's way to Xolve's semantic steps. Each query's answer is checked
 * against the same keyword models applied to the rows by hand, and what the models were asked
 * against what the cheap conditions keep.
 */
class AiFunctionsTest {
    @TempDir
    static Path dir
    static List<Map<String, Object>> reviews

    static final List<String> TEXTS = ['arrived late and damaged', 'great taste, will buy again', 'the courier lost it',
                                       'too sweet for me', 'delivery took three weeks', 'lovely packaging', 'never arrived',
                                       'cheaper elsewhere', 'box was crushed', 'my kids love it']
    static final List<String> LABELS = ['delivery', 'taste', 'price', 'packaging']

    static boolean aboutDelivery(String t) { t =~ /late|courier|delivery|arrived/ }

    static String label(String t) {
        aboutDelivery(t) ? 'delivery' : t =~ /taste|sweet/ ? 'taste' : t.contains('cheaper') ? 'price' : t =~ /box|packaging/ ? 'packaging' : null
    }

    /** yes about delivery, a label by keyword; records each batch it was asked */
    static class Keywords implements SemanticModel, SemanticClassifier {
        final String name
        final List<List<String>> asked = Collections.synchronizedList([])
        Keywords(String name = 'keywords') { this.name = name }
        String getName() { name }

        List<Double> judge(String question, List<String> texts) {
            asked << new ArrayList<String>(texts)
            texts.collect { aboutDelivery(it) ? 0.9d : 0.1d }
        }

        List<List<Double>> classify(String question, List<String> labels, List<String> descriptions, List<String> texts) {
            asked << new ArrayList<String>(texts)
            texts.collect { String t -> String l = label(t); l == null ? null : labels.collect { it == l ? 1d : 0d } }
        }
    }

    /** a judge only, saying yes to everything */
    static class YesMan implements SemanticModel {
        String getName() { 'yes-man' }
        List<Double> judge(String question, List<String> texts) { texts.collect { 1d } }
    }

    @BeforeAll
    static void data() {
        reviews = (0..<3000).collect { int i ->
            [id: i, stars: (i * 7) % 5 + 1, text: i % 97 == 0 ? null : (Object) TEXTS[(i * 3) % TEXTS.size()]] as Map<String, Object>
        }
        XolveSqlTest.write(dir.resolve('reviews.parquet'), 'message reviews { required int32 id; required int32 stars; optional binary text (UTF8); }', reviews)
    }

    static XolveSql sql(Keywords model) {
        new XolveSql().table('reviews', dir.resolve('reviews.parquet')).model('keywords', model)
    }

    @Test
    void aiFilterRunsAfterTheCheapConditions() {
        def model = new Keywords()
        def r = sql(model).execute("SELECT id FROM reviews WHERE AI_FILTER(text, 'Is this about delivery?') AND stars <= 2", new CpuBackend())
        def want = reviews.findAll { (int) it.stars <= 2 && it.text != null && aboutDelivery((String) it.text) }*.id
        assertEquals(want as Set, r.rows.collect { it[0] } as Set)
        // only the low-starred reviews' texts were asked about, each once
        def low = reviews.findAll { (int) it.stars <= 2 && it.text != null }*.text as Set
        def asked = model.asked.flatten()
        assertEquals(asked.size(), (asked as Set).size())
        assertTrue(low.containsAll(asked))
        def profile = r.profile.join('\n')
        assertTrue(profile.indexOf('SemanticFilter') < profile.indexOf('FilterProject[filter'), profile)
        assertTrue(r.plan.explain().contains("AI_FILTER on text by keywords: 'Is this about delivery?'"), r.plan.explain())
    }

    @Test
    void aiClassifyInSelectAndGroupBy() {
        def r = sql(new Keywords()).execute("""SELECT AI_CLASSIFY(text, ARRAY['delivery', 'taste', 'price', 'packaging'], 'What is it about?') AS topic,
                COUNT(*) AS n FROM reviews WHERE stars <= 3 GROUP BY AI_CLASSIFY(text, ARRAY['delivery', 'taste', 'price', 'packaging'], 'What is it about?')""",
                new CpuBackend())
        def want = reviews.findAll { (int) it.stars <= 3 }.countBy { it.text == null ? null : label((String) it.text) }
        assertEquals(want, r.rows.collectEntries { [(it[0]): ((Number) it[1]).intValue()] })
    }

    @Test
    void aiClassifyInWhere() {
        def model = new Keywords()
        def r = sql(model).execute("SELECT id, text FROM reviews WHERE AI_CLASSIFY(text, ARRAY['delivery', 'taste', 'price', 'packaging']) = 'taste' AND id < 500",
                new CpuBackend())
        def want = reviews.findAll { (int) it.id < 500 && it.text != null && label((String) it.text) == 'taste' }*.id
        assertEquals(want, r.rows.collect { it[0] })
        assertTrue(model.asked.flatten().size() <= TEXTS.size())
    }

    @Test
    void bothTogetherWithANamedModel() {
        def other = new Keywords('other')
        def x = sql(new Keywords()).model('other', other)
        def r = x.execute("""SELECT id, AI_CLASSIFY(text, ARRAY['delivery', 'taste', 'price', 'packaging'], 'About?', 'other') AS topic
                FROM reviews WHERE stars = 1 AND AI_FILTER(text, 'Is this about delivery?', 'other')""", new CpuBackend())
        def want = reviews.findAll { (int) it.stars == 1 && it.text != null && aboutDelivery((String) it.text) }
        assertEquals(want*.id as Set, r.rows.collect { it[0] } as Set)
        assertTrue(r.rows.every { it[1] == 'delivery' })
        assertFalse(other.asked.isEmpty())
    }

    @Test
    void optionsReachTheSteps() {
        def e = assertThrows(SemanticBudgetExceeded) {
            sql(new Keywords()).ai(batch: 1, maxCalls: 2).execute("SELECT id FROM reviews WHERE AI_FILTER(text, 'delivery?')", new CpuBackend())
        }
        assertTrue(e.message.contains('budget of 2 model call(s)'), e.message)
        assertThrows(IllegalArgumentException) { sql(new Keywords()).ai(budget: 3) }
    }

    @Test
    void whatCantBeDoneIsRefusedWithTheReason() {
        def x = sql(new Keywords()).model('yes', new YesMan())
        [
            "SELECT id FROM reviews WHERE stars = 1 OR AI_FILTER(text, 'delivery?')": 'AI_FILTER only as a condition of its own',
            "SELECT id FROM reviews WHERE NOT AI_FILTER(text, 'delivery?')": 'AI_FILTER only as a condition of its own',
            "SELECT id, AI_FILTER(text, 'delivery?') AS d FROM reviews": 'AI_FILTER only as a condition of its own',
            "SELECT id FROM reviews WHERE AI_FILTER(text, 'delivery?', 'nobody')": "no model 'nobody'",
            "SELECT id FROM reviews WHERE AI_CLASSIFY(text, ARRAY['a', 'b'], 'q', 'yes') = 'a'": 'is not a SemanticClassifier',
            "SELECT id FROM reviews WHERE AI_FILTER('a text', 'delivery?')": 'must be a string column',
            "SELECT id FROM reviews WHERE AI_CLASSIFY(text, ARRAY['a', 'a']) = 'a'": 'two or more distinct labels',
            "SELECT stars, COUNT(*) AS n FROM reviews GROUP BY stars HAVING AI_FILTER(CAST(stars AS VARCHAR), 'odd?')": 'after a GROUP BY',
        ].each { String q, String reason ->
            def e = assertThrows(RexToXolve.Refused, { x.plan(q) }, q)
            assertTrue(e.message.contains(reason), "$q: ${e.message}")
        }
        def none = assertThrows(RexToXolve.Refused) {
            new XolveSql().table('reviews', dir.resolve('reviews.parquet')).plan("SELECT id FROM reviews WHERE AI_FILTER(text, 'q')")
        }
        assertTrue(none.message.contains('no model'), none.message)
    }
}
