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
package xolve.agents

import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test

import java.nio.file.Files

/** The bench the agents are scored by, without a model: its references, its refusals and its scoring */
class SqlAgentBenchTest {
    static SqlAgentBench bench

    @BeforeAll
    static void setUp() {
        bench = new SqlAgentBench(Files.createTempDirectory('xolve-agents'))
    }

    static SqlAgentBench.Answer answer(String id, String sql) { new SqlAgentBench.Answer(id: id, sql: sql) }

    @Test
    void theReferencesScoreRight() {
        SqlAgentBench.QUESTIONS.each { q ->
            if (q.reference == null) {
                assert bench.score(new SqlAgentBench.Answer(id: q.id, cannot: 'no median')).correct
            } else if (q.first == null) {
                assert bench.score(answer(q.id, q.reference)).correct, q.id
            }
        }
    }

    @Test
    void theQuestionsThatNeedAnotherWayAreRefused() {
        // what a first attempt is likely to be, and Xolve's reason
        def median = bench.run('SELECT category, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY price) FROM sales GROUP BY category')
        assert !median.ok && median.refusal.contains('PERCENTILE_CONT')
        def subquery = bench.run('SELECT region, COUNT(*) AS n FROM sales WHERE price > (SELECT AVG(price) FROM sales) GROUP BY region')
        assert !subquery.ok && subquery.refusal.contains('join without an equality')
        def nested = bench.run('WITH t AS (SELECT region, COUNT(*) AS n FROM sales GROUP BY region) SELECT MAX(n) FROM t')
        assert !nested.ok && nested.refusal.contains('aggregate over an aggregate')
        def unknown = bench.run('SELECT MEDIAN(price) FROM sales')
        assert !unknown.ok && unknown.refusal.startsWith('No match found for function signature MEDIAN')
        // and the two steps an agent can take instead of the subquery
        def average = bench.run('SELECT AVG(price) FROM sales')
        assert average.ok
        String twoSteps = "SELECT region, COUNT(*) AS n FROM sales WHERE price > ${average.rows[0][0]} GROUP BY region"
        assert bench.score(answer('q7', twoSteps)).correct
    }

    @Test
    void wrongAnswersScoreWrong() {
        assert !bench.score(answer('q1', 'SELECT region, COUNT(*) FROM sales WHERE price > 1.5 GROUP BY region')).correct
        // in the wrong order where the question asks for one
        assert !bench.score(answer('q3', 'SELECT category, COUNT(*) AS n FROM sales WHERE price > 100 GROUP BY category ORDER BY n LIMIT 3')).correct
        // refused, or no answer where there is one, or one where there is none
        assert !bench.score(answer('q6', 'WITH t AS (SELECT region, COUNT(*) AS n FROM sales GROUP BY region) SELECT MAX(n) FROM t')).correct
        assert !bench.score(new SqlAgentBench.Answer(id: 'q1', cannot: 'no idea')).correct
        assert !bench.score(answer('q8', 'SELECT category, AVG(price) FROM sales GROUP BY category')).correct
        // running out of queries isn't saying Xolve can't
        assert !bench.score(new SqlAgentBench.Answer(id: 'q8', cannot: 'no answer in 8 queries')).correct
    }

    @Test
    void extraColumnsAndOtherNamesAreFine() {
        assert bench.score(answer('q6', 'SELECT region, COUNT(*) AS orders FROM sales GROUP BY region ORDER BY orders DESC LIMIT 1')).correct
        assert bench.score(answer('q2', 'SELECT category AS c, SUM(qty * price) FROM sales GROUP BY category ORDER BY 2 DESC;')).correct
    }

    @Test
    void readingReplies() {
        def a = new SqlAgentBench.Answer(id: 'q1')
        SqlAgentBench.readReply('The counts are below.\nFINAL SQL: SELECT region, COUNT(*) FROM sales GROUP BY region;', a)
        assert a.sql == 'SELECT region, COUNT(*) FROM sales GROUP BY region'
        def b = new SqlAgentBench.Answer(id: 'q1')
        SqlAgentBench.readReply('FINAL SQL:\n```sql\nSELECT region,\n  COUNT(*) FROM sales\nGROUP BY region\n```\nDone.', b)
        assert b.sql == 'SELECT region, COUNT(*) FROM sales GROUP BY region'
        def c = new SqlAgentBench.Answer(id: 'q8')
        SqlAgentBench.readReply('CANNOT: Xolve has no median.', c)
        assert c.sql == null && c.cannot == 'Xolve has no median.'
    }

    @Test
    void theToolCountsAndStopsRepeats() {
        def a = new SqlAgentBench.Answer(id: 'q8')
        String median = 'SELECT category, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY price) FROM sales GROUP BY category'
        assert bench.tool(a, median, 3).startsWith('REFUSED by Xolve: aggregate PERCENTILE_CONT')
        assert bench.tool(a, median + ';', 3).startsWith('You ran this exact query before: refused: aggregate PERCENTILE_CONT')
        assert bench.tool(a, 'SELECT AVG(price) FROM sales', 3).startsWith('1 row(s)')
        assert bench.tool(a, 'SELECT  AVG(price)  FROM sales', 3).contains('use its rows')
        assert a.attempts == 2 && a.refusals == 1 && a.trail*.ok == [false, false, true, true] && a.trail*.repeat == [null, true, null, true]
        bench.tool(a, 'SELECT MIN(price) FROM sales', 3)
        assert bench.tool(a, 'SELECT MAX(price) FROM sales', 3).startsWith('You have run 3 queries')
        assert a.attempts == 3
    }

    @Test
    void thePromptsHaveNoLicenceHeader() {
        assert SqlAgentBench.PROMPT.startsWith('You answer questions') && !SqlAgentBench.PROMPT.contains('License')
        assert SqlAgentBench.STEPS.startsWith("Here you don't call run_sql")
    }

    @Test
    void whatTheModelSees() {
        String text = SqlAgentBench.forModel(bench.run('SELECT region, COUNT(*) AS n FROM sales GROUP BY region ORDER BY region'))
        assert text.readLines()[0] == '8 row(s). Columns: region, n'
        assert text.readLines()[1].startsWith('0 | ')
        assert SqlAgentBench.forModel(bench.run('SELECT MEDIAN(price) FROM sales')).startsWith('REFUSED by Xolve: No match found')
    }
}
