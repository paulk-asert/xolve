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

import groovy.json.JsonSlurper
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.XolveSql

import java.nio.file.Files
import java.nio.file.Path

/**
 * The same task for agents of any framework: a question about the sales table in, SQL out, checked with Xolve, which runs
 * it or refuses it and says why, so the agent can write it another way. The questions, the prompt and the tool are shared;
 * an agent is scored by running its final SQL here and comparing the rows with the reference's.
 */
class SqlAgentBench {
    /** a question; a null reference: Xolve can't answer it, and the agent should say so */
    static class Question {
        String id, question, reference, first
        boolean ordered

        String toString() { "$id: $question" }
    }

    /** what an agent made of a question */
    static class Answer {
        String id
        /** its final SQL, or null if it said it couldn't answer */
        String sql
        String cannot
        int attempts, refusals
        /** whether the agent failed (threw), which is never right */
        boolean failed
        /** run_sql's calls, repeats included */
        int steps
        long millis
        /** what it ran, and what came back, in order */
        List<Map<String, Object>> trail = []
    }

    static final List<Question> QUESTIONS = new JsonSlurper().parse(SqlAgentBench.getResource('/sql-agent/questions.json'))
            .collect { Map m -> new Question(m) }
    static final String PROMPT = text('prompt.md')
    /** what steps are, for agents that take them */
    static final String STEPS = text('steps.md')

    /** a prompt file, without its licence header (an HTML comment), which the model has no use for */
    static String text(String name) {
        SqlAgentBench.getResource("/sql-agent/$name").text.replaceFirst(/(?s)^<!--.*?-->\s*/, '')
    }

    final Path dir
    final XolveSql sql
    /** each question's reference rows (null: none) */
    private final Map<String, List<List<Object>>> references = [:]

    /** the sales table: 200,000 orders in 2 files, always the same ones */
    SqlAgentBench(Path dir) {
        this.dir = dir
        Path table = dir.resolve('sales')
        if (!Files.exists(table)) SalesData.write(table, 100_000, 2, 42L)
        sql = new XolveSql().table('sales', table)
        QUESTIONS.each { Question q ->
            if (q.reference == null) return
            String reference = q.reference
            if (q.first) reference = reference.replace('{0}', sql.execute(q.first, new CpuBackend()).rows[0][0].toString())
            references[q.id] = sql.execute(reference, new CpuBackend()).rows
        }
    }

    Question question(String id) { QUESTIONS.find { it.id == id } }

    /** a query run by Xolve: [ok: true, columns, rows (the first 20), rowCount], or [ok: false, refusal] */
    Map<String, Object> run(String query) {
        String q = query?.trim()?.replaceAll(/;\s*$/, '')
        try {
            def r = sql.execute(q, new CpuBackend())
            [ok: true, columns: r.columns, rows: r.rows.take(20), rowCount: r.rows.size()]
        } catch (Throwable t) {
            [ok: false, refusal: refusalOf(t)]
        }
    }

    /**
     * run_sql, as every framework's agent has it: runs the query and says what came back, counting into the answer; a query
     * run before gets its answer again with a reminder, and after limit queries the agent is told to answer
     */
    String tool(Answer answer, String query, int limit) {
        String q = query?.trim()?.replaceAll(/;\s*$/, '')?.replaceAll(/\s+/, ' ')
        answer.steps++
        def before = answer.trail.find { it.sql == q && !it.repeat }
        if (before != null) {
            // said, and kept in the trail, so that an agent whose prompt is its trail sees it, and doesn't ask again
            String said = "You ran this exact query before: ${before.result}. Don't run it again: " +
                    (before.ok ? 'use its rows, or give your answer.' : 'write it another way, as the reason says, or say Xolve cannot.')
            answer.trail << [sql: q, ok: before.ok, result: before.result, said: said, repeat: true]
            return said
        }
        if (answer.attempts >= limit) return "You have run $limit queries: give your FINAL SQL or CANNOT now."
        answer.attempts++
        def result = run(q)
        if (!result.ok) answer.refusals++
        String said = forModel(result)
        answer.trail << [sql: q, ok: result.ok, result: result.ok ? "${result.rowCount} row(s)" : "refused: $result.refusal", said: said]
        said
    }

    /**
     * For agents that take steps instead of calling a tool (Embabel's states, Burr's actions): the prompt, with the question
     * and what the agent has run so far, asking for its next step
     */
    static String stepPrompt(String question, Answer answer) {
        def lines = [PROMPT, STEPS, "Question: $question"]
        if (answer.trail) {
            lines << 'What you have run so far, and what Xolve said:'
            answer.trail.eachWithIndex { Map t, int i -> lines << "${i + 1}. $t.sql\n${t.said.readLines().collect { '   ' + it }.join('\n')}" }
        }
        lines.join('\n\n')
    }

    /** what an agent that takes steps says when it stops for want of queries: not the same as saying Xolve can't */
    static final String OUT_OF_QUERIES = 'no answer in'

    static boolean ranOut(Answer answer) { answer.cannot?.startsWith(OUT_OF_QUERIES) || answer.cannot?.startsWith('no SQL, and no steps left') }

    /** the first line of why Xolve refused, without the class names a model has no use for */
    static String refusalOf(Throwable t) {
        def cause = t
        while (cause.cause != null && cause.cause != cause && !(cause instanceof xolve.sql.RexToXolve.Refused)) cause = cause.cause
        String m = (cause.message ?: cause.toString()).readLines()[0]
        m.replaceAll(/^[a-z]+(\.[a-zA-Z$]+)+: /, '').replaceAll(/From line \d+, column \d+ to line \d+, column \d+: /, '')
    }

    /** what run_sql tells the model */
    static String forModel(Map<String, Object> result) {
        if (!result.ok) return "REFUSED by Xolve: ${result.refusal}"
        def cols = (List<String>) result.columns
        def lines = ["${result.rowCount} row(s). Columns: ${cols.join(', ')}"]
        ((List<List<Object>>) result.rows).each { List row -> lines << row.collect { v -> v instanceof Double || v instanceof Float ? String.format('%.6g', v) : String.valueOf(v) }.join(' | ') }
        if ((int) result.rowCount > 20) lines << '...'
        lines.join('\n')
    }

    // ---- scoring

    /** whether the answer is right: its SQL's rows are the reference's, or it rightly said it couldn't */
    Map<String, Object> score(Answer answer) {
        def q = question(answer.id)
        if (answer.failed) return [correct: false, detail: answer.cannot]
        if (answer.sql == null && ranOut(answer)) return [correct: false, detail: answer.cannot]
        if (q.reference == null) return [correct: answer.sql == null, detail: answer.sql == null ? 'said it could not' : "answered with $answer.sql"]
        if (answer.sql == null) return [correct: false, detail: "said it could not: ${answer.cannot}"]
        def got = run(answer.sql)
        if (!got.ok) return [correct: false, detail: "its final SQL is refused: ${got.refusal}"]
        def all = sql.execute(answer.sql.trim().replaceAll(/;\s*$/, ''), new CpuBackend()).rows
        def want = references[q.id]
        boolean same = matches(want, all, q.ordered)
        [correct: same, detail: same ? 'the rows are right' : "rows ${all.take(3)}... where ${want.take(3)}..."]
    }

    /**
     * The rows answer the reference's: as many, and each reference row's values among one answer row's (in any order, more
     * columns allowed), counts exactly and other numbers to one part in 10^4; in order where the question asks for an order.
     */
    static boolean matches(List<List<Object>> want, List<List<Object>> got, boolean ordered) {
        if (want.size() != got.size()) return false
        if (ordered) return (0..<want.size()).every { contains(got[it], want[it]) }
        def left = new ArrayList<List<Object>>(got)
        want.every { List w ->
            def hit = left.find { contains(it, w) }
            hit != null && left.remove(hit)
        }
    }

    private static boolean contains(List<Object> row, List<Object> values) {
        def left = new ArrayList<Object>(row)
        values.every { Object v ->
            def hit = left.find { same(it, v) }
            hit != null && left.remove((Object) hit)
        }
    }

    static boolean same(Object a, Object b) {
        if (whole(a) && whole(b)) return ((Number) a).longValue() == ((Number) b).longValue()
        if (a instanceof Number && b instanceof Number) {
            double x = ((Number) a).doubleValue(), y = ((Number) b).doubleValue()
            return x == y || Math.abs(x - y) <= 1e-4 * Math.max(Math.abs(x), Math.abs(y))
        }
        String.valueOf(a) == String.valueOf(b)
    }

    private static boolean whole(Object v) { v instanceof Integer || v instanceof Long || v instanceof Short || v instanceof Byte }

    /** the final SQL in a model's reply ({@code FINAL SQL: ...}), or its {@code CANNOT:}, into an answer */
    static void readReply(String reply, Answer answer) {
        String text = reply ?: ''
        def fin = text =~ /(?is)FINAL SQL:\s*(?:```(?:sql)?\s*)?(.+?)(?:```|$)/
        if (fin.find()) {
            answer.sql = fin.group(1).trim().replaceAll(/\s+/, ' ').replaceAll(/;\s*$/, '')
            return
        }
        def cannot = text =~ /(?is)CANNOT:\s*(.+)/
        answer.cannot = cannot.find() ? cannot.group(1).trim() : "no FINAL SQL in: ${text.take(200)}"
    }

    // ---- the report

    /** a table of how a framework did */
    String report(String framework, List<Answer> answers) {
        int right = 0
        def lines = [String.format('%-4s %-8s %8s %8s %8s  %s', 'q', 'right', 'tries', 'refused', 'seconds', 'why')]
        answers.each { Answer a ->
            def s = score(a)
            if (s.correct) right++
            lines << String.format('%-4s %-8s %8d %8d %8.1f  %s', a.id, s.correct ? 'yes' : 'no', a.attempts, a.refusals, a.millis / 1000d, String.valueOf(s.detail).take(110))
        }
        "$framework: $right of ${answers.size()} right, ${answers.sum { it.attempts }} queries run, ${answers.sum { it.refusals }} refused, " +
                "${String.format('%.0f', answers.sum { it.millis } / 1000d)} s\n" + lines.join('\n')
    }
}
