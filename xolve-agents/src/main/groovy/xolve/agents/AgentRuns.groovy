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

import groovy.json.JsonOutput

import java.nio.file.Files
import java.nio.file.Path

/**
 * What every framework's main does: the options ({@code model=qwen3:8b runs=1 only=q1,q7 limit=8}), the bench over
 * build/agents, each question asked of the agent once a run, a report per run, and the trails in build/agents.
 */
class AgentRuns {
    static Map<String, String> options(String[] argv) {
        Map<String, String> opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        opts.putIfAbsent('model', 'qwen3:8b')
        opts
    }

    /** the questions this run asks */
    static List<SqlAgentBench.Question> questions(Map<String, String> opts) {
        def only = opts.only?.tokenize(',')
        SqlAgentBench.QUESTIONS.findAll { only == null || it.id in only }
    }

    /**
     * Asks the agent the questions, as often as runs says, and reports. The setup closure makes the agent: given a question
     * and its answer to fill in (sql or cannot; attempts, refusals and trail as it goes), it answers.
     */
    static void run(String framework, String[] argv, Closure<Closure> setup) {
        def opts = options(argv)
        Path dir = Path.of('build/agents').toAbsolutePath()
        Files.createDirectories(dir)
        def bench = new SqlAgentBench(dir)
        Closure agent = setup(bench, opts)
        int runs = (opts.runs ?: '1') as int
        List<String> reports = []
        int status = 0
        try {
            (1..runs).each { int run ->
                def answers = questions(opts).collect { SqlAgentBench.Question q ->
                    def answer = new SqlAgentBench.Answer(id: q.id)
                    long t = System.nanoTime()
                    try {
                        agent(q, answer)
                    } catch (Throwable e) {
                        answer.sql = null
                        answer.failed = true
                        answer.cannot = "the agent failed: ${e.toString().readLines()[0].take(200)}"
                    }
                    // the agent's own time where it measured it (Burr's, without Python's start)
                    if (answer.millis == 0) answer.millis = (System.nanoTime() - t).intdiv(1_000_000L)
                    def s = bench.score(answer)
                    println "  $q.id ${s.correct ? 'right' : 'WRONG'} in ${answer.attempts} queries (${answer.refusals} refused), ${answer.millis} ms: ${answer.sql ?: answer.cannot}"
                    answer
                }
                String report = bench.report("$framework, ${opts.model}, run $run", answers)
                reports << report
                println "\n$report\n"
                String name = framework.toLowerCase().replaceAll(/[^a-z]+/, '-')
                Files.writeString(dir.resolve("${name}-run${run}.json"), JsonOutput.prettyPrint(JsonOutput.toJson(answers.collect { a ->
                    [id: a.id, sql: a.sql, cannot: a.cannot, attempts: a.attempts, refusals: a.refusals, millis: a.millis, correct: bench.score(a).correct, trail: a.trail]
                })))
            }
        } catch (Throwable e) {
            e.printStackTrace()
            status = 1
        }
        System.exit(status)
    }
}
