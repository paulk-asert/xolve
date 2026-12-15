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
package xolve.agents.burr

import groovy.json.JsonSlurper
import xolve.agents.AgentRuns
import xolve.agents.SqlAgentBench
import xolve.flight.XolveFlightServer

import java.nio.file.Files
import java.nio.file.Path

/**
 * The SQL agent on Apache Burr, which is Python: Xolve serves the sales table over Arrow Flight, and each question runs
 * python/burr_sql_agent.py, a Burr state machine whose check action asks Xolve. Its answer comes back as JSON and is scored
 * here, as the other frameworks' are. Burr's tracker writes each run's steps to build/agents/burr, for Burr's UI.
 */
class BurrSqlAgent {
    static void main(String[] argv) {
        String python = System.getProperty('xolve.python')
        AgentRuns.run('Apache Burr', argv) { SqlAgentBench bench, Map<String, String> opts ->
            def server = XolveFlightServer.start(0, [sales: bench.dir.resolve('sales').toString()], 'cpu')
            Runtime.runtime.addShutdownHook(new Thread({ server.close() }))
            Path resources = Files.createDirectories(bench.dir.resolve('burr-prompts'))
            ['prompt.md', 'steps.md'].each { Files.writeString(resources.resolve(it), SqlAgentBench.text(it)) }
            Path tracking = Files.createDirectories(bench.dir.resolve('burr'))
            String limit = opts.limit ?: '8'
            return { SqlAgentBench.Question q, SqlAgentBench.Answer answer ->
                def command = [python, '-I', 'xolve-agents/python/burr_sql_agent.py', server.location.uri.toString(),
                               resources.toString(), tracking.toString(), opts.model, limit, q.id, q.question]
                def proc = new ProcessBuilder(command).redirectErrorStream(true).start()
                def lines = proc.inputStream.readLines()
                int code = proc.waitFor()
                String last = lines.reverse().find { it.startsWith('{') }
                if (code != 0 || last == null) {
                    Path log = bench.dir.resolve("burr-${q.id}.log")
                    Files.write(log, lines)
                    throw new IllegalStateException("burr_sql_agent.py exited with $code (its output is in $log): ${lines ? lines.last() : ''}")
                }
                Map got = (Map) new JsonSlurper().parseText(last)
                answer.sql = got.sql
                answer.cannot = got.cannot
                answer.attempts = got.attempts as int
                answer.refusals = got.refusals as int
                answer.millis = got.millis as long
                answer.trail = (List<Map<String, Object>>) got.trail
            }
        }
    }
}
