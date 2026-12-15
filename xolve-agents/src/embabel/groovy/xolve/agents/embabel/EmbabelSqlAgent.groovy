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
package xolve.agents.embabel

import com.embabel.agent.api.annotation.AchievesGoal
import com.embabel.agent.api.annotation.Action
import com.embabel.agent.api.annotation.Agent
import com.embabel.agent.api.annotation.State
import com.embabel.agent.api.common.Ai
import com.embabel.agent.api.invocation.AgentInvocation
import com.embabel.agent.core.AgentPlatform
import com.embabel.common.ai.model.LlmOptions
import org.springframework.boot.SpringApplication
import org.springframework.boot.autoconfigure.SpringBootApplication
import xolve.agents.AgentRuns
import xolve.agents.SqlAgentBench

/**
 * The SQL agent on Embabel: typed states. In Drafting the model proposes a Step; in Checking, Xolve runs it, with no model,
 * and the result says where to go: back to Drafting with Xolve's reason, or to Done. An answer can only be SQL that Xolve
 * accepted, because only Checking makes a Done with SQL, and only from a query Xolve ran.
 */
@Agent(description = 'Answers a question about the sales table with SQL that Xolve has run')
class EmbabelSqlAgent {

    /** a question to answer, and where its answer goes; a class, not a record, as it changes as the agent goes */
    static class Ask {
        final SqlAgentBench bench
        final String question
        final SqlAgentBench.Answer answer
        final int limit
        final String model

        Ask(SqlAgentBench bench, String question, SqlAgentBench.Answer answer, int limit, String model) {
            this.bench = bench
            this.question = question
            this.answer = answer
            this.limit = limit
            this.model = model
        }
    }

    /** the model's next step: run some SQL, answer with it, or say Xolve can't */
    static record Step(String kind, String sql, String reason) {}

    /** what the agent gives back */
    static record SqlAnswer(String sql, String cannot) {}

    @State
    static sealed interface Stage permits Drafting, Checking, Done {}

    /** the model proposes the next step, from the question and what Xolve said so far */
    static record Drafting(Ask ask) implements Stage {
        @Action(clearBlackboard = true)
        Checking draft(Ai ai) {
            // no withoutThinking(): Embabel 1.5.5's Ollama converter then leaves `think` out, and qwen3 thinks; with no
            // thinking option at all it sends think=false
            def step = ai.withLlm(LlmOptions.withModel(ask.model).withTemperature(0.0d)
                    .withMaxTokens(600).withTimeout(java.time.Duration.ofSeconds(90)))
                    .createObject(SqlAgentBench.stepPrompt(ask.question, ask.answer), Step)
            new Checking(ask, step)
        }
    }

    /** Xolve runs the step, with no model: back to Drafting with what it said, or Done */
    static record Checking(Ask ask, Step step) implements Stage {
        @Action(clearBlackboard = true)
        Stage check() {
            def a = ask.answer
            String kind = step.kind()?.toLowerCase()?.trim()
            if (kind == 'cannot') return new Done(null, step.reason() ?: 'no reason given')
            if (!step.sql()?.trim()) return ++a.steps >= 2 * ask.limit ? new Done(null, 'no SQL, and no steps left') : new Drafting(ask)
            int before = a.trail.size()
            ask.bench.tool(a, step.sql(), ask.limit)
            def ran = a.trail.size() > before ? a.trail.last() : null
            if (kind == 'final' && ran?.ok) return new Done((String) ran.sql, null)
            if (a.attempts >= ask.limit || a.steps >= 2 * ask.limit) return new Done(null, "no answer in $ask.limit queries")
            new Drafting(ask)
        }
    }

    static record Done(String sql, String cannot) implements Stage {
        @AchievesGoal(description = 'The question is answered with SQL that Xolve accepted, or Xolve cannot answer it')
        @Action
        SqlAnswer answer() { new SqlAnswer(sql, cannot) }
    }

    @Action
    Drafting start(Ask ask) { new Drafting(ask) }

    @SpringBootApplication
    static class App {}

    static void main(String[] argv) {
        def opts = AgentRuns.options(argv)
        System.setProperty('embabel.models.default-llm', opts.model)
        def context = SpringApplication.run(App, (opts.url ? ["--spring.ai.ollama.base-url=${opts.url}".toString(), "--embabel.agent.platform.models.ollama.base-url=${opts.url}".toString()] : []) as String[])
        def platform = context.getBean(AgentPlatform)
        AgentRuns.run('Embabel', argv) { SqlAgentBench bench, Map<String, String> o ->
            int limit = (o.limit ?: '8') as int
            return { SqlAgentBench.Question q, SqlAgentBench.Answer answer ->
                def options = new com.embabel.agent.core.ProcessOptions()
                if (o.verbose) options = options.withVerbosity(new com.embabel.agent.core.Verbosity().showPrompts().showLlmResponses())
                SqlAnswer result = AgentInvocation.builder(platform).options(options).build(SqlAnswer)
                        .invoke(new Ask(bench, q.question, answer, limit, o.model))
                answer.sql = result.sql()
                answer.cannot = result.cannot()
            }
        }
    }
}
