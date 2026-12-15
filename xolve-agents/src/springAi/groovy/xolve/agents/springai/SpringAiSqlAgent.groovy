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
package xolve.agents.springai

import org.springframework.ai.chat.client.ChatClient
import org.springframework.ai.ollama.OllamaChatModel
import org.springframework.ai.ollama.api.OllamaApi
import org.springframework.ai.ollama.api.OllamaChatOptions
import org.springframework.ai.tool.annotation.Tool
import org.springframework.ai.tool.annotation.ToolParam
import xolve.agents.AgentRuns
import xolve.agents.SqlAgentBench

/**
 * The SQL agent on Spring AI: the model has one tool, run_sql, and Spring AI's tool calling runs the loop. The model decides
 * when to try again; Xolve's refusals, as run_sql's answers, say why.
 */
class SpringAiSqlAgent {

    /** run_sql for one question, counting what it ran */
    static class SqlTool {
        final SqlAgentBench bench
        final SqlAgentBench.Answer answer
        final int limit

        SqlTool(SqlAgentBench bench, SqlAgentBench.Answer answer, int limit) {
            this.bench = bench
            this.answer = answer
            this.limit = limit
        }

        @Tool(name = 'run_sql', description = 'Runs one SQL statement in Xolve and gives its first rows, or says why Xolve refused it')
        String runSql(@ToolParam(description = 'one SQL statement, without a semicolon') String sql) {
            bench.tool(answer, sql, limit)
        }
    }

    static void main(String[] argv) {
        AgentRuns.run('Spring AI', argv) { SqlAgentBench bench, Map<String, String> opts ->
            String model = opts.model
            def chat = OllamaChatModel.builder()
                    .ollamaApi(OllamaApi.builder().baseUrl(opts.url ?: 'http://localhost:11434').build())
                    .options(OllamaChatOptions.builder().model(model).temperature(0.0d).disableThinking().build()).build()
            def client = ChatClient.create(chat)
            int limit = (opts.limit ?: '8') as int
            return { SqlAgentBench.Question q, SqlAgentBench.Answer answer ->
                String reply = client.prompt().system(SqlAgentBench.PROMPT).user(q.question)
                        .tools(new SqlTool(bench, answer, limit)).call().content()
                SqlAgentBench.readReply(reply, answer)
            }
        }
    }
}
