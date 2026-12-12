package org.apache.xolve.agent

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import io.modelcontextprotocol.client.McpSyncClient
import io.modelcontextprotocol.spec.McpSchema
import org.beehive.jitllm.api.*
import java.nio.file.Path

/**
 * Whether a local model asks for the metric the organization has defined, or works out its own. The
 * same questions twice: with Xolve's SQL tools alone, and with an Apache Ossie model on the server too. The
 * model sees the MCP server's own instructions and tool descriptions, and nothing else.
 * Args: chat=GGUF mcp=launcher sales=dir model=ossie.yaml.
 */
class MetricAgentDemo {
    static final List<String> QUESTIONS = [
        'Which three regions had the most revenue from books?',
        'What was our turnover on garden and music products together?',
        'What is the average basket in region 3?',
        'What is the median price in each region?',
        'How many sales of toys have no review?',
    ]

    static void main(String[] args) {
        Map<String, String> opts = args.collectEntries { it.split('=', 2) as List }
        def chat = (TextGenerationModel) LocalModels.load(Path.of(opts.chat), ModelOptions.builder().contextLength(8192).build())
        try {
            [['SQL tools alone', []], ['with the Ossie model', ["model=$opts.model".toString()]]].each { String what, List<String> more ->
                println "\n######## $what"
                def xolve = AgentLoopDemo.mcp(opts.mcp, ["sales=$opts.sales".toString()] + more)
                try {
                    QUESTIONS.each { ask(chat, xolve, it) }
                } finally {
                    xolve.closeGracefully()
                }
            }
        } finally {
            chat.close()
        }
    }

    static void ask(TextGenerationModel chat, McpSyncClient xolve, String question) {
        println "\n=== $question"
        def tools = xolve.listTools().tools().collect { new ToolSpec(it.name(), it.description(), JsonOutput.toJson(it.inputSchema())) }
        List<ChatMessage> messages = [ChatMessage.of(ChatRole.SYSTEM, 'Answer questions about the business with the tools. Give the numbers.\n' + xolve.serverInstructions),
                                      ChatMessage.of(ChatRole.USER, question)]
        for (int turn = 0; turn < 8; turn++) {
            def session = chat.newSession(SessionOptions.builder().thinkingMode(ThinkingMode.DISABLED).build())
            def r = session.generate(GenerationRequest.builder().messages(messages).tools(tools).maxNewTokens(400).temperature(0f).build())
            session.close()
            def calls = r.toolCalls() ?: []
            if (!calls) {
                println "--- ${r.text().trim()}"
                return
            }
            messages << new ChatMessage(ChatRole.ASSISTANT, calls.collect { (ChatContent) it })
            calls.each { ChatContent.ToolCall call ->
                Map given = call.argumentsJson() ? (Map) new JsonSlurper().parseText(call.argumentsJson()) : [:]
                String text
                try {
                    def result = xolve.callTool(new McpSchema.CallToolRequest(call.name(), given))
                    text = ((McpSchema.TextContent) result.content()[0]).text()
                    println "> ${call.name()} ${JsonOutput.toJson(given)}${result.isError() ? '  (an error)' : ''}"
                } catch (Exception e) {
                    text = "error: ${e.message}"
                    println "> ${call.name()} ${JsonOutput.toJson(given)}  (failed)"
                }
                println text.readLines().take(call.name().startsWith('list') ? 2 : 6).collect { "    ${it.take(200)}" }.join('\n')
                messages << new ChatMessage(ChatRole.TOOL, [(ChatContent) new ChatContent.ToolResult(call.id(), call.name(), JsonOutput.toJson([result: text]))])
            }
        }
        println '--- no answer within 8 turns'
    }
}
