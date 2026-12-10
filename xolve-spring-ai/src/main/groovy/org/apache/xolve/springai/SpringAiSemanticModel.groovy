package org.apache.xolve.springai

import groovy.transform.CompileStatic
import org.apache.xolve.ai.SemanticModel
import org.springframework.ai.chat.model.ChatModel
import org.springframework.ai.chat.prompt.Prompt

/**
 * A Spring AI {@link ChatModel} as Xolve's {@link SemanticModel}, for semantic filters:
 * <pre>
 * Query.parquet('reviews').filter('stars <= 2')
 *      .semanticFilter(column: 'text', model: new SpringAiSemanticModel(chatModel), 'Is this about late delivery?')
 * </pre>
 * A batch of texts goes in one call, numbered, the answer asked for as a JSON array of true and
 * false; if the reply doesn't parse to one answer per text, each text is asked about on its own
 * (yes or no). Chat models give no probability: yes is 1, no is 0, anything else no answer (the row
 * is not kept).
 */
@CompileStatic
class SpringAiSemanticModel implements SemanticModel {
    final ChatModel chatModel
    final String name

    SpringAiSemanticModel(ChatModel chatModel, String name = 'spring-ai') {
        this.chatModel = chatModel
        this.name = name
    }

    String getName() { name }

    List<Double> judge(String question, List<String> texts) {
        String prompt = """Answer the same yes/no question about each of the numbered texts below.
Reply with nothing but a JSON array of true or false, one per text, in order (${texts.size()} values).
Question: ${question}
${texts.withIndex().collect { String t, int i -> "${i + 1}. ${oneLine(t)}" }.join('\n')}"""
        List<Double> answers = parseArray(ask(prompt), texts.size())
        answers != null ? answers : texts.collect { String t -> one(question, t) }
    }

    /** one text, one answer: yes, no, or null */
    private Double one(String question, String text) {
        String reply = ask("Answer with only yes or no.\nQuestion: ${question}\nText: ${oneLine(text)}".toString())
        def m = reply?.toLowerCase() =~ /\b(yes|no|true|false)\b/
        if (!m.find()) return null
        m.group(1) in ['yes', 'true'] ? 1d : 0d
    }

    /** a prompt's reply text (through call(Prompt), which every ChatModel implements itself) */
    private String ask(String prompt) {
        chatModel.call(new Prompt(prompt))?.result?.output?.text
    }

    /** the first [...] in the reply, as one answer per text; null if it isn't that */
    static List<Double> parseArray(String reply, int n) {
        if (reply == null) return null
        int open = reply.indexOf('['), close = reply.indexOf(']', open + 1)
        if (open < 0 || close < 0) return null
        def values = reply.substring(open + 1, close).split(',')*.trim()*.toLowerCase()*.replaceAll(/["']/, '')
        if (values.size() != n || !values.every { it in ['true', 'false', 'yes', 'no'] }) return null
        values.collect { String v -> v in ['true', 'yes'] ? 1d : 0d }
    }

    private static String oneLine(String t) { t.replaceAll(/\s+/, ' ').trim() }
}
