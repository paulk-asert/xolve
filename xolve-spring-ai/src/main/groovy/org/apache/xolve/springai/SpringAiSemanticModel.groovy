package org.apache.xolve.springai

import groovy.transform.CompileStatic
import org.apache.xolve.ai.ChatJudge
import org.springframework.ai.chat.model.ChatModel
import org.springframework.ai.chat.prompt.Prompt

/**
 * A Spring AI {@link ChatModel} as Xolve's {@link org.apache.xolve.ai.SemanticModel}, for semantic filters:
 * <pre>
 * Query.parquet('reviews').filter('stars <= 2')
 *      .semanticFilter(column: 'text', model: new SpringAiSemanticModel(chatModel), 'Is this about late delivery?')
 * </pre>
 * Batches go in one prompt each, as {@link ChatJudge} asks; chat models give no probability, so yes is 1, no 0.
 */
@CompileStatic
class SpringAiSemanticModel extends ChatJudge {
    final ChatModel chatModel

    SpringAiSemanticModel(ChatModel chatModel, String name = 'spring-ai') {
        // through call(Prompt), which every ChatModel implements itself
        super(name, { String prompt -> chatModel.call(new Prompt(prompt))?.result?.output?.text } as java.util.function.Function<String, String>)
        this.chatModel = chatModel
    }
}
