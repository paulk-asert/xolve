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
package xolve.springai

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import xolve.Query
import xolve.exec.CpuBackend
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.springframework.ai.chat.messages.AssistantMessage
import org.springframework.ai.chat.model.ChatModel
import org.springframework.ai.chat.model.ChatResponse
import org.springframework.ai.chat.model.Generation
import org.springframework.ai.chat.prompt.Prompt

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.*

/** Semantic filters through a Spring AI ChatModel (a scripted one: no service): batched prompts, replies parsed, fallbacks. */
class SpringAiSemanticModelTest {
    @TempDir
    Path dir

    /** answers each numbered text by keyword, as a JSON array; or, when told to, badly, to make the adapter fall back */
    static class ScriptedChat implements ChatModel {
        final List<String> prompts = []
        boolean garbled

        ChatResponse call(Prompt prompt) {
            String p = prompt.contents
            prompts << p
            String reply
            if (p.startsWith('Answer with only yes or no')) {
                reply = p.readLines().last() =~ /late|courier|never arrived/ ? 'Yes.' : 'No'
            } else {
                def items = p.readLines().findAll { it ==~ /\d+\. .*/ }
                reply = garbled ? 'I think most of them are.' : 'Sure: ' + items.collect { it =~ /late|courier|never arrived/ ? 'true' : 'false' }.toString()
            }
            new ChatResponse([new Generation(new AssistantMessage(reply))])
        }
    }

    Path reviews() {
        def path = dir.resolve('reviews.parquet')
        def type = MessageTypeParser.parseMessageType('message r { required int32 id; required int32 stars; required binary text (UTF8); }')
        def f = new SimpleGroupFactory(type)
        def w = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration()).withType(type).build()
        def texts = ['arrived late', 'tasty', 'the courier lost it', 'too sweet', 'never arrived', 'nice box']
        (0..<300).each { int i -> w.write(f.newGroup().append('id', i).append('stars', i % 5 + 1).append('text', texts[i % texts.size()])) }
        w.close()
        path
    }

    @Test
    void batchesGoInOneCallEach() {
        def chat = new ScriptedChat()
        def r = Query.parquet(reviews()).filter('stars <= 2')
                .semanticFilter(column: 'text', model: new SpringAiSemanticModel(chat), batch: 4, 'Is this about a delivery problem?')
                .execute(new CpuBackend())
        assertEquals(['arrived late', 'the courier lost it', 'never arrived'] as Set, r.rows*.text as Set)
        assertTrue(r.rows.every { (int) it.stars <= 2 })
        assertEquals(2, chat.prompts.size())                 // 6 distinct texts, 4 to a call
        assertTrue(chat.prompts[0].contains('Question: Is this about a delivery problem?'), chat.prompts[0])
    }

    @Test
    void aReplyThatDoesNotParseIsAskedTextByText() {
        def chat = new ScriptedChat(garbled: true)
        def r = Query.parquet(reviews())
                .semanticFilter(column: 'text', model: new SpringAiSemanticModel(chat), batch: 10, 'Is this about a delivery problem?')
                .execute(new CpuBackend())
        assertEquals(['arrived late', 'the courier lost it', 'never arrived'] as Set, r.rows*.text as Set)
        assertEquals(1 + 6, chat.prompts.size())             // the batch, then each of the 6 texts
    }

    @Test
    void repliesParse() {
        assertEquals([1d, 0d, 1d], xolve.ai.ChatJudge.parseArray('Here you go: ["true", false, YES]', 3))
        assertNull(xolve.ai.ChatJudge.parseArray('[true, false]', 3))
        assertNull(xolve.ai.ChatJudge.parseArray('no idea', 1))
    }
}
