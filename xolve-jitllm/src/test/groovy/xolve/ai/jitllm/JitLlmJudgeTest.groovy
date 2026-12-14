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
package xolve.ai.jitllm

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import xolve.Query
import xolve.exec.CpuBackend
import org.beehive.jitllm.api.ChatMessage
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.util.function.Function

import static org.junit.jupiter.api.Assertions.*

/** The jitLLM judge's logic without a model: answer tokens, the probability, one scored batch per call, the shared prefix. */
class JitLlmJudgeTest {
    @TempDir
    Path dir

    // a tokenizer where " Yes" and " No" start with a bare space token, which says nothing
    static final Map<String, List<Integer>> ENCODE = [Yes: [10], yes: [11], ' Yes': [1, 10], ' yes': [1, 11], YES: [12],
                                                      No: [20], no: [21], ' No': [1, 20], ' no': [1, 21], NO: [22],
                                                      A: [31], ' A': [1, 31], B: [32], ' B': [1, 32], C: [33], ' C': [41]]
    static final Map<Integer, String> DECODE = [1: ' ', 10: 'Yes', 11: 'yes', 12: 'YES', 20: 'No', 21: 'no', 22: 'NO',
                                                31: 'A', 32: 'B', 33: 'C', 41: ' C']

    /** high "Yes" logits for texts about delivery, and the calls it got */
    static class Scripted implements JitLlmJudge.Scorer {
        final List<List<List<ChatMessage>>> calls = []
        int[] candidates

        float[][] score(List<List<ChatMessage>> conversations, int[][] wanted) {
            calls << conversations
            candidates = wanted[0]
            conversations.collect { List<ChatMessage> c ->
                String text = c[1].content()[0].toString()
                boolean about = text =~ /late|courier|arrived|waiting/
                wanted[0].collect { int id -> id in [10, 11, 12] ? (about ? 4f : -2f) : (about ? -1f : 3f) } as float[]
            } as float[][]
        }
    }

    static JitLlmJudge judge(JitLlmJudge.Scorer s) {
        new JitLlmJudge('scripted', s, { String w -> ENCODE[w] } as Function<String, List<Integer>>, { Integer id -> DECODE[id] } as Function<Integer, String>)
    }

    /** for classification: option 1 (delivery) for texts about delivery, else option 2, and the calls it got */
    static class ScriptedOptions implements JitLlmJudge.Scorer {
        final List<List<List<ChatMessage>>> calls = []

        float[][] score(List<List<ChatMessage>> conversations, int[][] wanted) {
            calls << conversations
            conversations.collect { List<ChatMessage> c ->
                boolean about = c[0].content()[0].toString().split('Text: ')[-1] =~ /late|courier/
                wanted[0].collect { int id -> id == 31 ? (about ? 5f : 0f) : id == 32 ? (about ? 0f : 3f) : 0f } as float[]
            } as float[][]
        }
    }

    @Test
    void optionTokensAreTheLettersFirstTokens() {
        def ids = JitLlmJudge.optionTokens(3, { String w -> ENCODE[w] } as Function<String, List<Integer>>, { Integer id -> DECODE[id] } as Function<Integer, String>)
        assertEquals([31: 0, 32: 1, 33: 2, 41: 2], ids)                  // " C" is a token of its own; " A" starts with a bare space
    }

    @Test
    void classifyingIsOneScoredCallWithTheOptionsInThePrefix() {
        def s = new ScriptedOptions()
        def out = judge(s).classify('What is it about?', ['delivery', 'taste', 'price'], ['arrived late', 'too sweet'])
        assertEquals(1, s.calls.size())
        assertEquals(1, s.calls[0][0].size())                            // one user message: options, then the text
        String user = s.calls[0][0][0].content()[0].toString()
        assertTrue(user.contains('A. delivery\nB. taste\nC. price\nText: arrived late'), user)
        // softmax over the candidates [31, 32, 33, 41], summed per label
        double z1 = Math.exp(5) + 3, z2 = Math.exp(3) + 3
        def close = { List<Double> want, List<Double> got -> want.indices.each { assertEquals(want[it], got[it], 1e-12d) } }
        close([Math.exp(5) / z1, 1 / z1, 2 / z1], out[0])
        close([1 / z2, Math.exp(3) / z2, 2 / z2], out[1])
        // descriptions follow their letter's label
        judge(s).classify('q', ['delivery', 'taste', 'price'], ['late or lost', null, 'cost'], ['arrived late'])
        assertTrue(s.calls.last()[0][0].content()[0].toString().contains('A. delivery: late or lost\nB. taste\nC. price: cost\nText: '))
        assertThrows(IllegalArgumentException) { judge(s).classify('q', (1..27).collect { "l$it".toString() }, ['x']) }
        // a letter with no token of its own is refused, not guessed
        assertThrows(IllegalStateException) { judge(s).classify('q', ['a', 'b', 'c', 'd'], ['x']) }
    }

    @Test
    void theAnswerTokensLeaveOutABareSpace() {
        def ids = JitLlmJudge.answerTokens({ String w -> ENCODE[w] } as Function<String, List<Integer>>, { Integer id -> DECODE[id] } as Function<Integer, String>)
        assertEquals([10: true, 11: true, 12: true, 20: false, 21: false, 22: false], ids)
    }

    @Test
    void theProbabilityIsTheSoftmaxOfYesAgainstNo() {
        boolean[] yes = [true, false] as boolean[]
        assertEquals(0.5d, JitLlmJudge.probability([1f, 1f] as float[], yes), 1e-12d)
        assertEquals(1d / (1d + Math.exp(-2d)), JitLlmJudge.probability([3f, 1f] as float[], yes), 1e-12d)
        // several spellings of each: summed
        assertEquals(2d / 3d, JitLlmJudge.probability([0f, 0f, 0f] as float[], [true, true, false] as boolean[]), 1e-12d)
    }

    @Test
    void aBatchIsOneScoredCallSharingTheQuestion() {
        def path = dir.resolve('reviews.parquet')
        def type = MessageTypeParser.parseMessageType('message r { required int32 id; required int32 stars; required binary text (UTF8); }')
        def f = new SimpleGroupFactory(type)
        def w = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration()).withType(type).build()
        def texts = ['arrived late', 'tasty', 'the courier lost it', 'too sweet', 'still waiting', 'nice box']
        (0..<60).each { int i -> w.write(f.newGroup().append('id', i).append('stars', i % 5 + 1).append('text', texts[i % texts.size()])) }
        w.close()

        def s = new Scripted()
        def r = Query.parquet(path).filter('stars <= 3')
                .semanticFilter(column: 'text', model: judge(s), batch: 8, 'Is this about delivery?')
                .execute(new CpuBackend())
        assertEquals(['arrived late', 'the courier lost it', 'still waiting'] as Set, r.rows*.text as Set)
        assertEquals(1, s.calls.size())                                   // 6 distinct texts, one batch
        assertEquals(6, s.calls[0].size())
        assertEquals(1, s.calls[0]*.get(0).collect { it.content()[0].toString() }.toSet().size())   // the same system message: the prefix
        assertTrue(s.calls[0][0][0].content()[0].toString().contains('Question: Is this about delivery?'))
        assertEquals([10, 11, 12, 20, 21, 22], s.candidates as List)
    }
}
