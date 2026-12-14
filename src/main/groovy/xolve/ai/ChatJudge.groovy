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
package xolve.ai

import groovy.json.JsonSlurper
import groovy.transform.CompileStatic

import java.util.function.Function

/**
 * A chat model as a {@link SemanticModel} and a {@link SemanticClassifier}, given only how to send it
 * a prompt and get its reply: what the Spring AI and LangChain4j adapters share. A batch of texts goes
 * in one prompt, numbered, the answer asked for as a JSON array (of true and false, or of labels); if
 * the reply doesn't parse to one valid answer per text, each text is asked about on its own. Chat
 * models give no probability: yes is 1 and no 0, a label it picks 1, and anything else no answer
 * (the row is not kept, or its label is NULL). With a semantic step's {@code parallel} option, up to
 * {@link #maxParallel} batches may be asked at once, so {@code ask} must then be safe to call from
 * several threads, as Spring AI's and LangChain4j's chat models are.
 */
@CompileStatic
class ChatJudge implements SemanticModel, SemanticClassifier {
    final String name
    private final Function<String, String> ask
    /** how many prompts may be in flight at once: 4 unless set */
    int maxParallel = 4

    ChatJudge(String name, Function<String, String> ask) {
        this.name = name
        this.ask = ask
    }

    String getName() { name }

    int getMaxParallel() { maxParallel }

    List<Double> judge(String question, List<String> texts) {
        String prompt = """Answer the same yes/no question about each of the numbered texts below.
Reply with nothing but a JSON array of true or false, one per text, in order (${texts.size()} values).
Question: ${question}
${texts.withIndex().collect { String t, int i -> "${i + 1}. ${oneLine(t)}" }.join('\n')}"""
        List<Double> answers = parseArray(ask.apply(prompt), texts.size())
        answers != null ? answers : texts.collect { String t -> one(question, t) }
    }

    private Double one(String question, String text) {
        String reply = ask.apply("Answer with only yes or no.\nQuestion: ${question}\nText: ${oneLine(text)}".toString())
        def m = reply?.toLowerCase() =~ /\b(yes|no|true|false)\b/
        if (!m.find()) return null
        m.group(1) in ['yes', 'true'] ? 1d : 0d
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

    List<List<Double>> classify(String question, List<String> labels, List<String> descriptions, List<String> texts) {
        String choices = labels.collect { '"' + it + '"' }.join(', ')
        String meanings = descriptions?.any() ? '\nWhat the labels mean:\n' +
                labels.indices.collect { int i -> '- ' + SemanticClassifier.option(labels, descriptions, i) }.join('\n') : ''
        String prompt = """Put each of the numbered texts below into exactly one of these labels: ${choices}.${meanings}
Reply with nothing but a JSON array of labels, one per text, in order (${texts.size()} values), each exactly as written above.
Question: ${question}
${texts.withIndex().collect { String t, int i -> "${i + 1}. ${oneLine(t)}" }.join('\n')}"""
        List<Integer> picked = parseLabels(ask.apply(prompt), labels, texts.size())
        if (picked == null) picked = texts.collect { String t -> oneLabel(question, labels, choices + meanings, t) }
        picked.collect { Integer i -> i == null ? null : (0..<labels.size()).collect { int j -> j == i ? 1d : 0d } }
    }

    private Integer oneLabel(String question, List<String> labels, String choices, String text) {
        String reply = ask.apply("Answer with only one of these labels, exactly as written: ${choices}.\nQuestion: ${question}\nText: ${oneLine(text)}".toString())
        if (reply == null) return null
        String r = reply.trim().replaceAll(/^["'`]+|["'`.]+$/, '')
        int exact = labels.findIndexOf { it.equalsIgnoreCase(r) }
        if (exact >= 0) return exact
        // a reply that names exactly one label, as a whole word
        def named = (0..<labels.size()).findAll { int j -> reply.toLowerCase() =~ /(?<![\w-])${java.util.regex.Pattern.quote(labels[j].toLowerCase())}(?![\w-])/ }
        named.size() == 1 ? named[0] : null
    }

    /** the first JSON array in the reply, as one label index per text; null unless every element is one of the labels */
    static List<Integer> parseLabels(String reply, List<String> labels, int n) {
        if (reply == null) return null
        int open = reply.indexOf('['), close = reply.lastIndexOf(']')
        if (open < 0 || close < open) return null
        def parsed
        try {
            parsed = new JsonSlurper().parseText(reply.substring(open, close + 1))
        } catch (Exception ignored) {
            return null
        }
        if (!(parsed instanceof List) || ((List) parsed).size() != n) return null
        List<Integer> out = []
        for (Object v : (List) parsed) {
            int i = v instanceof String ? labels.findIndexOf { it.equalsIgnoreCase(((String) v).trim()) } : -1
            if (i < 0) return null
            out << i
        }
        out
    }

    private static String oneLine(String t) { t.replaceAll(/\s+/, ' ').trim() }
}
