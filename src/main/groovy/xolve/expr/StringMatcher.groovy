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
package xolve.expr

import groovy.transform.CompileStatic

import java.nio.charset.StandardCharsets
import java.util.regex.Pattern

/**
 * A string predicate ({@link StrPred}) over UTF-8 bytes: what the host evaluates for each distinct
 * string (or each row, where there are no codes). Comparisons are on the bytes, unsigned, which is
 * code point order; equality and IN compare bytes, without decoding.
 */
@CompileStatic
final class StringMatcher {
    final StrPred pred
    /** the operators; {@link #test} runs per row, so it switches on the position of its own */
    private static final List<String> OPS = ['==', '!=', '<', '<=', '>', '>=', 'in', 'like', 'isnull', 'isnotnull', 'regex']
    private final int op
    private final byte[][] values
    private final Pattern like           // or the regular expression

    StringMatcher(StrPred pred) {
        this.pred = pred
        values = pred.values.collect { it.getBytes(StandardCharsets.UTF_8) } as byte[][]
        like = pred.op == 'like' ? likePattern(pred.values[0]) : pred.op == 'regex' ? RegularExpression.compile(pred.values[0], pred.values[1]) : null
        op = OPS.indexOf(pred.op)
        if (op < 0) {
            throw new IllegalArgumentException("not a string predicate: $pred.op")
        }
    }

    /** the predicate for these bytes (null: a NULL value): TRUE, FALSE or (null) NULL */
    Boolean test(byte[] b) {
        if (op == 8) return b == null
        if (op == 9) return b != null
        if (b == null) return null
        switch (op) {
            case 0: return Arrays.equals(b, values[0])
            case 1: return !Arrays.equals(b, values[0])
            case 2: return compare(b, values[0]) < 0
            case 3: return compare(b, values[0]) <= 0
            case 4: return compare(b, values[0]) > 0
            case 5: return compare(b, values[0]) >= 0
            case 6:   // in
                for (byte[] v : values) if (Arrays.equals(b, v)) return true
                return false
            case 7: return like.matcher(new String(b, StandardCharsets.UTF_8)).matches()
            case 10:
                try {
                    return like.matcher(new String(b, StandardCharsets.UTF_8)).find()
                } catch (StackOverflowError e) {          // Java's goes a level deeper for each repeat of a group
                    throw new UnsupportedOperationException("$pred: a string of ${b.length} bytes is too long for a repeated group; [ ] repeated has no limit", e)
                }
        }
        throw new IllegalStateException(pred.op)
    }

    /** a row's value (a String, Arrow's Text, or null), as the row evaluator sees it */
    Boolean testValue(Object v) {
        v == null ? test(null) : test(v.toString().getBytes(StandardCharsets.UTF_8))
    }

    /** UTF-8 bytes, unsigned: code point order */
    static int compare(byte[] a, byte[] b) { Arrays.compareUnsigned(a, b) }

    /** SQL LIKE: % any run, _ one character, everything else literal (backslash escapes the next one) */
    static Pattern likePattern(String sql) {
        def re = new StringBuilder()
        int[] chars = sql.codePoints().toArray()
        for (int i = 0; i < chars.length; i++) {
            int c = chars[i]
            if (c == (int) ('\\' as char) && i + 1 < chars.length) re.append(Pattern.quote(Character.toString(chars[++i])))
            else if (c == (int) ('%' as char)) re.append('.*')
            else if (c == (int) ('_' as char)) re.append('.')
            else re.append(Pattern.quote(Character.toString(c)))
        }
        Pattern.compile(re.toString(), Pattern.DOTALL)
    }

    /** the literal prefix of a LIKE pattern (before its first wildcard): what statistics can prune by */
    static String likePrefix(String sql) {
        def p = new StringBuilder()
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i)
            if (c == (char) '%' || c == (char) '_') break
            if (c == (char) '\\' && i + 1 < sql.length()) c = sql.charAt(++i)
            p.append(c)
        }
        p.toString()
    }
}
