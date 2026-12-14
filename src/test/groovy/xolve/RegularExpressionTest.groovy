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
package xolve

import org.junit.jupiter.api.Test
import xolve.expr.RegularExpression
import xolve.expr.StrPred
import xolve.expr.StringMatcher

import java.util.regex.Pattern

import static org.junit.jupiter.api.Assertions.assertThrows

/** The SQL standard's regular expressions (XQuery's): what they match, where that isn't what Java's would, and what is refused. */
class RegularExpressionTest {
    private static boolean matches(String s, String pattern, String flags = '') { new StringMatcher(new StrPred('s', 'regex', [pattern, flags])).testValue(s) }

    @Test
    void whatTheSpecificationSays() {
        // fn:matches' own examples
        assert matches('abracadabra', 'bra') && matches('abracadabra', '^a.*a$') && !matches('abracadabra', '^bra')
        assert !matches('hello\nworld', 'hello.*world') && matches('hello\nworld', 'hello.*world', 's') && matches('hello\nworld', 'hello\\sworld')
        assert matches('Z', 'z', 'i') && matches('m', '[A-Z]', 'i') && matches('K', '[A-Z]', 'i') && !matches('q', '[^Q]', 'i') && matches('é', 'É', 'is')
        assert matches('K', '\\p{Lu}', 'i') && !matches('k', '\\p{Lu}', 'i') && ['Mum', 'mom'].every { matches(it, '^[m][aeiou][m]$', 'i') }
        // i and the Turkish letters: the dotless one's upper case is I, but no single letter's lower case is the dotted one's
        assert matches('ı', 'I', 'i') && !matches('İ', 'i', 'i') && matches('ς', 'Σ', 'i') && matches('ẞ', 'ß', 'i') && !matches('ss', 'ß', 'i') && matches('.', '\\.', 'i') && !matches('x', '\\.', 'i')
        assert matches('É', '^[à-ý]$', 'i') && !matches('E', '[^a-f]', 'i')
    }

    @Test
    void whereJavaWouldSayOtherwise() {
        // Java's $ matches before a last newline, its . not before U+2028, and its \d ASCII only
        assert !matches('a\n', 'a$') && Pattern.compile('a$').matcher('a\n').find()
        assert matches('a b', 'a.b') && !Pattern.compile('a.b').matcher('a b').find() && !matches('a\rb', 'a.b')
        assert matches('٣', '^\\d$') && !matches('٣', '\\D') && !matches('\u000b', '\\s') && matches('\u000b', '^\\S$')
        // && is an intersection in Java's [ ]
        assert matches('&', '^[a&&b]$') && matches('a', '^[a&&b]$')
        assert matches('a#b', 'a#b') && matches('a"b', 'a"b')
    }

    @Test
    void classesEscapesAndQuantifiers() {
        assert matches('a-b', '^[a\\-b]+$') && matches('-', '[-a]') && matches('-', '[a-]') && matches(']', '[\\]]') && matches('^', '[a^]') && matches('\\', '^\\\\$') && matches('\t', '[\\t]') && matches('\u000c', '^[\\t-\\r]$')
        assert matches(' ', '^[a\\s]$') && matches('5', '^[\\d]$') && matches('x', '^[\\D]$') && !matches('5', '[^\\d]') && !matches(' ', '[^\\s]') && matches(' ', '[ ]')
        assert matches('É', '\\p{Lu}') && !matches('É', '\\P{Lu}') && matches('é', '^[\\p{Ll}]$') && matches('É', '^\\p{L}$', 'i')
        assert matches('😀😀', '^😀{2}$') && matches('😁', '^[😀-😂]$') && matches('日本', '^.{2}$') && matches('a.b', 'a\\.b') && !matches('axb', 'a\\.b') && matches('$5', '^\\$5')
        assert matches('aaa', '^a{2,}$') && !matches('aaa', '^a{1,2}$') && matches('', '^a{0}$') && matches('aab', '^a+?b??b$') && matches('', '') && matches('b', '^(a||b)$') && matches('abab', '^(?:ab){2}$') && matches('x', '()x')
        assert new StringMatcher(new StrPred('s', 'regex', ['a', ''])).test(null) == null
    }

    /** where the two are the same, against Java's, over strings of what patterns are made of */
    @Test
    void sameAsJavaWhereTheyAgree() {
        def random = new Random(53)
        def atoms = ['a', 'b', '.', '[ab]', '[^a]', '[a-c]', '\\.', 'c', '-', ' ', '_']
        Closure<String> make
        make = { int depth ->
            (0..random.nextInt(3)).collect { (depth > 0 && random.nextInt(4) == 0 ? '(' + make(depth - 1) + ')' : atoms[random.nextInt(atoms.size())]) + ['', '', '', '*', '+', '?', '{2}', '{1,2}', '*?'][random.nextInt(9)] }.join('') +
                    (random.nextInt(5) == 0 ? '|' + atoms[random.nextInt(atoms.size())] : '')
        }
        int found = 0
        5_000.times {
            String p = (random.nextInt(3) == 0 ? '^' : '') + make(2) + (random.nextInt(3) == 0 ? '$' : '')
            def java = Pattern.compile(p)
            10.times {
                String s = (0..<random.nextInt(8)).collect { 'abc.- _d'[random.nextInt(8)] }.join('')
                boolean of = java.matcher(s).find()
                if (of) found++
                assert matches(s, p) == of, "'$s' and '$p'"
            }
        }
        assert found > 5_000 && found < 45_000
    }

    @Test
    void refusedWithTheReason() {
        ['a(?=b)': "(? other than (?:", '(?i)a': '(? other than (?:', '(?<n>a)': '(? other than (?:', '\\bweb': "\\b, which the standard's don't have", '(a)\\1': 'a back-reference', '\\w+': 'underscore', '[\\W]': 'underscore', 'a++': 'a quantifier after a quantifier', 'a{2}{3}': 'after a quantifier',
         '*a': 'nothing before it', '(+)': 'nothing before it', '^*a': 'repeated', 'a{,2}': "isn't a number of times", 'a{3,2}': 'fewer at most', 'a{': "isn't a number of times", 'a}': 'on its own', 'a]': 'on its own', '(a': 'a ( with no )', 'a)': 'a ) with no (', '[a': 'a [ with no ]', '[]': 'nothing in it', '[^]': 'nothing in it',
         '[a-z-[aeiou]]': 'a - in the middle', '[a-c-e]': 'a - in the middle', '[[:alpha:]]': 'a [ inside [ ]', '[z-a]': 'from z back to a', '[a-\\d]': 'something other than a character', '[\\d-z]': 'something other than a character', '[\\S]': 'inside [ ]', '\\p{IsGreek}': 'general categories', '\\pL': 'general categories', 'a\\': 'at the end',
         '[a-': 'a [ with no ]', '[a\\': 'at the end', '\\x41': "\\x, which"].each { String p, String why ->
            def e = assertThrows(UnsupportedOperationException, { RegularExpression.compile(p) }, p)
            assert e.message.contains(why), "$p: ${e.message}"
        }
        assert assertThrows(UnsupportedOperationException) { RegularExpression.compile('a', 'x') }.message.contains("the flag 'x'")
        // deep in Java's matcher rather than a wrong answer
        assert assertThrows(UnsupportedOperationException) { matches('ab' * 500_000, '^(a|b)*$') }.message.contains('too long for a repeated group')
        assert matches('ab' * 500_000, '^[ab]*$')
    }
}
