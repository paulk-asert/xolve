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

import java.util.regex.Pattern

/**
 * The SQL standard's regular expressions, which are XQuery's, as Java's. The standard's predicate is
 * {@code LIKE_REGEX}: TRUE if the pattern matches any part of the string. {@code ^} and {@code $} are the ends of the
 * whole string, {@code .} is any character but a newline or a carriage return, and {@code \d} is a digit of any script.
 * <p>
 * Java's own meaning of several of these is a little different (its {@code $} also matches before a last
 * newline), so each is written out. What XQuery doesn't have (lookaheads, {@code \b}, possessive quantifiers) is refused,
 * as is what it has and other engines read differently.
 */
@CompileStatic
class RegularExpression {
    private static final String ESCAPED = '|.?*+(){}$-[]^\\'          // after a backslash, themselves
    private static final List<String> CATEGORIES = ['L', 'Lu', 'Ll', 'Lt', 'Lm', 'Lo', 'M', 'Mn', 'Mc', 'Me', 'N', 'Nd', 'Nl', 'No', 'P', 'Pc', 'Pd', 'Ps', 'Pe', 'Pi', 'Pf', 'Po',
                                                    'Z', 'Zs', 'Zl', 'Zp', 'S', 'Sm', 'Sc', 'Sk', 'So', 'C', 'Cc', 'Cf', 'Co', 'Cn']

    private final String text
    private final int[] p
    private final boolean ignoreCase, dotAll
    private int at = 0
    private final StringBuilder out = new StringBuilder()

    private RegularExpression(String text, String flags) {
        this.text = text
        p = text.codePoints().toArray()
        flags.each { String f -> if (!(f in ['i', 's'])) throw new UnsupportedOperationException("the flag '$f' of a regular expression: only 'i' (ignore case) and 's' (. matches newlines too)") }
        ignoreCase = flags.contains('i')
        dotAll = flags.contains('s')
    }

    /** @throws UnsupportedOperationException if it isn't one, or could be read in two ways */
    static Pattern compile(String text, String flags = '') {
        def r = new RegularExpression(text, flags)
        r.alternatives(0)
        if (r.at < r.p.length) throw r.no('a ) with no (')
        Pattern.compile(r.out.toString())
    }

    private UnsupportedOperationException no(String why) { new UnsupportedOperationException("the regular expression '$text': $why") }

    private boolean next(String c) { at < p.length && p[at] == c.codePointAt(0) }

    private void alternatives(int depth) {
        if (depth > 100) throw no('more than 100 groups inside each other')
        while (at < p.length && !next(')')) {
            if (next('|')) { out.append('|'); at++; continue }
            if (next('^') || next('$')) {
                out.append(next('^') ? '\\A' : '\\z')
                at++
                if (at < p.length && Character.toString(p[at]) in ['?', '*', '+', '{']) throw no('a ^ or $ repeated')
                continue
            }
            atom(depth)
            quantifier()
        }
    }

    private void atom(int depth) {
        String c = Character.toString(p[at++])
        switch (c) {
            case '(':
                if (next('?')) {
                    at++
                    if (!next(':')) throw no("(? other than (?:, which the standard's don't have")
                    at++
                }
                out.append('(?:')
                alternatives(depth + 1)
                if (!next(')')) throw no('a ( with no )')
                at++
                out.append(')')
                return
            case '[': characterClass(); return
            case '.': out.append(dotAll ? '(?s:.)' : '[^\\n\\r]'); return
            case '\\':
                int c1 = at < p.length ? escapedCharacter(p[at]) : 0
                String e = escape(false)
                out.append(e.length() > 2 ? e : anyCase(c1, e))         // a class of characters has no case
                return
            case '?': case '*': case '+': case '{': throw no("a $c with nothing before it to repeat")
            case '}': case ']': throw no("a $c on its own: \\$c is the character")
            default: out.append(anyCase(p[at - 1], literal(c)))
        }
    }

    private void quantifier() {
        if (at >= p.length) return
        String c = Character.toString(p[at])
        if (c in ['?', '*', '+']) { out.append(c); at++ }
        else if (c == '{') {
            int end = at
            while (end < p.length && p[end] != (int) ('}' as char)) end++
            String q = new String(p, at, Math.min(end + 1, p.length) - at)
            def m = q =~ /\{(\d{1,4})(,(\d{1,4})?)?\}/
            if (!m.matches()) throw no("$q isn't a number of times")
            if (m.group(3) != null && (m.group(3) as int) < (m.group(1) as int)) throw no("$q: fewer at most than at least")
            out.append(q)
            at = end + 1
        } else return
        if (next('?')) { out.append('?'); at++ }                     // reluctant
        if (at < p.length && Character.toString(p[at]) in ['?', '*', '+', '{']) throw no('a quantifier after a quantifier')
    }

    /** what is after a backslash */
    private String escape(boolean inClass) {
        if (at >= p.length) throw no('a \\ at the end')
        String c = Character.toString(p[at++])
        if (ESCAPED.contains(c)) return literal(c)
        switch (c) {
            case 'n': case 'r': case 't': return '\\' + c
            case 'd': return '\\p{Nd}'
            case 'D': return '\\P{Nd}'
            case 's': return inClass ? ' \\t\\n\\r' : '[ \\t\\n\\r]'
            case 'S':
                if (inClass) throw no('\\S inside [ ]')
                return '[^ \\t\\n\\r]'
            case 'p': case 'P':
                int end = at
                while (end < p.length && p[end] != (int) ('}' as char)) end++
                String name = next('{') && end < p.length ? new String(p, at + 1, end - at - 1) : ''
                if (!(name in CATEGORIES)) throw no("\\$c{$name}: only Unicode's general categories, such as \\p{Lu}")
                at = end + 1
                return "\\$c{$name}"
            case 'w': case 'W': throw no("\\$c: the standard's leaves out the underscore, and most engines' doesn't; [A-Za-z0-9_] says which")
        }
        if (c ==~ /[1-9]/) throw no("\\$c: a back-reference")
        throw no("\\$c, which the standard's don't have")
    }

    private static boolean single(String java) { !(java.startsWith('\\p{') || java.startsWith('\\P{') || java.startsWith(' ')) }

    private void characterClass() {
        out.append('[')
        if (next('^')) { out.append('^'); at++ }
        int start = at
        while (!next(']')) {
            if (at >= p.length) throw no('a [ with no ]')
            if (next('[')) throw no('a [ inside [ ]: \\[ is the character')
            if (next('-')) {
                boolean first = at == start
                at++
                if (!first && at < p.length && !next(']')) throw no('a - in the middle of [ ]: \\- is the character')
                out.append('\\-')
                continue
            }
            boolean escaped = next('\\')
            int c = p[at++]
            String from = escaped ? escape(true) : literal(Character.toString(c))
            out.append(from)
            int low = escaped ? escapedCharacter(p[at - 1]) : c
            if (!next('-') || at + 1 >= p.length || p[at + 1] == (int) (']' as char)) {
                if (ignoreCase && single(from)) variants(low, low).each { out.append(literal(Character.toString(it))) }
                continue
            }
            // a range
            if (!single(from)) throw no('a range from something other than a character')
            at++
            if (next('[')) throw no('one [ ] taken from another')
            escaped = next('\\')
            c = p[at++]
            String to = escaped ? escape(true) : literal(Character.toString(c))
            if (!single(to)) throw no('a range to something other than a character')
            int high = escaped ? escapedCharacter(p[at - 1]) : c
            if (high < low) throw no("a range from ${Character.toString(low)} back to ${Character.toString(high)}")
            out.append('-').append(to)
            if (ignoreCase) variants(low, high).each { out.append(literal(Character.toString(it))) }
        }
        if (at == start) throw no('[ ] with nothing in it')
        at++
        out.append(']')
    }

    // ---- ignoring case, as XQuery does: not quite as Java, whose [A-Z] misses the Kelvin sign that is a k in lower case

    /** the characters that have another case, by their string in lower and in upper case */
    @CompileStatic
    private static class Cases {
        static final Map<String, List<Integer>> LOWER = [:], UPPER = [:]
        static final List<Integer> ALL = []
        static {
            for (int c = 0; c <= Character.MAX_CODE_POINT; c++) {
                if (!Character.isLetter(c) && !Character.isLetterOrDigit(c) && Character.toLowerCase(c) == c && Character.toUpperCase(c) == c) continue
                String s = Character.toString(c), l = lower(s), u = upper(s)
                if (l == s && u == s) continue
                ALL << c
                LOWER.computeIfAbsent(l) { [] } << c
                UPPER.computeIfAbsent(u) { [] } << c
            }
        }

        static String lower(String s) { s.toLowerCase(Locale.ROOT) }

        static String upper(String s) { s.toUpperCase(Locale.ROOT) }
    }

    /** the characters outside low to high that are one of those in another case */
    private static List<Integer> variants(int low, int high) {
        Set<Integer> found = new TreeSet<>()
        Cases.ALL.each { int c ->
            if (c < low || c > high) return
            String s = Character.toString(c)
            found.addAll(Cases.LOWER[Cases.lower(s)])
            found.addAll(Cases.UPPER[Cases.upper(s)])
        }
        found.findAll { it < low || it > high } as List<Integer>
    }

    private String anyCase(int c, String java) {
        def others = ignoreCase ? variants(c, c) : []
        others ? '[' + java + others.collect { literal(Character.toString((int) it)) }.join('') + ']' : java
    }

    private static int escapedCharacter(int c) { c == (int) ('n' as char) ? 10 : c == (int) ('r' as char) ? 13 : c == (int) ('t' as char) ? 9 : c }

    /** a character as itself: whatever Java could take for something more is escaped */
    private static String literal(String c) { c ==~ /[\x00-\x7f]/ && !(c ==~ /[A-Za-z0-9\x00-\x1f\x7f]/) ? '\\' + c : c }
}
