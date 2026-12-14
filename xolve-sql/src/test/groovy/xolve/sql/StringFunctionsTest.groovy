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
package xolve.sql

import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend
import xolve.ops.StringFn

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows

/** REPLACE, SPLIT_PART, RIGHT, POSITION, ILIKE and the tests of a string's ends, against the same on lists of code points. */
class StringFunctionsTest {
    @TempDir
    static Path dir
    static XolveSql sql
    static List<String> words

    private static final List<String> LETTERS = ['a', 'A', 'b', '-', '%', '_', '\\', "'", ' ', 'é', 'É', '日', '本', '😀', '😁', 'σ', 'ς', 'Σ', 'ß', 'İ', 'ı']

    @BeforeAll
    static void write() {
        def random = new Random(43)
        words = ['', null, 'a-b-c', '--', 'aaa', '100%', 'a_b', 'C:\\a', 'ΟΔΟΣ', 'STRASSE', 'straße', '😀-😁', 'a ', "it's"] + (0..<3_000).collect { i -> i % 11 == 5 ? null : (0..<random.nextInt(9)).collect { LETTERS[random.nextInt(i % 2 ? 4 : LETTERS.size())] }.join('') }
        XolveSqlTest.write(dir.resolve('w.parquet'), 'message w { required int32 id; optional binary s (UTF8); }', words.withIndex().collect { w, int i -> [id: i, s: w] })
        sql = new XolveSql().table('w', dir.resolve('w.parquet'))
    }

    // ---- the model: strings as lists of characters

    static List<String> chars(String s) { s.codePoints().toArray().collect { int c -> Character.toString(c) } }

    static int find(List<String> s, List<String> of) { (0..Math.max(0, s.size() - of.size())).findIndexOf { int i -> s.drop(i).take(of.size()) == of } }

    static List<String> split(String s, String by) {
        def left = chars(s), of = chars(by)
        if (!of) return [s]
        List<String> parts = []
        while (true) {
            int at = find(left, of)
            if (at < 0) return parts + left.join('')
            parts << left.take(at).join('')
            left = left.drop(at + of.size())
        }
    }

    static String part(String s, String by, int n) { def p = split(s, by); int i = n > 0 ? n - 1 : p.size() + n; i in 0..<p.size() ? p[i] : '' }

    /** like, a character at a time; case aside if it is to be */
    static boolean like(List<String> s, List<String> p, boolean fold) {
        if (!p) return !s
        if (p[0] == '%') return like(s, p.drop(1), fold) || (s && like(s.drop(1), p, fold))
        boolean literal = p[0] == '\\' && p.size() > 1
        def c = literal ? p[1] : p[0]
        if (!s || !(c == '_' && !literal || (fold ? s[0].equalsIgnoreCase(c) : s[0] == c))) return false
        like(s.drop(1), p.drop(literal ? 2 : 1), fold)
    }


    private static String quote(String s) { "'${s.replace("'", "''")}'" }

    private static List one(String e) { sql.execute("SELECT id, $e AS v FROM w".toString(), new CpuBackend()).rows.toSorted { it[0] }*.get(1) }

    private static void same(String e, Closure of) {
        def got = one(e)
        words.eachWithIndex { w, i -> def v = w == null ? null : of(w); assert got[i] == v, "$e of '$w' is '$v', not '${got[i]}'" }
    }

    static final List<String> NEEDLES = ['a', '-', '--', 'aa', 'ab', '', 'é', '日本', '😀', '%', '_', '\\', "'", ' ', 'σ']

    @Test
    void replaceSplitAndPosition() {
        NEEDLES.each { String of ->
            ['', 'x', 'aa', '😀é'].each { String with -> same("REPLACE(s, ${quote(of)}, ${quote(with)})") { of ? split(it, of).join(with) : it } }
            [1, 2, 3, 9, -1, -2, -9].each { int n -> same("SPLIT_PART(s, ${quote(of)}, $n)") { part(it, of, n) } }
            same("POSITION(${quote(of)} IN s)") { find(chars(it), chars(of)) + 1 }
            same("STRPOS(s, ${quote(of)})") { find(chars(it), chars(of)) + 1 }
        }
        (-1..9).each { int n -> same("RIGHT(s, $n)") { chars(it).takeRight(Math.max(0, n)).join('') } }
    }

    private static void filters(Map<String, Closure> of) {
        of.each { String f, Closure keep ->
            def ids = sql.execute("SELECT id FROM w WHERE $f".toString(), new CpuBackend()).rows*.get(0).toSorted()
            assert ids == words.findIndexValues { it != null && keep(it) }.collect { it as int }, f
        }
    }

    @Test
    void testsOfAString() {
        NEEDLES.each { String of ->
            filters([("STARTS_WITH(s, ${quote(of)})".toString()): { it.startsWith(of) }, ("STARTSWITH(s, ${quote(of)})".toString()): { it.startsWith(of) }, ("ENDS_WITH(s, ${quote(of)})".toString()): { it.endsWith(of) },
                     ("NOT ENDSWITH(s, ${quote(of)})".toString()): { !it.endsWith(of) }, ("POSITION(${quote(of)} IN s) > 0".toString()): { it.contains(of) }])
        }
        ['%a', 'a%', '%A%b%', '_a%', '%é%', '%😀%', '_😁%', '%Σ%', '%ς', 'ΟΔΟς', 'straSSe', 'STRAßE', '%\\%%', '%\\_%', '%日_', '% ', ' %', 'i%', '', '%'].each { String p ->
            def at = chars(p)
            filters([("s LIKE ${quote(p)} ESCAPE '\\'".toString()): { like(chars(it), at, false) }, ("s ILIKE ${quote(p)} ESCAPE '\\'".toString()): { like(chars(it), at, true) }, ("s NOT ILIKE ${quote(p)} ESCAPE '\\'".toString()): { !like(chars(it), at, true) }])
        }
    }

    @Test
    void regularExpressions() {
        filters(["REGEXP_LIKE(s, 'a.*b')": { it =~ /a[^\n\r]*b/ }, "REGEXP_LIKE(s, '^[ab]+\$')": { it ==~ /[ab]+/ }, "NOT REGEXP_LIKE(s, '[-%]')": { !it.contains('-') && !it.contains('%') }, "REGEXP_LIKE(s, '^stra(ß|ss)e\$', 'i')": { it in ['STRASSE', 'straße'] },
                 "REGEXP_LIKE(UPPER(s), '^A')": { it.toUpperCase(Locale.ROOT).startsWith('A') }, "REGEXP_LIKE(s, '😀')": { it.contains('😀') }, "REGEXP_LIKE(s, '^\$')": { it.isEmpty() }])
        assert sql.execute("SELECT RIGHT(s, 1) AS k FROM w GROUP BY RIGHT(s, 1) HAVING REGEXP_LIKE(RIGHT(s, 1), '[%_]')", new CpuBackend()).rows*.get(0).toSorted() == ['%', '_']
        ["REGEXP_LIKE(s, s)": 'a constant', "REGEXP_LIKE(s, '\\w')": 'underscore', "REGEXP_LIKE(s, 'a', 'm')": "the flag 'm'"].each { String f, String why ->
            assert assertThrows(RexToXolve.Refused, { sql.plan("SELECT id FROM w WHERE $f".toString()) }, f).message.contains(why), f
        }
    }

    @Test
    void theyNestGroupAndSelect() {
        same("UPPER(SPLIT_PART(REPLACE(s, '-', '_'), '_', 1))") { part(it.replace('-', '_'), '_', 1).toUpperCase(Locale.ROOT) }
        same("STARTS_WITH(TRIM(s), 'a')") { it.replaceAll(/^ +| +$/, '').startsWith('a') }
        same("CASE WHEN LOWER(s) ILIKE 'A%' THEN 1 WHEN s IS NOT NULL THEN 0 END") { it.toLowerCase(Locale.ROOT).startsWith('a') ? 1 : 0 }
        def groups = words.findAll { it != null }.groupBy { chars(it).takeRight(1).join('') }
        assert sql.execute("SELECT RIGHT(s, 1) AS k, COUNT(*) AS n, MAX(POSITION('a' IN s)) AS p FROM w WHERE s IS NOT NULL GROUP BY RIGHT(s, 1)", new CpuBackend()).rows.collectEntries { [it[0], it[1..2]] } ==
                groups.collectEntries { k, v -> [k, [v.size() as long, v.collect { find(chars(it), ['a']) + 1 }.max()]] }
        assert sql.explain("SELECT id FROM w WHERE s ILIKE 'Ab%'").contains('FOLD(s) AS')
    }

    @Test
    void refusedWithTheReason() {
        ["REPLACE(s, s, 'x') = 'a'": 'has to be a constant string', "SPLIT_PART(s, '-', 0) = 'a'": 'counted from 1', "SPLIT_PART(s, '-', id) = 'a'": 'constant whole number', "RIGHT(s, id) = 'a'": 'constant whole number',
         'POSITION(s IN s) = 1': 'has to be a constant string', "POSITION('a' IN s FROM 2) = 1": 'from the start', "STARTS_WITH(s, s)": 'a constant', 's ILIKE s': 'against a pattern', "s ILIKE 'aXb' ESCAPE 'x'": "can't be a letter"].each { String f, String why ->
            def e = assertThrows(RexToXolve.Refused, { sql.plan("SELECT id FROM w WHERE $f".toString()) }, f)
            assert e.message.contains(why), "$f: ${e.message}"
        }
        assertThrows(IllegalArgumentException) { StringFn.part('-', 0) }
    }
}
