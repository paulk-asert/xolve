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
package xolve.ops

import groovy.transform.CompileStatic

import java.nio.charset.StandardCharsets

/**
 * A function of one string, with constant arguments, on its UTF-8 bytes. Characters are Unicode code
 * points, as most databases count them (not Java's UTF-16 units, of which an emoji has two), so a
 * string is never cut inside one.
 */
@CompileStatic
class StringFn {
    /** LOWER, UPPER, SUBSTRING, RIGHT, TRIM, REPLACE, SPLIT_PART, CHAR_LENGTH, POSITION or FOLD */
    final String name
    private final String before, after    // how it is written, around the column
    private final long from, to           // SUBSTRING: characters [from, to), counted from 1
    private final boolean leading, trailing
    private final byte[] pad              // TRIM: the character taken off; otherwise the string looked for
    private final byte[] with             // REPLACE: what goes in its place

    private StringFn(String name, String before, String after = ')', long from = 1, long to = Long.MAX_VALUE, boolean leading = false, boolean trailing = false, byte[] pad = null, byte[] with = null) {
        this.name = name
        this.before = before
        this.after = after
        this.from = from
        this.to = to
        this.leading = leading
        this.trailing = trailing
        this.pad = pad
        this.with = with
    }

    static final StringFn LOWER = new StringFn('LOWER', 'LOWER('), UPPER = new StringFn('UPPER', 'UPPER('), LENGTH = new StringFn('CHAR_LENGTH', 'CHAR_LENGTH(')

    /**
     * SQL's SUBSTRING: the characters from position {@code start}, counted from 1, up to {@code length} of
     * them (null: to the end). Positions before 1 count too, as the standard has it: from 0 for 3 is the first two.
     */
    static StringFn substring(long start, Long length = null) {
        if (length != null && length < 0) throw new IllegalArgumentException("SUBSTRING: a length of $length")
        long to = length == null || start > Long.MAX_VALUE - length ? Long.MAX_VALUE : start + length
        new StringFn('SUBSTRING', 'SUBSTRING(', " FROM $start${length == null ? '' : " FOR $length"})".toString(), Math.max(1L, start), to)
    }

    /** SQL's TRIM: every one of a character taken off one end or both; a space unless it says otherwise */
    static StringFn trim(boolean leading = true, boolean trailing = true, String character = ' ') {
        if (character.codePointCount(0, character.length()) != 1) throw new IllegalArgumentException("TRIM: one character, not '$character'")
        String ends = leading && trailing ? 'BOTH' : leading ? 'LEADING' : 'TRAILING'
        new StringFn('TRIM', "TRIM($ends '${character.replace("'", "''")}' FROM ".toString(), ')', 1, Long.MAX_VALUE, leading, trailing, character.getBytes(StandardCharsets.UTF_8))
    }

    private static String quote(String s) { "'${s.replace("'", "''")}'" }

    private static byte[] utf8(String s) { s.getBytes(StandardCharsets.UTF_8) }

    /** the last n characters, or the whole string if it has no more */
    static StringFn right(long n) { new StringFn('RIGHT', 'RIGHT(', ", $n)".toString(), Math.max(0L, n)) }

    /** every {@code of} replaced, from left to right; nothing is if it is empty */
    static StringFn replace(String of, String with) {
        new StringFn('REPLACE', 'REPLACE(', ", ${quote(of)}, ${quote(with)})".toString(), 1, Long.MAX_VALUE, false, false, utf8(of), utf8(with))
    }

    /**
     * The part-th piece of the string between delimiters, counted from 1, or from the end if part is below 0;
     * an empty string if there aren't so many. An empty delimiter leaves the string in one piece.
     */
    static StringFn part(String delimiter, long part) {
        if (part == 0) throw new IllegalArgumentException('SPLIT_PART: parts are counted from 1, or from -1 back from the end')
        new StringFn('SPLIT_PART', 'SPLIT_PART(', ", ${quote(delimiter)}, $part)".toString(), part, Long.MAX_VALUE, false, false, utf8(delimiter))
    }

    /** where a string first is, its characters counted from 1; 0 if it isn't there, and 1 for an empty one */
    static StringFn position(String of) { new StringFn('POSITION', "POSITION(${quote(of)} IN ".toString(), ')', 1, Long.MAX_VALUE, false, false, utf8(of)) }

    /**
     * Characters that differ only in case made one, for ILIKE: each by itself, unlike {@link #LOWER}, so none
     * becomes two and a Greek final sigma is a sigma.
     */
    static final StringFn FOLD = new StringFn('FOLD', 'FOLD(')

    static String fold(String s) { new String(FOLD.apply(utf8(s)), StandardCharsets.UTF_8) }

    /** whether the value is a whole number ({@link #whole}) rather than a string ({@link #apply}) */
    boolean isWhole() { name in ['CHAR_LENGTH', 'POSITION'] }

    /** the value, of a function that gives a whole number */
    int whole(byte[] s) {
        if (name == 'CHAR_LENGTH') return length(s)
        int at = find(s, 0)
        if (at < 0) return 0
        int n = 1
        for (int i = 0; i < at; i++) if (starts(s[i])) n++
        n
    }

    /** the function of this column, as SQL has it */
    String of(String column) { before + column + after }

    byte[] apply(byte[] s) {
        switch (name) {
            case 'LOWER': return inCase(s, false)
            case 'UPPER': return inCase(s, true)
            case 'SUBSTRING': return cut(s)
            case 'TRIM': return trimmed(s)
            case 'RIGHT': return last(s)
            case 'REPLACE': return replaced(s)
            case 'SPLIT_PART': return split(s)
            case 'FOLD': return folded(s)
        }
        throw new IllegalStateException("$name isn't a string")
    }

    /** the number of characters */
    static int length(byte[] s) {
        int n = 0
        for (int i = 0; i < s.length; i++) if (starts(s[i])) n++
        n
    }

    /** whether a byte is a character's first: the others are 10xxxxxx */
    private static boolean starts(byte b) { (b & 0xC0) != 0x80 }

    private byte[] cut(byte[] s) {
        int start = -1, end = s.length
        long n = 0
        for (int i = 0; i < s.length; i++) {
            if (!starts(s[i])) continue
            n++
            if (n >= to) { end = i; break }
            if (n == from) start = i
        }
        start < 0 ? new byte[0] : start == 0 && end == s.length ? s : Arrays.copyOfRange(s, start, end)
    }

    private byte[] trimmed(byte[] s) {
        int start = 0, end = s.length, n = pad.length
        if (leading) while (end - start >= n && Arrays.equals(s, start, start + n, pad, 0, n)) start += n
        if (trailing) while (end - start >= n && Arrays.equals(s, end - n, end, pad, 0, n)) end -= n
        start == 0 && end == s.length ? s : Arrays.copyOfRange(s, start, end)
    }

    private byte[] last(byte[] s) {
        if (from == 0) return new byte[0]
        long n = 0
        for (int i = s.length - 1; i > 0; i--) if (starts(s[i]) && ++n == from) return Arrays.copyOfRange(s, i, s.length)
        s
    }

    /** where the string looked for next is, from this byte on, or -1: in UTF-8 it can't be found inside a character */
    private int find(byte[] s, int start) {
        byte[] p = pad
        int n = p.length
        if (n == 0) return start
        byte first = p[0]
        for (int i = start; i <= s.length - n; i++) {
            if (s[i] != first) continue
            int k = 1
            while (k < n && s[i + k] == p[k]) k++
            if (k == n) return i
        }
        -1
    }

    private byte[] replaced(byte[] s) {
        int at = pad.length == 0 ? -1 : find(s, 0)
        if (at < 0) return s
        def out = new ByteArrayOutputStream(s.length + with.length)
        int done = 0
        while (at >= 0) {
            out.write(s, done, at - done)
            out.write(with, 0, with.length)
            done = at + pad.length
            at = find(s, done)
        }
        out.write(s, done, s.length - done)
        out.toByteArray()
    }

    private byte[] split(byte[] s) {
        long want = from
        if (pad.length == 0) return want == 1 || want == -1 ? s : new byte[0]
        if (want < 0) {
            long pieces = 1
            for (int at = find(s, 0); at >= 0; at = find(s, at + pad.length)) pieces++
            want += pieces + 1
            if (want < 1) return new byte[0]
        }
        int start = 0
        for (long i = 1; i < want; i++) {
            int at = find(s, start)
            if (at < 0) return new byte[0]
            start = at + pad.length
        }
        int end = find(s, start)
        if (end < 0) end = s.length
        start == 0 && end == s.length ? s : Arrays.copyOfRange(s, start, end)
    }

    private static byte[] folded(byte[] s) {
        for (byte b : s) {
            if (b >= 0) continue
            def out = new StringBuilder()
            new String(s, StandardCharsets.UTF_8).codePoints().forEach { int c -> out.appendCodePoint(Character.toLowerCase(Character.toUpperCase(c))) }
            return utf8(out.toString())
        }
        inCase(s, false)
    }

    /** ASCII a byte at a time; anything else as java.lang.String does it, by Unicode's rules whatever the machine's locale */
    private static byte[] inCase(byte[] s, boolean upper) {
        int first = upper ? 97 : 65
        byte[] to = null
        for (int i = 0; i < s.length; i++) {
            int b = s[i]
            if (b < 0) {
                String t = new String(s, StandardCharsets.UTF_8)
                return (upper ? t.toUpperCase(Locale.ROOT) : t.toLowerCase(Locale.ROOT)).getBytes(StandardCharsets.UTF_8)
            }
            if (b >= first && b < first + 26) {
                if (to == null) to = s.clone()
                to[i] = (byte) (b ^ 32)
            }
        }
        to == null ? s : to
    }
}
