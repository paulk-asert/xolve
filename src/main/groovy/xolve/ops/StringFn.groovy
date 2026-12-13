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
    /** LOWER, UPPER, SUBSTRING, TRIM or CHAR_LENGTH */
    final String name
    private final String before, after    // how it is written, around the column
    private final long from, to           // SUBSTRING: characters [from, to), counted from 1
    private final boolean leading, trailing
    private final byte[] pad              // TRIM: the character taken off

    private StringFn(String name, String before, String after = ')', long from = 1, long to = Long.MAX_VALUE, boolean leading = false, boolean trailing = false, byte[] pad = null) {
        this.name = name
        this.before = before
        this.after = after
        this.from = from
        this.to = to
        this.leading = leading
        this.trailing = trailing
        this.pad = pad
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

    /** whether the value is a whole number ({@link #length}) rather than a string ({@link #apply}) */
    boolean isWhole() { name == 'CHAR_LENGTH' }

    /** the function of this column, as SQL has it */
    String of(String column) { before + column + after }

    byte[] apply(byte[] s) {
        switch (name) {
            case 'LOWER': return inCase(s, false)
            case 'UPPER': return inCase(s, true)
            case 'SUBSTRING': return cut(s)
            case 'TRIM': return trimmed(s)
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
