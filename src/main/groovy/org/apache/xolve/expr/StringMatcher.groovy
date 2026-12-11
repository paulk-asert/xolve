package org.apache.xolve.expr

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
    private final byte[][] values
    private final Pattern like

    StringMatcher(StrPred pred) {
        this.pred = pred
        values = pred.values.collect { it.getBytes(StandardCharsets.UTF_8) } as byte[][]
        like = pred.op == 'like' ? likePattern(pred.values[0]) : null
        if (!(pred.op in ['==', '!=', '<', '<=', '>', '>=', 'in', 'like', 'isnull', 'isnotnull'])) {
            throw new IllegalArgumentException("not a string predicate: $pred.op")
        }
    }

    /** the predicate for these bytes (null: a NULL value): TRUE, FALSE or (null) NULL */
    Boolean test(byte[] b) {
        if (pred.op == 'isnull') return b == null
        if (pred.op == 'isnotnull') return b != null
        if (b == null) return null
        switch (pred.op) {
            case '==': return Arrays.equals(b, values[0])
            case '!=': return !Arrays.equals(b, values[0])
            case '<': return compare(b, values[0]) < 0
            case '<=': return compare(b, values[0]) <= 0
            case '>': return compare(b, values[0]) > 0
            case '>=': return compare(b, values[0]) >= 0
            case 'in':
                for (byte[] v : values) if (Arrays.equals(b, v)) return true
                return false
            case 'like': return like.matcher(new String(b, StandardCharsets.UTF_8)).matches()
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
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i)
            if (c == (char) '\\' && i + 1 < sql.length()) re.append(Pattern.quote(String.valueOf(sql.charAt(++i))))
            else if (c == (char) '%') re.append('.*')
            else if (c == (char) '_') re.append('.')
            else re.append(Pattern.quote(String.valueOf(c)))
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
