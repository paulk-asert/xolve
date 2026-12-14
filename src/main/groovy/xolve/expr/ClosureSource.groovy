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

/**
 * The source of a closure written as a Xolve expression: {@code filter { price > 20 && qty != null }}.
 *
 * <p>At run time a closure is compiled code, which Xolve can't read: it needs the expression, to prune
 * columns and row groups, fuse it into a kernel or translate it for another engine. The xolve-groovy
 * module's AST transform keeps it: at compile time it wraps each closure passed to {@code filter} or
 * as a {@code project} value in {@link #tag}, with the closure's source text and the values of the
 * locals it captures. Xolve reads the tag back ({@link #expr}); the closure itself is returned
 * unchanged, so the same call on anything else ({@code stream.filter { ... }}) behaves as before.
 *
 * <p>The tag is kept per closure object, weakly, so it goes when the closure does.
 */
@CompileStatic
final class ClosureSource {
    private ClosureSource() {}

    /** What the transform recorded about one closure. */
    @CompileStatic
    static final class Info {
        /** The body's source text, as written: parsed as the string form would be. */
        final String text
        /** The captured locals the body reads, with their values where the closure was made. */
        final Map<String, Object> bound
        /** Where it was written: {@code File.groovy:12}. */
        final String where
        /** Why the body isn't a Xolve expression, when it isn't: reported if it reaches Xolve. */
        final String refused

        Info(String text, Map<String, Object> bound, String where, String refused) {
            this.text = text; this.bound = bound; this.where = where; this.refused = refused
        }
    }

    private static final Map<Closure, Info> TAGS = Collections.synchronizedMap(new WeakHashMap<Closure, Info>())

    /** Called by code the xolve-groovy transform generates; returns the closure unchanged. */
    static <C extends Closure> C tag(C closure, String text, Map<String, Object> bound, String where, String refused) {
        TAGS.put(closure, new Info(text, bound ?: [:], where, refused))
        closure
    }

    static Info of(Closure closure) { TAGS.get(closure) }

    /**
     * The expression of a closure the transform replaced outright: one in a chain that plainly is a
     * Xolve query, which never runs as a closure, so statically compiled code doesn't type-check its
     * columns as variables.
     */
    static Expr expr(String text, Map<String, Object> bound, String where) {
        try {
            ExprParser.parse(text, bound ?: [:])
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("$where: ${e.message}", e)
        }
    }

    /**
     * The values for a closure's names, where the closure was written in a script: its captured
     * locals, plus those of its other names that are the script's binding variables, as Groovy would
     * read them ({@code min = 20; filter { price > min }}, and every variable of a notebook cell).
     * The rest are columns.
     */
    static Map<String, Object> bind(Map<String, Object> captured, Object owner, List<String> names) {
        if (!(owner instanceof Script)) return captured
        def binding = ((Script) owner).binding
        Map<String, Object> out = new LinkedHashMap<>(captured)
        for (String n : names) if (!out.containsKey(n) && binding.hasVariable(n)) out[n] = binding.getVariable(n)
        out
    }

    /** The closure's expression, or why there isn't one. */
    static Expr expr(Closure closure) {
        def info = of(closure)
        if (info == null) {
            throw new IllegalArgumentException('A closure reached Xolve without its source: compile it with xolve-groovy ' +
                'on the compile classpath (its AST transform keeps the source), or pass the expression as a string')
        }
        if (info.refused) throw new IllegalArgumentException("${info.where}: ${info.refused}")
        expr(info.text, info.bound, info.where)
    }
}
