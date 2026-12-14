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
package xolve.orc

import groovy.transform.CompileStatic
import org.apache.hadoop.hive.ql.io.sarg.PredicateLeaf
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument
import org.apache.hadoop.hive.ql.io.sarg.SearchArgumentFactory
import org.apache.orc.TypeDescription
import xolve.expr.*

/**
 * Xolve's filter as an ORC SearchArgument, so ORC's reader skips stripes and row groups whose
 * statistics rule it out. ORC returns every row of what it keeps and Xolve applies its filter to
 * them, so the search argument may keep more than the filter (a superset), never less.
 * <p>
 * What is pushed: comparisons of an INT, FLOAT, DOUBLE or DATE column with a literal, AND, OR, NOT,
 * IS [NOT] NULL. Literals are passed as Xolve compares them (a FLOAT column against 0.1 is compared
 * with the float nearest 0.1, not the double), and INT columns only against INT literals or
 * integral float literals below 2^24 (exact in float, so the float comparison selects the same rows). Within an
 * AND, what translates is pushed and the rest left to Xolve; an OR is pushed only whole. NOT (and
 * !=) is pushed only over exact predicates (INT comparisons, null checks): ORC's float statistics
 * may leave NaN out, and while Xolve's x &gt; c, x &lt; c and x = c are false for NaN (so skipping a
 * group on its other values is safe), NOT (x &lt; c) and x != c are true for NaN, and skipping could
 * drop those rows. Spark's total-order comparisons (NaN above everything) are not pushed.
 */
@CompileStatic
class OrcFilters {
    /** a translated predicate: how to add it to a builder, and whether it is exact */
    @CompileStatic
    private static class Node {
        Closure apply
        boolean exact
    }

    /** the search argument for a filter, or null if no part of it can be pushed */
    static SearchArgument toSarg(Expr filter, Map<String, TypeDescription.Category> types) {
        Node n = translate(filter, types)
        if (n == null) return null
        def b = SearchArgumentFactory.newBuilder()
        n.apply.call(b)
        b.build()
    }

    private static Node node(boolean exact, Closure apply) { new Node(apply: apply, exact: exact) }

    private static Node translate(Expr e, Map<String, TypeDescription.Category> types) {
        if (e instanceof Logic) {
            def g = (Logic) e
            Node l = translate(g.left, types), r = translate(g.right, types)
            if (g.op == 'and') {
                if (l == null) return r
                if (r == null) return l
                return node(l.exact && r.exact) { SearchArgument.Builder b -> b.startAnd(); l.apply.call(b); r.apply.call(b); b.end() }
            }
            if (l == null || r == null) return null
            return node(l.exact && r.exact) { SearchArgument.Builder b -> b.startOr(); l.apply.call(b); r.apply.call(b); b.end() }
        }
        if (e instanceof Not) {
            Node inner = translate(((Not) e).operand, types)
            if (inner == null || !inner.exact || !complete(((Not) e).operand, types)) return null
            return node(true) { SearchArgument.Builder b -> b.startNot(); inner.apply.call(b); b.end() }
        }
        if (e instanceof IsNull) {
            def n = (IsNull) e
            if (!(n.operand instanceof Col)) return null
            String col = ((Col) n.operand).name
            def type = leafType(types[col])
            if (type == null) return null
            if (n.negated) return node(true) { SearchArgument.Builder b -> b.startNot().isNull(col, type).end() }
            return node(true) { SearchArgument.Builder b -> b.isNull(col, type) }
        }
        if (e instanceof Cmp) return comparison((Cmp) e, types)
        null
    }

    /** whether translate keeps every part of e (no conjunct of an AND left to Xolve) */
    private static boolean complete(Expr e, Map<String, TypeDescription.Category> types) {
        if (e instanceof Logic) return complete(((Logic) e).left, types) && complete(((Logic) e).right, types)
        if (e instanceof Not) return complete(((Not) e).operand, types)
        translate(e, types) != null
    }

    private static PredicateLeaf.Type leafType(TypeDescription.Category c) {
        switch (c) {
            case TypeDescription.Category.INT: return PredicateLeaf.Type.LONG
            case TypeDescription.Category.DATE: return PredicateLeaf.Type.DATE
            case TypeDescription.Category.FLOAT:
            case TypeDescription.Category.DOUBLE: return PredicateLeaf.Type.FLOAT
            default: return null
        }
    }

    private static final Map<String, String> FLIPPED = ['<': '>', '<=': '>=', '>': '<', '>=': '<=', '==': '==', '!=': '!=']

    private static Node comparison(Cmp c, Map<String, TypeDescription.Category> types) {
        Expr l = c.left, r = c.right
        String op = c.op
        if (l instanceof Lit && r instanceof Col) { Expr t = l; l = r; r = t; op = FLIPPED[op] }
        if (!(l instanceof Col) || !(r instanceof Lit) || op == null) return null
        String col = ((Col) l).name
        def lit = (Lit) r
        if (lit.value == null) return null
        def category = types[col]
        Object value
        boolean exact
        if (category == TypeDescription.Category.INT) {
            // Xolve compares an INT column with a float literal in float. For an integral literal L
            // with |L| < 2^24 that selects the same rows as comparing exactly: L is a float, and
            // rounding to float keeps order, so x > L (x >= L + 1) stays (float) x >= L + 1 > L
            double d = lit.value.doubleValue()
            if (lit.type != 'int' && (d != Math.rint(d) || Math.abs(d) >= (1 << 24))) return null
            value = (Long) lit.value.longValue()
            exact = true
        } else if (category == TypeDescription.Category.DATE) {
            // a day count. ORC takes dates as java.sql.Date, whose calendar changes in 1582
            if (lit.type != 'int') return null
            def day = java.time.LocalDate.ofEpochDay(lit.value.longValue())
            if (day.year < 1583 || day.year > 9999) return null
            value = java.sql.Date.valueOf(day)
            exact = true
        } else if (category == TypeDescription.Category.FLOAT || category == TypeDescription.Category.DOUBLE) {
            if (c.totalOrder) return null
            // as Xolve compares: in float unless the column or the literal is double
            boolean inDouble = category == TypeDescription.Category.DOUBLE || lit.type == 'double'
            double v = inDouble ? lit.inDouble() : (double) lit.value.floatValue()
            if (Double.isNaN(v)) return null
            value = (Double) v
            exact = false
            if (op == '!=') return null   // NaN != c is true
        } else {
            return null
        }
        def type = leafType(category)
        switch (op) {
            case '<': return node(exact) { SearchArgument.Builder b -> b.lessThan(col, type, value) }
            case '<=': return node(exact) { SearchArgument.Builder b -> b.lessThanEquals(col, type, value) }
            case '==': return node(exact) { SearchArgument.Builder b -> b.equals(col, type, value) }
            // x > c as NOT (x <= c): for NaN both of Xolve's x > c and x <= c are false, and NOT gives
            // true, so ORC keeps such rows: a superset, as needed
            case '>': return node(exact) { SearchArgument.Builder b -> b.startNot().lessThanEquals(col, type, value).end() }
            case '>=': return node(exact) { SearchArgument.Builder b -> b.startNot().lessThan(col, type, value).end() }
            case '!=': return node(exact) { SearchArgument.Builder b -> b.startNot().equals(col, type, value).end() }
        }
        null
    }
}
