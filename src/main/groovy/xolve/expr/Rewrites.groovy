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

/** Structural rewrites of expressions, for the planner. */
@CompileStatic
class Rewrites {
    /** e with each column named in {@code columns} replaced by its expression */
    static Expr substitute(Expr e, Map<String, Expr> columns) {
        switch (e) {
            case Col: return columns[((Col) e).name] ?: e
            case Lit: case PredLit: return e
            case Cast: def c = (Cast) e; return new Cast(substitute(c.operand, columns), c.type)
            case Arith: def a = (Arith) e; return new Arith(a.op, substitute(a.left, columns), substitute(a.right, columns))
            case Cmp: def c = (Cmp) e; return new Cmp(c.op, substitute(c.left, columns), substitute(c.right, columns), c.totalOrder)
            case Logic: def g = (Logic) e; return new Logic(g.op, substitute(g.left, columns), substitute(g.right, columns))
            case Not: return new Not(substitute(((Not) e).operand, columns))
            case IsNull:
                def n = (IsNull) e
                def of = n.operand instanceof Col ? columns[((Col) n.operand).name] : null
                if (isJoinedString(of)) return joinedTest(new StrPred('', n.negated ? 'isnotnull' : 'isnull', []), (JoinValue) of)
                return new IsNull(substitute(n.operand, columns), n.negated)
            case Call: def c = (Call) e; return new Call(c.function, c.args.collect { substitute(it, columns) }, c.type, c.model)
            case DateFn: return ((DateFn) e).over(((DateFn) e).args.collect { substitute(it, columns) })
            case LongArith: def a = (LongArith) e; return new LongArith(a.op, substitute(a.left, columns), substitute(a.right, columns))
            case FloorDiv: def d = (FloorDiv) e; return new FloorDiv(substitute(d.operand, columns), d.by)
            case ClockOffset: return ((ClockOffset) e).over(substitute(((ClockOffset) e).operand, columns))
            case Case:
                def c = (Case) e
                return new Case(c.conditions.collect { substitute(it, columns) }, c.values.collect { substitute(it, columns) },
                        c.otherwise == null ? null : substitute(c.otherwise, columns))
            case StrPred:
                // a string predicate reads a column by name: a renamed column renames it
                def sp = (StrPred) e
                def to = columns[sp.column]
                if (to == null) return e
                if (to instanceof Col) return new StrPred(((Col) to).name, sp.op, sp.values)
                if (isJoinedString(to)) return joinedTest(sp, (JoinValue) to)
                throw new UnsupportedOperationException("a string predicate over a computed value: $e with ${sp.column} = $to")
            case JoinMatch: def m = (JoinMatch) e; return new JoinMatch(m.table, substitute(m.key, columns))
            case JoinValue: def j = (JoinValue) e; return new JoinValue(j.table, substitute(j.key, columns), j.column)
            case SpatialRelate: def sr = (SpatialRelate) e; return new SpatialRelate(sr.op, substitute(sr.x, columns), substitute(sr.y, columns), sr.shape)
            case VectorSimilarity:
                def vs = (VectorSimilarity) e
                def c = substitute(vs.column, columns)
                return c instanceof Col ? new VectorSimilarity(vs.metric, c, vs.query, vs.dialect) : vs   // only a renamed column substitutes
        }
        throw new UnsupportedOperationException("can't rewrite $e")
    }

    private static boolean isJoinedString(Expr e) { e instanceof JoinValue && ((JoinValue) e).table.column(((JoinValue) e).column).type == 'string' }

    /**
     * A test of a string column that a join brings in, for a kernel: the join's table holds the test's answer for each of its rows. A
     * row that the join finds no match for has NULL there, so that IS NULL is true of it and any other test is NULL.
     */
    private static Expr joinedTest(StrPred test, JoinValue of) {
        Expr yes = new Cmp('==', new JoinValue(of.table, of.key, of.table.tested(new StrPred(of.column, test.op, test.values))), new Lit(1, 'int'))
        switch (test.op) {
            case 'isnull': return new Logic('or', new Not(new JoinMatch(of.table, of.key)), yes)
            case 'isnotnull': return new Logic('and', new JoinMatch(of.table, of.key), yes)
            default: return yes
        }
    }

    /**
     * e rebuilt bottom-up: each node is first offered to {@code f}; a non-null answer replaces it
     * (its children aren't visited), null keeps it and its children are rewritten.
     */
    static Expr transform(Expr e, java.util.function.Function<Expr, Expr> f) {
        def r = f.apply(e)
        if (r != null) return r
        switch (e) {
            case Cast: def c = (Cast) e; return new Cast(transform(c.operand, f), c.type)
            case Arith: def a = (Arith) e; return new Arith(a.op, transform(a.left, f), transform(a.right, f))
            case Cmp: def c = (Cmp) e; return new Cmp(c.op, transform(c.left, f), transform(c.right, f), c.totalOrder)
            case Logic: def g = (Logic) e; return new Logic(g.op, transform(g.left, f), transform(g.right, f))
            case Not: return new Not(transform(((Not) e).operand, f))
            case IsNull: def n = (IsNull) e; return new IsNull(transform(n.operand, f), n.negated)
            case Call: def c = (Call) e; return new Call(c.function, c.args.collect { transform(it, f) }, c.type, c.model)
            case DateFn: return ((DateFn) e).over(((DateFn) e).args.collect { transform(it, f) })
            case LongArith: def a = (LongArith) e; return new LongArith(a.op, transform(a.left, f), transform(a.right, f))
            case FloorDiv: def d = (FloorDiv) e; return new FloorDiv(transform(d.operand, f), d.by)
            case ClockOffset: return ((ClockOffset) e).over(transform(((ClockOffset) e).operand, f))
            case Case:
                def c = (Case) e
                return new Case(c.conditions.collect { transform(it, f) }, c.values.collect { transform(it, f) },
                        c.otherwise == null ? null : transform(c.otherwise, f))
            case JoinMatch: def m = (JoinMatch) e; return new JoinMatch(m.table, transform(m.key, f))
            case JoinValue: def j = (JoinValue) e; return new JoinValue(j.table, transform(j.key, f), j.column)
        }
        e   // leaves, and nodes whose children are columns only
    }

    /** the conjuncts of an AND tree */
    static List<Expr> conjuncts(Expr e) {
        e instanceof Logic && ((Logic) e).op == 'and' ? conjuncts(((Logic) e).left) + conjuncts(((Logic) e).right) : [e]
    }

    /** the AND of these, or null if there are none */
    static Expr and(List<Expr> es) {
        es ? es.tail().inject(es.head()) { Expr a, Expr b -> (Expr) new Logic('and', a, b) } : null
    }

    /** whether e reads a join's build side */
    static boolean hasJoin(Expr e) {
        switch (e) {
            case JoinMatch: case JoinValue: return true
            case SpatialRelate: return hasJoin(((SpatialRelate) e).x) || hasJoin(((SpatialRelate) e).y)
            case VectorSimilarity: return false
            case Col: case Lit: case PredLit: case StrPred: return false
            case Cast: return hasJoin(((Cast) e).operand)
            case Arith: return hasJoin(((Arith) e).left) || hasJoin(((Arith) e).right)
            case Cmp: return hasJoin(((Cmp) e).left) || hasJoin(((Cmp) e).right)
            case Logic: return hasJoin(((Logic) e).left) || hasJoin(((Logic) e).right)
            case Not: return hasJoin(((Not) e).operand)
            case IsNull: return hasJoin(((IsNull) e).operand)
            case Call: return ((Call) e).args.any { hasJoin(it) }
            case DateFn: return ((DateFn) e).args.any { hasJoin(it) }
            case LongArith: return hasJoin(((LongArith) e).left) || hasJoin(((LongArith) e).right)
            case FloorDiv: return hasJoin(((FloorDiv) e).operand)
            case ClockOffset: return hasJoin(((ClockOffset) e).operand)
            case Case:
                def c = (Case) e
                return (c.conditions + c.values).any { hasJoin(it) } || (c.otherwise != null && hasJoin(c.otherwise))
        }
        true
    }
}
