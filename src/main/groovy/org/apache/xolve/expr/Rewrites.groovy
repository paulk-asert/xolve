package org.apache.xolve.expr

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
            case IsNull: def n = (IsNull) e; return new IsNull(substitute(n.operand, columns), n.negated)
            case Call: def c = (Call) e; return new Call(c.function, c.args.collect { substitute(it, columns) }, c.type, c.model)
            case Case:
                def c = (Case) e
                return new Case(c.conditions.collect { substitute(it, columns) }, c.values.collect { substitute(it, columns) },
                        c.otherwise == null ? null : substitute(c.otherwise, columns))
            case JoinMatch: def m = (JoinMatch) e; return new JoinMatch(m.table, substitute(m.key, columns))
            case JoinValue: def j = (JoinValue) e; return new JoinValue(j.table, substitute(j.key, columns), j.column)
            case SpatialRelate: def sr = (SpatialRelate) e; return new SpatialRelate(sr.op, substitute(sr.x, columns), substitute(sr.y, columns), sr.shape)
            case VectorSimilarity:
                def vs = (VectorSimilarity) e
                def c = substitute(vs.column, columns)
                return c instanceof Col ? new VectorSimilarity(vs.metric, c, vs.query) : vs   // only a renamed column substitutes
        }
        throw new UnsupportedOperationException("can't rewrite $e")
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
            case Col: case Lit: case PredLit: return false
            case Cast: return hasJoin(((Cast) e).operand)
            case Arith: return hasJoin(((Arith) e).left) || hasJoin(((Arith) e).right)
            case Cmp: return hasJoin(((Cmp) e).left) || hasJoin(((Cmp) e).right)
            case Logic: return hasJoin(((Logic) e).left) || hasJoin(((Logic) e).right)
            case Not: return hasJoin(((Not) e).operand)
            case IsNull: return hasJoin(((IsNull) e).operand)
            case Call: return ((Call) e).args.any { hasJoin(it) }
            case Case:
                def c = (Case) e
                return (c.conditions + c.values).any { hasJoin(it) } || (c.otherwise != null && hasJoin(c.otherwise))
        }
        true
    }
}
