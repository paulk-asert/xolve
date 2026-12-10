package org.apache.xolve.springai

import groovy.transform.CompileStatic
import org.apache.xolve.expr.Cmp
import org.apache.xolve.expr.Col
import org.apache.xolve.expr.Expr
import org.apache.xolve.expr.IsNull
import org.apache.xolve.expr.Lit
import org.apache.xolve.expr.Logic
import org.apache.xolve.expr.Not
import org.apache.xolve.expr.PredLit
import org.springframework.ai.vectorstore.filter.Filter

/**
 * Spring AI's portable filter expressions as Xolve's: what a kernel then evaluates, fused with the
 * similarity score. Keys are the store's declared metadata fields; a string field compares by its
 * dictionary code (equality and IN only), a boolean as 0 or 1. Anything else is refused, with the
 * reason, rather than evaluated differently.
 */
@CompileStatic
class FilterExpressions {
    static final Map<Filter.ExpressionType, String> COMPARISONS = [(Filter.ExpressionType.EQ) : '==', (Filter.ExpressionType.NE): '!=',
                                                                  (Filter.ExpressionType.GT) : '>', (Filter.ExpressionType.GTE): '>=',
                                                                  (Filter.ExpressionType.LT) : '<', (Filter.ExpressionType.LTE): '<=']

    static Expr toXolve(Filter.Operand operand, XolveVectorStore store) {
        switch (operand) {
            case Filter.Group: return toXolve(((Filter.Group) operand).content(), store)
            case Filter.Expression:
                def e = (Filter.Expression) operand
                switch (e.type()) {
                    case Filter.ExpressionType.AND: return new Logic('and', toXolve(e.left(), store), toXolve(e.right(), store))
                    case Filter.ExpressionType.OR: return new Logic('or', toXolve(e.left(), store), toXolve(e.right(), store))
                    case Filter.ExpressionType.NOT: return new Not(toXolve(e.left(), store))
                    case Filter.ExpressionType.ISNULL: return new IsNull(column(e.left(), store), false)
                    case Filter.ExpressionType.ISNOTNULL: return new IsNull(column(e.left(), store), true)
                    case Filter.ExpressionType.IN:
                    case Filter.ExpressionType.NIN:
                        def values = ((Filter.Value) e.right()).value()
                        if (!(values instanceof Collection)) throw new IllegalArgumentException("${e.type()} needs a list: $e")
                        boolean in = e.type() == Filter.ExpressionType.IN
                        List<Expr> parts = ((Collection) values).collect { Object v -> compare(in ? '==' : '!=', e.left(), v, store) }
                        if (!parts) return new PredLit(!in)
                        return parts.tail().inject(parts.head()) { Expr a, Expr b -> (Expr) new Logic(in ? 'or' : 'and', a, b) }
                    default:
                        String op = COMPARISONS[e.type()]
                        if (op == null) throw new UnsupportedOperationException("filter ${e.type()}")
                        return compare(op, e.left(), ((Filter.Value) e.right()).value(), store)
                }
        }
        throw new IllegalArgumentException("a filter operand ${operand}")
    }

    private static String key(Filter.Operand o) {
        if (!(o instanceof Filter.Key)) throw new IllegalArgumentException("expected a metadata key, got $o")
        String k = ((Filter.Key) o).key()
        // the text parser keeps quotes around quoted keys
        k.length() > 1 && (k.startsWith("'") || k.startsWith('"')) ? k.substring(1, k.length() - 1) : k
    }

    private static Expr column(Filter.Operand o, XolveVectorStore store) {
        String k = key(o)
        if (store.fieldType(k) == null) throw new IllegalArgumentException("metadata key '$k' is not one of the store's filterable fields ${store.fields.keySet()}")
        new Col("m_$k".toString())
    }

    private static Expr compare(String op, Filter.Operand left, Object value, XolveVectorStore store) {
        String k = key(left)
        def col = column(left, store)
        String type = store.fieldType(k)
        switch (type) {
            case 'string':
                if (!(op in ['==', '!='])) throw new UnsupportedOperationException("'$k' $op: string fields compare by equality or IN only")
                return new Cmp(op, col, new Lit(store.codeOf(k, value.toString()), 'int'))
            case 'boolean':
                if (!(value instanceof Boolean)) throw new IllegalArgumentException("'$k' is boolean, compared with $value")
                return new Cmp(op, col, new Lit(((Boolean) value) ? 1 : 0, 'int'))
            case 'int':
                if (!(value instanceof Number)) throw new IllegalArgumentException("'$k' is a number, compared with $value")
                return value instanceof Integer || value instanceof Long && ((Long) value).longValue() == ((Long) value).intValue()
                        ? new Cmp(op, col, new Lit(((Number) value).intValue(), 'int'))
                        : new Cmp(op, col, new Lit(((Number) value).doubleValue(), 'double'))
            default:
                if (!(value instanceof Number)) throw new IllegalArgumentException("'$k' is a number, compared with $value")
                return new Cmp(op, col, new Lit(((Number) value).doubleValue(), 'double'))
        }
    }
}
