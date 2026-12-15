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
package xolve.datafusion

import groovy.transform.CompileStatic
import xolve.Query
import xolve.expr.Arith
import xolve.expr.Call
import xolve.expr.Case
import xolve.expr.Cast
import xolve.expr.Cmp
import xolve.expr.Col
import xolve.expr.Expr
import xolve.expr.IsNull
import xolve.expr.Lit
import xolve.expr.Logic
import xolve.expr.Not
import xolve.expr.PredLit
import xolve.ops.HashAggregate

/**
 * A Xolve query as DataFusion SQL over a table of its files, for when DataFusion is to run it itself (see
 * {@link XolveTables#register}): filters, projections and a GROUP BY with SUM, COUNT, AVG, MIN and MAX, over
 * columns, numbers, arithmetic, comparisons, AND, OR, NOT, IS NULL, CASE, casts between numbers and the math
 * functions both have. Anything else is {@link Unsupported}, with the reason, and the query stays with Xolve.
 * Division is SQL's, as Xolve's: by zero it is NULL; and in double, as Xolve computes a quotient.
 */
@CompileStatic
class DataFusionSql {
    static class Unsupported extends RuntimeException {
        Unsupported(String why) { super(why) }
    }

    /** Xolve's functions that DataFusion has, by DataFusion's name */
    static final Map<String, String> FUNCTIONS = [sqrt: 'sqrt', abs: 'abs', exp: 'exp', ln: 'ln', log: 'ln', floor: 'floor', ceil: 'ceil',
                                                  sin: 'sin', cos: 'cos', tan: 'tan', tanh: 'tanh', asin: 'asin', acos: 'acos', atan: 'atan',
                                                  atan2: 'atan2', pow: 'power', least: 'least', greatest: 'greatest', sign: 'signum', log10: 'log10']

    static final Map<String, String> CASTS = [int: 'INT', long: 'BIGINT', float: 'REAL', double: 'DOUBLE']

    /** the query's steps over {@code table}, as one statement */
    static String sql(Query query, String table) {
        String from = quote(table)
        String current = "SELECT * FROM $from"
        int n = 0
        for (Map<String, Object> step : query.stepList) {
            String inner = "(${current}) AS t${n++}"
            switch (step.kind) {
                case 'filter':
                    current = "SELECT * FROM $inner WHERE ${expr((Expr) step.expr)}"
                    break
                case 'project':
                    def exprs = (Map<String, Expr>) step.exprs
                    current = "SELECT ${exprs.collect { String k, Expr e -> "${expr(e)} AS ${quote(k)}" }.join(', ')} FROM $inner"
                    break
                case 'aggregate':
                    def keys = (List<String>) step.keys
                    def aggs = (List<HashAggregate.Agg>) step.aggs
                    List<String> out = keys.collect { quote(it) } + aggs.collect { agg(it) }
                    current = "SELECT ${out.join(', ')} FROM $inner" + (keys ? " GROUP BY ${keys.collect { quote(it) }.join(', ')}" : '')
                    break
                default:
                    throw new Unsupported("a ${step.kind} step")
            }
        }
        def wanted = query.wanted
        if (wanted != null && !query.aggregate && !query.stepList.any { it.kind == 'project' }) {
            current = "SELECT ${wanted.collect { quote(it) }.join(', ')} FROM (${current}) AS t${n}"
        }
        current
    }

    static String agg(HashAggregate.Agg a) {
        String alias = quote(a.alias)
        switch (a.fn) {
            case HashAggregate.Fn.COUNT_STAR: return "COUNT(*) AS $alias"
            case HashAggregate.Fn.COUNT: return "COUNT(${quote(a.column)}) AS $alias"
            case HashAggregate.Fn.SUM:
            case HashAggregate.Fn.AVG:
            case HashAggregate.Fn.MIN:
            case HashAggregate.Fn.MAX: return "${a.fn}(${quote(a.column)}) AS $alias"
            default: throw new Unsupported("the aggregate ${a.fn}")
        }
    }

    static String expr(Expr e) {
        if (e instanceof Col) return quote(((Col) e).name)
        if (e instanceof Lit) return literal((Lit) e)
        if (e instanceof PredLit) return ((PredLit) e).value == null ? 'CAST(NULL AS BOOLEAN)' : ((PredLit) e).value.toString().toUpperCase()
        if (e instanceof Arith) {
            def a = (Arith) e
            switch (a.op) {
                case '+': case '-': case '*': return "(${expr(a.left)} ${a.op} ${expr(a.right)})"
                case '/': return "(CAST(${expr(a.left)} AS DOUBLE) / NULLIF(CAST(${expr(a.right)} AS DOUBLE), 0))"
                default: throw new Unsupported("the operator ${a.op}")
            }
        }
        if (e instanceof Cmp) {
            def c = (Cmp) e
            if (c.totalOrder) throw new Unsupported("a comparison in Spark's order of NaN")
            String op = ['==': '=', '!=': '<>', '>': '>', '>=': '>=', '<': '<', '<=': '<='][c.op]
            if (op == null) throw new Unsupported("the comparison ${c.op}")
            return "(${expr(c.left)} $op ${expr(c.right)})"
        }
        if (e instanceof Logic) {
            def l = (Logic) e
            if (!(l.op in ['and', 'or'])) throw new Unsupported("the operator ${l.op}")
            return "(${expr(l.left)} ${l.op.toUpperCase()} ${expr(l.right)})"
        }
        if (e instanceof Not) return "(NOT ${expr(((Not) e).operand)})"
        if (e instanceof IsNull) return "(${expr(((IsNull) e).operand)} IS ${((IsNull) e).negated ? 'NOT ' : ''}NULL)"
        if (e instanceof Cast) {
            def c = (Cast) e
            String type = CASTS[c.type]
            if (type == null) throw new Unsupported("a cast to ${c.type}")
            return "CAST(${expr(c.operand)} AS $type)"
        }
        if (e instanceof Call) {
            def c = (Call) e
            String name = FUNCTIONS[c.function]
            if (name == null) throw new Unsupported("the function ${c.function.toUpperCase()}")
            return "$name(${c.args.collect { expr(it) }.join(', ')})"
        }
        if (e instanceof Case) {
            def c = (Case) e
            def whens = (0..<c.conditions.size()).collect { int i -> "WHEN ${expr(c.conditions[i])} THEN ${expr(c.values[i])}" }
            return "(CASE ${whens.join(' ')}${c.otherwise != null ? " ELSE ${expr(c.otherwise)}" : ''} END)"
        }
        throw new Unsupported("an expression of kind ${e.getClass().simpleName}")
    }

    private static String literal(Lit l) {
        if (l.value == null) return 'NULL'
        double d = l.value.doubleValue()
        if (Double.isNaN(d) || Double.isInfinite(d)) throw new Unsupported("the constant ${l.value}")
        switch (l.type) {
            case 'int': return "CAST(${l.value.intValue()} AS INT)"
            case 'long': return "CAST(${l.value.longValue()} AS BIGINT)"
            case 'double': return "CAST(${new BigDecimal(l.value.toString()).toPlainString()} AS DOUBLE)"
            default: return "CAST(${new BigDecimal(Float.toString(l.value.floatValue())).toPlainString()} AS REAL)"   // a FLOAT, as Xolve has it
        }
    }

    static String quote(String identifier) { '"' + identifier.replace('"', '""') + '"' }
}
