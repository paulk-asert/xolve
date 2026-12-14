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
package xolve.jitsql

import groovy.transform.CompileStatic
import org.apache.calcite.avatica.util.TimeUnitRange
import org.apache.calcite.plan.RelOptUtil
import org.apache.calcite.rel.RelNode
import org.apache.calcite.rel.core.Aggregate
import org.apache.calcite.rel.core.Filter
import org.apache.calcite.rel.core.Join
import org.apache.calcite.rel.core.JoinRelType
import org.apache.calcite.rel.core.Project
import org.apache.calcite.rel.core.TableScan
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rex.RexCall
import org.apache.calcite.rex.RexInputRef
import org.apache.calcite.rex.RexLiteral
import org.apache.calcite.rex.RexNode
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.type.SqlTypeName
import xolve.sql.RexToXolve
import xolve.sql.XolveSql

/**
 * What jitSQL may be handed: only what it and Xolve SQL give the same answer to. jitSQL refuses much by itself,
 * but some things it takes mean something else there (a division by 0 is NULL, the columns of two tables
 * must not share a name), so this is a list of what is allowed, and all else is refused. It also finds the columns
 * of each table that are read.
 */
@CompileStatic
class Gate {
    static final Set<SqlTypeName> WHOLE = EnumSet.of(SqlTypeName.TINYINT, SqlTypeName.SMALLINT, SqlTypeName.INTEGER, SqlTypeName.BIGINT)
    private static final Set<SqlKind> OPERATORS = EnumSet.of(SqlKind.EQUALS, SqlKind.NOT_EQUALS, SqlKind.LESS_THAN, SqlKind.LESS_THAN_OR_EQUAL,
            SqlKind.GREATER_THAN, SqlKind.GREATER_THAN_OR_EQUAL, SqlKind.AND, SqlKind.OR, SqlKind.NOT, SqlKind.IS_NULL, SqlKind.IS_NOT_NULL,
            SqlKind.PLUS, SqlKind.MINUS, SqlKind.TIMES, SqlKind.MINUS_PREFIX, SqlKind.SEARCH, SqlKind.LIKE, SqlKind.CASE, SqlKind.CAST, SqlKind.EXTRACT)

    /** the columns read, by table, in the table's order */
    final Map<String, SortedSet<Integer>> read = [:]
    private final Map<String, RelDataType> rows = [:]

    static Gate of(Aggregate a) {
        def gate = new Gate()
        gate.aggregate(a)
        if (XolveSql.conditionsToKeep(a)) throw no("a condition that Calcite's simplifier, which jitSQL uses, can get wrong")
        Map<String, String> owner = [:]
        gate.read.each { String table, SortedSet<Integer> columns ->
            columns.each { int c ->
                String name = gate.rows[table].fieldNames[c], other = owner.put(name, table)
                if (other != null) throw no("both $other and $table have a column $name")
            }
        }
        gate
    }

    /** the columns read of a table, by name, with their types */
    Map<String, RelDataType> columns(String table) {
        read[table].collectEntries { int c -> [rows[table].fieldNames[c], rows[table].fieldList[c].type] } as Map<String, RelDataType>
    }

    static RexToXolve.Refused no(Object reason) { new RexToXolve.Refused(reason.toString()) }

    private void aggregate(Aggregate a) {
        if (a.groupSets.size() != 1) throw no('GROUPING SETS')
        Set<Integer> needed = new TreeSet<>(a.groupSet.asList())
        a.aggCallList.each {
            if (it.distinct || it.filterArg >= 0) throw no(it)
            needed.addAll(it.argList)
            if (!(it.aggregation.kind in [SqlKind.COUNT, SqlKind.SUM, SqlKind.SUM0, SqlKind.AVG, SqlKind.MIN, SqlKind.MAX])) throw no(it)
            def of = it.argList ? a.input.rowType.fieldList[it.argList[0]].type : null
            boolean takes = it.aggregation.kind == SqlKind.COUNT || number(of) || it.aggregation.kind in [SqlKind.MIN, SqlKind.MAX] && of.sqlTypeName == SqlTypeName.DATE
            if (!takes) throw no("$it of a $of")
        }
        visit(a.input, needed)
    }

    private void visit(RelNode rel, Set<Integer> needed) {
        needed.each { type(rel.rowType.fieldList[it].type, rel.rowType.fieldNames[it]) }
        switch (rel) {
            case TableScan:
                def names = ((TableScan) rel).table.qualifiedName
                // a catalog's table, which one registered under its last name mustn't stand in for
                if (names.size() > 1) throw no("${names.join('.')} is a catalog's table")
                String table = names.last()
                rows[table] = rel.rowType
                read.computeIfAbsent(table) { new TreeSet<Integer>() }.addAll(needed)
                break
            case Filter:
                visit(((Filter) rel).input, refs([((Filter) rel).condition], needed))
                break
            case Project:
                visit(((Project) rel).input, refs(needed.collect { ((Project) rel).projects[it] }, []))
                break
            case Join:
                def j = (Join) rel
                // an outer join's other side is NULL where nothing matches, and 0 in jitSQL's kernels
                if (!(j.joinType in [JoinRelType.INNER, JoinRelType.SEMI, JoinRelType.ANTI])) throw no("a $j.joinType join")
                def info = j.analyzeCondition()
                if (info.leftKeys.isEmpty()) throw no('a join without an equality condition')
                (0..<info.leftKeys.size()).each { int k ->
                    [j.left.rowType.fieldList[info.leftKeys[k]], j.right.rowType.fieldList[info.rightKeys[k]]].each {
                        if (!(it.type.sqlTypeName in WHOLE)) throw no("a join on $it.name, a $it.type")
                    }
                }
                int left = j.left.rowType.fieldCount
                def all = refs([j.condition], needed)
                visit(j.left, all.findAll { it < left } as Set<Integer>)
                visit(j.right, all.findAll { it >= left }.collect { it - left } as Set<Integer>)
                break
            case Aggregate:
                // the distinct values an IN (SELECT ...) joins with; with sums of its own it is Xolve's to refuse or do
                def distinct = (Aggregate) rel
                if (distinct.aggCallList || distinct.groupSets.size() != 1) throw no('an aggregate under an aggregate')
                visit(distinct.input, new TreeSet<>(distinct.groupSet.asList()))
                break
            default: throw no(rel.relTypeName)
        }
    }

    private static Set<Integer> refs(Collection<RexNode> nodes, Collection<Integer> more) {
        nodes.each { expression(it) }
        Set<Integer> all = new TreeSet<>(more)
        all.addAll(RelOptUtil.InputFinder.bits(nodes.toList(), null).asList())
        all
    }

    private static boolean number(RelDataType t) { t.sqlTypeName in WHOLE || t.sqlTypeName == SqlTypeName.DECIMAL }

    private static void type(RelDataType t, Object what) {
        if (!(number(t) || t.sqlTypeName in [SqlTypeName.DATE, SqlTypeName.VARCHAR, SqlTypeName.CHAR, SqlTypeName.BOOLEAN])) throw no("$what is a $t")
        if (t.sqlTypeName == SqlTypeName.DECIMAL && t.scale > 18) throw no("$what has $t.scale decimal places")
    }

    private static void expression(RexNode n) {
        type(n.type, n)
        switch (n) {
            case RexInputRef: return
            case RexLiteral:
                if (((RexLiteral) n).null) throw no('a NULL')
                return
            case RexCall:
                def c = (RexCall) n
                if (!(c.kind in OPERATORS)) throw no(c.operator.name)
                if (c.kind == SqlKind.EXTRACT) {
                    if (((RexLiteral) c.operands[0]).value != TimeUnitRange.YEAR || c.operands[1].type.sqlTypeName != SqlTypeName.DATE) throw no(c)
                    expression(c.operands[1])
                    return
                }
                if (c.kind == SqlKind.SEARCH) {
                    expression(c.operands[0])
                    return
                }
                if (c.kind == SqlKind.LIKE && c.operands.size() != 2) throw no('LIKE with an escape')
                if (c.kind == SqlKind.CASE && !number(c.type)) throw no("a CASE of $c.type")
                c.operands.each { expression(it) }
                return
            default: throw no(n)
        }
    }
}
