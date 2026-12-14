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
package xolve.sql

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.DateUnit
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.calcite.rel.core.Aggregate
import org.apache.calcite.sql.type.SqlTypeName
import xolve.ops.HashAggregate
import xolve.ops.Operator

/**
 * Another engine that can work out a GROUP BY, with the scans, filters, projections and joins under it, in
 * place of Xolve's own query (see {@link XolveSql#aggregates}). What comes after the GROUP BY, its HAVING,
 * the arithmetic over its results and the ORDER BY, stays Xolve's, so the engine has only to get the same sums.
 * Xolve plans its own query as well, and runs that if the engine doesn't take it, or fails.
 */
@CompileStatic
interface AggregateEngine {
    String getName()

    /**
     * The work, if the engine takes it; nothing is run yet.
     * @throws RexToXolve.Refused if it doesn't, with the reason
     */
    Work take(Request request)

    /** a GROUP BY as Calcite has it, and as Xolve names its results */
    @CompileStatic
    static class Request {
        Aggregate aggregate
        /** the tables by name, as the plan's scans have them */
        Map<String, FileTable> tables
        /** the results' columns: the keys, then the aggregates, in the order of the aggregate's row type */
        List<String> keys
        List<HashAggregate.Agg> aggs
        /** by result column: the scale of the units that a decimal key, or an aggregate's decimal argument, is in; null where it is no decimal */
        List<Integer> scales

        /** the results' columns as {@link HashAggregate} makes them: the steps after it read either's */
        Map<String, Field> getFields() {
            Map<String, Field> fields = new LinkedHashMap<>()
            def input = aggregate.input.rowType.fieldList
            aggregate.groupSet.asList().eachWithIndex { int i, int k -> fields[keys[k]] = field(keys[k], input[i].type.sqlTypeName) }
            aggs.eachWithIndex { HashAggregate.Agg a, int i ->
                boolean count = a.fn in [HashAggregate.Fn.COUNT, HashAggregate.Fn.COUNT_STAR]
                def of = count || !(a.fn in [HashAggregate.Fn.MIN, HashAggregate.Fn.MAX]) ? null : input[aggregate.aggCallList[i].argList[0]].type.sqlTypeName
                fields[a.alias] = field(a.alias, count ? SqlTypeName.BIGINT : of in [SqlTypeName.BIGINT, SqlTypeName.DECIMAL] ? of : SqlTypeName.DOUBLE)
            }
            fields
        }

        private static Field field(String name, SqlTypeName type) {
            ArrowType arrow
            switch (type) {
                case SqlTypeName.INTEGER: case SqlTypeName.SMALLINT: case SqlTypeName.TINYINT: arrow = new ArrowType.Int(32, true); break
                case SqlTypeName.BIGINT: case SqlTypeName.DECIMAL: arrow = new ArrowType.Int(64, true); break
                case SqlTypeName.DATE: arrow = new ArrowType.Date(DateUnit.DAY); break
                case SqlTypeName.VARCHAR: case SqlTypeName.CHAR: arrow = ArrowType.Utf8.INSTANCE; break
                case SqlTypeName.DOUBLE: arrow = new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE); break
                default: throw new RexToXolve.Refused("$name is $type")
            }
            new Field(name, new FieldType(true, arrow, null), null)
        }
    }

    static interface Work {
        /** what it will do, in a line, for a plan's description */
        String describe()

        /** an operator that gives the request's fields in one batch, each decimal in whole units (a SUM or AVG as a DOUBLE); making it may fail, and so may the batch */
        Operator run(BufferAllocator allocator)
    }
}
