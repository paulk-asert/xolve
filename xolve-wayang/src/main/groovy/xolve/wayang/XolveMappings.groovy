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
package xolve.wayang

import groovy.transform.CompileStatic
import org.apache.wayang.basic.data.Record
import org.apache.wayang.basic.operators.FilterOperator
import org.apache.wayang.basic.operators.MapOperator
import org.apache.wayang.basic.operators.ParquetSource
import org.apache.wayang.basic.operators.ReduceByOperator
import org.apache.wayang.core.mapping.Mapping
import org.apache.wayang.core.mapping.OperatorPattern
import org.apache.wayang.core.mapping.PlanTransformation
import org.apache.wayang.core.mapping.ReplacementSubplanFactory
import org.apache.wayang.core.mapping.SubplanPattern
import org.apache.wayang.core.types.DataSetType

/**
 * Which logical operators Xolve offers to run. An offer is only an option: Wayang's optimizer
 * picks among the offers of every platform by cost. Xolve offers an operator only if it has SQL text
 * that parses; one that carries only a Java lambda stays elsewhere. (The text is validated, against
 * the file's schema, when the stage is planned: an operator can't see its inputs at mapping time.)
 */
@CompileStatic
class XolveMappings {
    static final Collection<Mapping> ALL = [
        mapping('source', new ParquetSource(null, null, new String[0]),
                { ParquetSource op -> op.inputUrl?.endsWith('.parquet') },
                { ParquetSource op -> new XolveParquetSource(op) }),
        mapping('filter', new FilterOperator<Record>(null, DataSetType.createDefault(Record)),
                { FilterOperator<Record> op -> XolveStage.expression(op.predicateDescriptor.sqlImplementation) },
                { FilterOperator<Record> op -> new XolveFilterOperator(op) }),
        // a spatial filter whose key Xolve can read (XolveSpatial.point, or SQL text) against a geometry it reads
        mapping('spatialFilter', new org.apache.wayang.basic.operators.SpatialFilterOperator<Record>(
                org.apache.wayang.core.api.spatial.SpatialPredicate.INTERSECTS, new XolveSpatial.PointKey('x', 'y', 0, 1),
                DataSetType.createDefault(Record), null),
                { org.apache.wayang.basic.operators.SpatialFilterOperator<Record> op ->
                    String key = XolveSpatial.keySql(op.keyDescriptor)
                    key != null && XolveSpatial.shape(op.referenceGeometry) != null &&
                            XolveStage.expression("ST_Intersects($key, ST_Point(0, 0))".toString())
                },
                { org.apache.wayang.basic.operators.SpatialFilterOperator<Record> op -> new XolveSpatialFilterOperator(op) }),
        mapping('map', new MapOperator<Record, Record>(null, Record, Record),
                { MapOperator<Record, Record> op -> XolveStage.selectList(op.functionDescriptor.sqlImplementation?.field1) },
                { MapOperator<Record, Record> op -> new XolveMapOperator(op) }),
        mapping('reduceBy', new ReduceByOperator<Record, Object>(null, null, DataSetType.createDefault(Record)),
                { ReduceByOperator<Record, Object> op -> XolveStage.aggregation(op.keyDescriptor?.sqlImplementation?.field1, op.reduceDescriptor?.sqlImplementation) },
                { ReduceByOperator<Record, Object> op -> new XolveReduceByOperator(op) }),
    ]

    private static <T> Mapping mapping(String name, T prototype, Closure<Boolean> test, Closure factory) {
        def pattern = new OperatorPattern(name, (org.apache.wayang.core.plan.wayangplan.Operator) prototype, false)
                .withAdditionalTest({ Object op -> test.call(op) as boolean } as java.util.function.Predicate)
        def replacement = new ReplacementSubplanFactory.OfSingleOperators({ Object op, Object epoch ->
            ((org.apache.wayang.core.plan.wayangplan.OperatorBase) factory.call(op)).at((int) (Integer) epoch)
        } as java.util.function.BiFunction)
        def transformation = new PlanTransformation(SubplanPattern.createSingleton(pattern), replacement, XolvePlatform.INSTANCE)
        return { -> [transformation] } as Mapping
    }
}
