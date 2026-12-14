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

/** Scan: the stage's file and columns. */
@CompileStatic
class XolveParquetSource extends ParquetSource implements XolveExecutionOperator {
    XolveParquetSource(ParquetSource that) { super(that) }

    void contribute(XolveStage stage) {
        stage.file = inputUrl.startsWith('file:') ? URI.create(inputUrl).path : inputUrl
        stage.columns = projection ? projection.toList() : null
    }

    String getLoadProfileEstimatorConfigurationKey() { 'wayang.xolve.parquetsource.load' }

    protected XolveParquetSource createCopy() { new XolveParquetSource(this) }
}

/** Filter: its SQL predicate. */
@CompileStatic
class XolveFilterOperator extends FilterOperator<Record> implements XolveExecutionOperator {
    XolveFilterOperator(FilterOperator<Record> that) { super(that) }

    void contribute(XolveStage stage) {
        if (stage.select != null || stage.groupBy) throw new IllegalStateException('a filter after a projection')
        stage.filters << predicateDescriptor.sqlImplementation
    }

    String getLoadProfileEstimatorConfigurationKey() { 'wayang.xolve.filter.load' }

    protected XolveFilterOperator createCopy() { new XolveFilterOperator(this) }
}

/** Spatial filter: a predicate between the key's point and the reference geometry, as SQL (see XolveSpatial). */
@CompileStatic
class XolveSpatialFilterOperator extends org.apache.wayang.basic.operators.SpatialFilterOperator<Record> implements XolveExecutionOperator {
    XolveSpatialFilterOperator(org.apache.wayang.basic.operators.SpatialFilterOperator<Record> that) { super(that) }

    void contribute(XolveStage stage) {
        if (stage.select != null || stage.groupBy) throw new IllegalStateException('a filter after a projection')
        stage.filters << sql(this)
    }

    /** Wayang tests predicate(row's geometry, reference), and so does this */
    static String sql(org.apache.wayang.basic.operators.SpatialFilterOperator<Record> op) {
        String wkt = op.referenceGeometry.toWKT().replace("'", "''")
        "ST_${op.predicateType.name()}(${XolveSpatial.keySql(op.keyDescriptor)}, ST_GeomFromText('$wkt'))".toString()
    }

    String getLoadProfileEstimatorConfigurationKey() { 'wayang.xolve.spatialfilter.load' }

    protected XolveSpatialFilterOperator createCopy() { new XolveSpatialFilterOperator(this) }
}

/** Map: its select list (this platform's convention, see {@link XolveStage}). */
@CompileStatic
class XolveMapOperator extends MapOperator<Record, Record> implements XolveExecutionOperator {
    XolveMapOperator(MapOperator<Record, Record> that) { super(that) }

    void contribute(XolveStage stage) {
        if (stage.select != null || stage.groupBy) throw new IllegalStateException('one projection per stage')
        stage.select = functionDescriptor.sqlImplementation.field1
    }

    String getLoadProfileEstimatorConfigurationKey() { 'wayang.xolve.map.load' }

    protected XolveMapOperator createCopy() { new XolveMapOperator(this) }
}

/** ReduceBy: the key column and the aggregates. */
@CompileStatic
class XolveReduceByOperator extends ReduceByOperator<Record, Object> implements XolveExecutionOperator {
    XolveReduceByOperator(ReduceByOperator<Record, Object> that) { super(that) }

    void contribute(XolveStage stage) {
        stage.groupBy = keyDescriptor.sqlImplementation.field1
        stage.aggregates = reduceDescriptor.sqlImplementation
    }

    String getLoadProfileEstimatorConfigurationKey() { 'wayang.xolve.reduceby.load' }

    protected XolveReduceByOperator createCopy() { new XolveReduceByOperator(this) }
}
