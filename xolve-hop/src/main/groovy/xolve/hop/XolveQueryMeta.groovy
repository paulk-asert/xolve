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
package xolve.hop

import org.apache.calcite.sql.type.SqlTypeName
import org.apache.hop.core.annotations.Transform
import org.apache.hop.core.exception.HopTransformException
import org.apache.hop.core.row.IRowMeta
import org.apache.hop.core.row.IValueMeta
import org.apache.hop.core.row.value.ValueMetaBigNumber
import org.apache.hop.core.row.value.ValueMetaBoolean
import org.apache.hop.core.row.value.ValueMetaDate
import org.apache.hop.core.row.value.ValueMetaInteger
import org.apache.hop.core.row.value.ValueMetaNumber
import org.apache.hop.core.row.value.ValueMetaString
import org.apache.hop.core.variables.IVariables
import org.apache.hop.metadata.api.HopMetadataProperty
import org.apache.hop.metadata.api.IHopMetadataProvider
import org.apache.hop.pipeline.transform.BaseTransformMeta
import org.apache.hop.pipeline.transform.TransformMeta
import xolve.io.XolvePaths
import xolve.sql.XolveSql

/**
 * A Xolve query as a Hop pipeline transform: SQL over Parquet (or ORC) tables, planned by Calcite and
 * run by Xolve (the scan, filters, projections and GROUP BY fused, on the CPU or a GPU), its rows put
 * on the transform's output for Hop's other transforms. It is a source: it reads no input rows. The
 * SQL and the table paths may use Hop variables (${...}).
 */
@Transform(
        id = 'XolveQuery',
        name = 'Xolve query',
        description = 'SQL over Parquet tables, run by Xolve: scan, filters and GROUP BY fused, on the CPU or a GPU',
        image = 'xolve/hop/xolve.svg',
        categoryDescription = 'Input',
        keywords = ['xolve', 'sql', 'parquet', 'gpu', 'query'],
        documentationUrl = 'https://github.com/paulk-asert/xolve')
class XolveQueryMeta extends BaseTransformMeta<XolveQuery, XolveQueryData> {
    @HopMetadataProperty(key = 'sql')
    String sql

    /** auto, cpu or gpu */
    @HopMetadataProperty(key = 'backend')
    String backend = 'auto'

    @HopMetadataProperty(groupKey = 'tables', key = 'table')
    List<XolveTableDef> tables = []

    XolveQueryMeta() { super() }

    @Override
    void setDefault() {
        sql = ''
        backend = 'auto'
        tables = []
    }

    @Override
    Object clone() {
        def c = (XolveQueryMeta) super.clone()
        c.tables = tables.collect { new XolveTableDef(it) }
        c
    }

    /** a session with the tables, their paths resolved */
    XolveSql session(IVariables variables) {
        def s = new XolveSql()
        tables.each { XolveTableDef t -> s.table(variables.resolve(t.name), XolvePaths.of(variables.resolve(t.path))) }
        s
    }

    @Override
    void getFields(IRowMeta rowMeta, String origin, IRowMeta[] info, TransformMeta nextTransform,
                   IVariables variables, IHopMetadataProvider metadataProvider) throws HopTransformException {
        XolveSql.Plan plan
        try {
            plan = session(variables).plan(variables.resolve(sql))
        } catch (Exception e) {
            throw new HopTransformException("Xolve can't run this: ${e.message}", e)
        }
        rowMeta.clear()                 // a source: its rows are the query's
        plan.columns.eachWithIndex { String c, int i -> rowMeta.addValueMeta(valueMeta(c, plan.types[i], origin)) }
    }

    static IValueMeta valueMeta(String name, SqlTypeName type, String origin) {
        IValueMeta v
        switch (type) {
            case SqlTypeName.INTEGER: case SqlTypeName.SMALLINT: case SqlTypeName.TINYINT: case SqlTypeName.BIGINT:
                v = new ValueMetaInteger(name); break
            case SqlTypeName.REAL: case SqlTypeName.FLOAT: case SqlTypeName.DOUBLE:
                v = new ValueMetaNumber(name); break
            case SqlTypeName.DECIMAL: v = new ValueMetaBigNumber(name); break
            case SqlTypeName.BOOLEAN: v = new ValueMetaBoolean(name); break
            case SqlTypeName.DATE: v = new ValueMetaDate(name); break
            case SqlTypeName.TIMESTAMP: case SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE: case SqlTypeName.TIMESTAMP_TZ: v = new org.apache.hop.core.row.value.ValueMetaTimestamp(name); break
            case SqlTypeName.CHAR: case SqlTypeName.VARCHAR: v = new ValueMetaString(name); break
            default: throw new HopTransformException("column $name: SQL type $type has no Hop type here yet")
        }
        v.origin = origin
        v
    }

    /** a Xolve value as Hop holds that type: Long, Double, BigDecimal, Boolean, Date, String */
    static Object hopValue(Object v, SqlTypeName type = null) {
        // a DECIMAL result is the nearest DOUBLE: as it is written
        if (type == SqlTypeName.DECIMAL && v instanceof Number) return v instanceof BigDecimal ? v : new BigDecimal(v.toString())
        switch (v) {
            case null: return null
            case Integer: case Short: case Byte: return ((Number) v).longValue()
            case Float: return ((Float) v).doubleValue()
            case java.time.LocalDate: return Date.from(((java.time.LocalDate) v).atStartOfDay(java.time.ZoneId.systemDefault()).toInstant())
            case java.time.LocalDateTime: return java.sql.Timestamp.valueOf((java.time.LocalDateTime) v)
            case java.time.OffsetDateTime: return java.sql.Timestamp.from(((java.time.OffsetDateTime) v).toInstant())
            default: return v
        }
    }
}
