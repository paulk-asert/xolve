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
package xolve.beam

import groovy.transform.CompileStatic
import org.apache.beam.sdk.schemas.Schema
import org.apache.beam.sdk.values.Row
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.sql.type.SqlTypeName

/** Calcite row types as Beam schemas, and Xolve's values as Beam Rows of those types. */
@CompileStatic
class Rows {
    /** REAL is FLOAT, DOUBLE and FLOAT are DOUBLE; {@code overrides} (null entries ignored) win, by position */
    static Schema schema(RelDataType type, List<Schema.FieldType> overrides) {
        def b = Schema.builder()
        type.fieldList.eachWithIndex { field, int i ->
            Schema.FieldType t = overrides && i < overrides.size() && overrides[i] != null ? overrides[i] : fieldType(field.type.sqlTypeName)
            b.addField(Schema.Field.nullable(field.name, t))
        }
        b.build()
    }

    /** a table's columns of the types a Beam row has here: the others (dates and times) are left out, as Xolve's own tables leave out what they can't read */
    static Schema tableSchema(RelDataType type) {
        def b = Schema.builder()
        type.fieldList.findAll { has(it.type.sqlTypeName) }.each { b.addField(Schema.Field.nullable(it.name, fieldType(it.type.sqlTypeName))) }
        b.build()
    }

    private static boolean has(SqlTypeName t) {
        try { fieldType(t) != null } catch (UnsupportedOperationException ignored) { false }
    }

    static Schema.FieldType fieldType(SqlTypeName t) {
        switch (t) {
            case SqlTypeName.INTEGER:
            case SqlTypeName.SMALLINT:
            case SqlTypeName.TINYINT: return Schema.FieldType.INT32
            case SqlTypeName.BIGINT: return Schema.FieldType.INT64
            case SqlTypeName.REAL: return Schema.FieldType.FLOAT
            case SqlTypeName.FLOAT:
            case SqlTypeName.DOUBLE:
            case SqlTypeName.DECIMAL: return Schema.FieldType.DOUBLE
            case SqlTypeName.BOOLEAN: return Schema.FieldType.BOOLEAN
            case SqlTypeName.CHAR:
            case SqlTypeName.VARCHAR: return Schema.FieldType.STRING
        }
        throw new UnsupportedOperationException("SQL type $t in a Beam row")
    }

    static Schema subSchema(Schema s, int from, int to) {
        def b = Schema.builder()
        for (int i = from; i < to; i++) b.addField(s.getField(i))
        b.build()
    }

    static Schema permute(Schema s, List<Integer> permutation) {
        if (permutation == null) return s
        def b = Schema.builder()
        permutation.each { int i -> b.addField(s.getField(i)) }
        b.build()
    }

    /** values converted to the schema's field types (Xolve sums in double, Beam wants the declared type) */
    static Row row(Schema schema, Object[] values) {
        def b = Row.withSchema(schema)
        for (int i = 0; i < values.length; i++) b.addValue(convert(values[i], schema.getField(i).type))
        b.build()
    }

    static Object convert(Object v, Schema.FieldType t) {
        if (v == null) return null
        switch (t.typeName) {
            case Schema.TypeName.INT32: return ((Number) v).intValue()
            case Schema.TypeName.INT64: return ((Number) v).longValue()
            case Schema.TypeName.FLOAT: return ((Number) v).floatValue()
            case Schema.TypeName.DOUBLE: return ((Number) v).doubleValue()
            case Schema.TypeName.BOOLEAN: return v instanceof Number ? ((Number) v).intValue() != 0 : v
            case Schema.TypeName.STRING: return v.toString()
            default: return v
        }
    }
}
