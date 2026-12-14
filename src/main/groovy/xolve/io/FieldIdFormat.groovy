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
package xolve.io

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type
import xolve.memory.DeviceColumn
import xolve.ops.ParquetScan
import xolve.ops.Scan

import java.nio.file.Path

/**
 * A table format's Parquet files, read by field id: the table's schema says which columns a scan
 * returns, and each file's own schema says which of its columns holds each of them, matched by the
 * id both carry rather than by name. So a renamed column is found in files written before the rename,
 * and a column dropped and added again under the same name is not mistaken for the old one.
 * <p>
 * A column a file doesn't have is the same value in each of the file's rows: the partition's, if the
 * file's metadata gives one ({@link #constants}), else the column's default for old rows, else NULL.
 * An INT column read as BIGINT, or a FLOAT one as DOUBLE, is widened. Anything else that doesn't
 * match is refused, with the reason.
 * <p>
 * Rows the table has deleted but left in its files (Iceberg's and Paimon's deletion vectors, Iceberg's
 * position deletes) are given by position ({@link #deletedRows}), and the scan leaves them out.
 */
@CompileStatic
class FieldIdFormat implements ScanFormat {
    private static final long serialVersionUID = 1L

    /** the types a column can have here; a null type is one Xolve's scan can't decode */
    static final Set<String> TYPES = ['int', 'bigint', 'float', 'double', 'date', 'timestamp', 'instant', 'decimal', 'string', 'vector'] as Set

    /** one column of the table */
    @CompileStatic
    static class Column implements Serializable {
        private static final long serialVersionUID = 1L
        final int id
        final String name
        /** one of {@link FieldIdFormat#TYPES}, or null: not read yet, and described by {@code declared} */
        final String type
        final String declared
        final boolean nullable
        /** what rows of files written before the column existed hold (null: NULL) */
        final Object initial
        final int dimension
        /** a DECIMAL's */
        final int precision, scale

        Column(int id, String name, String type, String declared, boolean nullable, Object initial = null, int dimension = 0, int precision = 0, int scale = 0) {
            if (type != null && !TYPES.contains(type)) throw new IllegalArgumentException("type $type")
            this.id = id; this.name = name; this.type = type; this.declared = declared
            this.nullable = nullable; this.initial = initial; this.dimension = dimension
            this.precision = precision; this.scale = scale
        }

        Field arrowField() {
            switch (type) {
                case 'int': return DeviceColumn.int32(name, nullable)
                case 'float': return DeviceColumn.float4(name, nullable)
                case 'double': return DeviceColumn.float8(name, nullable)
                case 'date': return DeviceColumn.date32(name, nullable)
                case 'timestamp': return DeviceColumn.timestamp(name, nullable)
                case 'instant': return DeviceColumn.instant(name, nullable)
                case 'decimal': return DecimalUnits.field(name, precision, scale, nullable)
                case 'vector': return DeviceColumn.vector(name, dimension, nullable)
                case 'bigint': return new Field(name, new FieldType(nullable, new ArrowType.Int(64, true), null), null)
                case 'string': return new Field(name, new FieldType(nullable, ArrowType.Utf8.INSTANCE, null), null)
                default: throw new UnsupportedOperationException("Column '$name' of type $declared not supported yet")
            }
        }
    }

    /** where one file has a column: in a column of its own (perhaps to be widened), or nowhere, and then its one value */
    @CompileStatic
    static class Source {
        /** the file's name for the column, or null if it has none */
        final String fileColumn
        /** 'bigint' or 'double' when the file's INT or FLOAT is widened to it, else null */
        final String widenedTo
        /** the value of every row when the file doesn't have the column */
        final Object value

        Source(String fileColumn, String widenedTo, Object value) {
            this.fileColumn = fileColumn; this.widenedTo = widenedTo; this.value = value
        }

        boolean isConstant() { fileColumn == null }

        /** what a cache of decoded chunks knows the column by: the file's name for it, and what it was read as */
        String getKey() { widenedTo == null ? fileColumn : "$fileColumn\u0000$widenedTo".toString() }
    }

    final List<Column> columns
    /** column name -> field id, for files written without ids (imported ones); null if the table has no such mapping */
    final Map<String, Integer> nameMapping
    /** per file (by URI), the values its metadata gives for columns, by field id; every file of the table is here */
    private final Map<String, Map<Integer, Object>> constants = new LinkedHashMap<>()
    /** per file (by URI) that has any, the positions of its deleted rows: the first row of the file is 0 */
    private final Map<String, BitSet> deleted = new LinkedHashMap<>()

    FieldIdFormat(List<Column> columns, Map<String, Integer> nameMapping, Map<Path, Map<Integer, Object>> constants, Map<Path, BitSet> deleted = [:]) {
        this.columns = new ArrayList<>(columns)
        this.nameMapping = nameMapping == null ? null : new LinkedHashMap<String, Integer>(nameMapping)
        constants.each { Path f, Map<Integer, Object> v -> this.constants[f.toUri().toString()] = new LinkedHashMap<Integer, Object>(v) }
        deleted.each { Path f, BitSet rows -> if (!rows.isEmpty()) this.deleted[f.toUri().toString()] = rows }
    }

    /** the positions of a file's deleted rows, or null if it has none; not to be changed */
    BitSet deletedRows(Path file) { deleted[file.toUri().toString()] }

    /** collects the positions a table format gives, for {@link #deletedRows} */
    @CompileStatic
    static class Positions implements java.util.function.LongConsumer {
        final BitSet rows = new BitSet()
        private final String file

        Positions(String file) { this.file = file }

        void accept(long row) {
            if (row < 0 || row >= Integer.MAX_VALUE) throw new UnsupportedOperationException("$file: a deleted row at position $row")
            rows.set((int) row)
        }
    }

    String getName() { 'parquet' }

    String getExtension() { '.parquet' }

    Scan open(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize, Map<Path, List<Integer>> units) {
        new ParquetScan(files, columns, allocator, batchSize, units, this)
    }

    long[] unitBytes(Path file) { ParquetScan.rowGroupBytes(file) }

    Column column(String name) {
        def c = columns.find { it.name == name }
        if (c == null) throw new IllegalArgumentException("No column '$name' in the table: ${columns*.name}")
        c
    }

    /** where a file has each of these columns, from its own schema */
    Map<String, Source> sources(Path file, MessageType schema, Collection<String> names) {
        def known = constants[file.toUri().toString()]
        if (known == null) throw new IllegalStateException("${file.fileName} isn't one of the files the table was planned with: load the table again")
        Map<Integer, Type> byId = fileColumns(file, schema)
        Map<String, Source> found = [:]
        for (String name : names) {
            def c = column(name)
            c.arrowField()                  // refuses a type the scan can't decode
            Type t = byId[c.id]
            found[name] = t != null ? new Source(t.name, widening(file, c, t), null) : new Source(null, null, missing(file, c, known))
        }
        found
    }

    /** the file's top-level columns by field id: its own ids or, in a file without any, the table's name mapping */
    private Map<Integer, Type> fileColumns(Path file, MessageType schema) {
        boolean ids = schema.fields.any { it.id != null }
        if (!ids && nameMapping == null) {
            throw new UnsupportedOperationException("${file.fileName} has no field ids, and the table has no name mapping to give it them")
        }
        Map<Integer, Type> byId = [:]
        for (Type t : schema.fields) {
            Integer id = ids ? (t.id == null ? null : (Integer) t.id.intValue()) : nameMapping[t.name]
            if (id == null) continue
            def other = byId.put(id, t)
            if (other != null) throw new UnsupportedOperationException("${file.fileName} has two columns with field id $id: ${other.name} and ${t.name}")
        }
        byId
    }

    private static Object missing(Path file, Column c, Map<Integer, Object> known) {
        Object v = known.containsKey(c.id) ? known[c.id] : c.initial
        if (v == null) {
            if (!c.nullable) throw new UnsupportedOperationException("${file.fileName} has no column '${c.name}' (field id ${c.id}), which is required and has no default")
            return null
        }
        switch (c.type) {
            case 'int':
            case 'date': return ((Number) v).intValue()
            case 'timestamp':
            case 'instant':
            case 'bigint': return ((Number) v).longValue()
            case 'float': return ((Number) v).floatValue()
            case 'double': return ((Number) v).doubleValue()
            case 'string': return v.toString()
            case 'decimal': return ((BigDecimal) v).setScale(c.scale).unscaledValue().longValueExact()
            default: throw new UnsupportedOperationException("a default for column '${c.name}' of type ${c.declared}")
        }
    }

    /** null when the file's column has the table's type, the wider type when it can be widened to it; else refused */
    private static String widening(Path file, Column c, Type t) {
        String has = typeOf(t)
        // a DECIMAL since given more digits is the same number of units; one of other places isn't
        if (has == 'decimal' && c.type == 'decimal' && DecimalUnits.of(t).scale == c.scale && DecimalUnits.of(t).precision <= c.precision) return null
        if (has != 'decimal' && has == c.type && (has != 'vector' || t.asPrimitiveType().typeLength == c.dimension * 4)) return null
        if ((has == 'int' && c.type == 'bigint') || (has == 'float' && c.type == 'double')) return c.type
        throw new UnsupportedOperationException("column '${c.name}' (field id ${c.id}) is ${c.declared} in the table but '$t' in ${file.fileName}")
    }

    /** the type here of a file's column, or null if it is none of them */
    private static String typeOf(Type t) {
        if (!t.primitive || t.repetition == Type.Repetition.REPEATED) return null
        PrimitiveType p = t.asPrimitiveType()
        def logical = p.logicalTypeAnnotation
        if (TimeUnits.isInstant(t)) return 'instant'
        if (DecimalUnits.isDecimal(t)) return DecimalUnits.of(t) == null ? null : 'decimal'
        boolean number = logical == null ||
                (logical instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation && ((LogicalTypeAnnotation.IntLogicalTypeAnnotation) logical).signed)
        switch (p.primitiveTypeName) {
            case PrimitiveTypeName.INT32: return logical instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation ? 'date' : number ? 'int' : null
            case PrimitiveTypeName.INT64: return number ? 'bigint' : TimeUnits.of(t) != null ? 'timestamp' : null
            case PrimitiveTypeName.FLOAT: return 'float'
            case PrimitiveTypeName.DOUBLE: return 'double'
            case PrimitiveTypeName.BINARY: return logical instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation ? 'string' : null
            case PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY: return logical == null && p.typeLength % 4 == 0 ? 'vector' : null
            default: return null
        }
    }
}
