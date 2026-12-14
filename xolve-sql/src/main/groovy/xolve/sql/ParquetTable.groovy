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
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Type
import xolve.io.ParquetFormat
import xolve.io.ScanFormat
import xolve.ops.ParquetScan

import java.nio.file.Path

/**
 * A Parquet file, or a directory of them, as a Calcite table: its row type and row count come
 * from the footers. Calcite only plans against it; Xolve's ParquetScan reads it.
 */
@CompileStatic
class ParquetTable extends FileTable {
    private final ParquetMetadata footer
    private final long rows

    ParquetTable(Path path) {
        this(path, ParquetScan.list(path))
    }

    /** a table whose files someone else knows (a table format's snapshot, for example) */
    ParquetTable(Path path, List<Path> files) {
        super(path, files)
        this.footer = read(files[0])
        this.rows = (long) files.sum { Path f -> read(f).blocks.sum(0L) { it.rowCount } as long }
    }

    ScanFormat getFormat() { ParquetFormat.INSTANCE }

    long getRows() { rows }

    private static ParquetMetadata read(Path file) {
        ParquetFileReader.open(xolve.io.PathInputFiles.inputFile(file), ParquetReadOptions.builder(new PlainParquetConfiguration()).build())
                .withCloseable { it.footer }
    }

    RelDataType getRowType(RelDataTypeFactory types) {
        def builder = types.builder()
        footer.fileMetaData.schema.fields.each { Type f ->
            def sql = sqlType(f)
            boolean nullable = f.repetition == Type.Repetition.OPTIONAL
            if (sql == SqlTypeName.ARRAY) {
                // an embedding: REAL ARRAY to SQL, read by the similarity functions (VectorFunctions)
                builder.add(f.name, types.createTypeWithNullability(types.createArrayType(types.createSqlType(SqlTypeName.REAL), -1), nullable))
            } else if (sql == SqlTypeName.DECIMAL) {
                def units = xolve.io.DecimalUnits.of(f)
                builder.add(f.name, types.createTypeWithNullability(types.createSqlType(sql, units.precision, units.scale), nullable))
            } else if (sql != null) {
                builder.add(f.name, types.createTypeWithNullability(types.createSqlType(sql), nullable))
            }
        }
        builder.build()
    }

    /** the Parquet types ParquetScan decodes; other columns are left out of the table (null) */
    private static SqlTypeName sqlType(Type f) {
        if (!f.primitive) return null
        if (xolve.io.TimeUnits.isInstant(f)) return SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
        if (xolve.io.DecimalUnits.isDecimal(f)) return xolve.io.DecimalUnits.of(f) == null ? null : SqlTypeName.DECIMAL
        switch (f.asPrimitiveType().primitiveTypeName) {
            case PrimitiveType.PrimitiveTypeName.FLOAT: return SqlTypeName.REAL
            case PrimitiveType.PrimitiveTypeName.DOUBLE: return SqlTypeName.DOUBLE
            case PrimitiveType.PrimitiveTypeName.INT64:
                boolean plain64 = f.logicalTypeAnnotation == null || f.logicalTypeAnnotation instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation
                return plain64 ? SqlTypeName.BIGINT : xolve.io.TimeUnits.of(f) != null ? SqlTypeName.TIMESTAMP : null
            case PrimitiveType.PrimitiveTypeName.INT32:
                if (f.logicalTypeAnnotation instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) return SqlTypeName.DATE
                boolean plain = f.logicalTypeAnnotation == null || f.logicalTypeAnnotation instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation
                return plain ? SqlTypeName.INTEGER : null
            case PrimitiveType.PrimitiveTypeName.BINARY:
                return f.logicalTypeAnnotation instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation ? SqlTypeName.VARCHAR : null
            case PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY:
                // dim × 4 bytes with no logical type: a vector of floats, as ParquetScan reads it
                int len = f.asPrimitiveType().typeLength
                return f.logicalTypeAnnotation == null && len >= 4 && len % 4 == 0 ? SqlTypeName.ARRAY : null
            default:
                return null
        }
    }
}
