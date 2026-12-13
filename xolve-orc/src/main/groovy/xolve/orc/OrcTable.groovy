package xolve.orc

import groovy.transform.CompileStatic
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.orc.Reader
import org.apache.orc.TypeDescription
import xolve.io.ScanFormat
import xolve.sql.FileTable

import java.nio.file.Path

/**
 * An ORC file, or a directory of them, as a table for Xolve's SQL front end:
 * {@code new XolveSql().table('sales', new OrcTable(dir))}. The row type and row count come from
 * ORC's file metadata; Xolve scans with OrcScan. Every ORC column is nullable.
 */
@CompileStatic
class OrcTable extends FileTable {
    private final TypeDescription schema
    private final long rows

    OrcTable(Path path) { this(path, OrcFormat.query(path).files) }

    OrcTable(Path path, List<Path> files) {
        super(path, files)
        this.schema = OrcScan.open(files[0]).withCloseable { Reader r -> r.schema }
        this.rows = (long) files.sum { Path f -> OrcScan.open(f).withCloseable { Reader r -> r.numberOfRows } }
    }

    ScanFormat getFormat() { OrcFormat.INSTANCE }

    long getRows() { rows }

    RelDataType getRowType(RelDataTypeFactory types) {
        def builder = types.builder()
        schema.fieldNames.eachWithIndex { String name, int i ->
            def sql = sqlType(schema.children[i])
            if (sql != null) builder.add(name, types.createTypeWithNullability(types.createSqlType(sql), true))
        }
        builder.build()
    }

    /** the ORC types OrcScan reads; other columns are left out of the table (null) */
    private static SqlTypeName sqlType(TypeDescription t) {
        switch (t.category) {
            case TypeDescription.Category.INT: return SqlTypeName.INTEGER
            case TypeDescription.Category.LONG: return SqlTypeName.BIGINT
            case TypeDescription.Category.DATE: return SqlTypeName.DATE
            case TypeDescription.Category.TIMESTAMP: return SqlTypeName.TIMESTAMP
            case TypeDescription.Category.FLOAT: return SqlTypeName.REAL
            case TypeDescription.Category.DOUBLE: return SqlTypeName.DOUBLE
            case TypeDescription.Category.STRING:
            case TypeDescription.Category.VARCHAR:
                return SqlTypeName.VARCHAR
            default:
                return null
        }
    }
}
