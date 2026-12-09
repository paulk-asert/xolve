package org.apache.xolve.iceberg

import groovy.transform.CompileStatic
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.FileFormat
import org.apache.iceberg.FileScanTask
import org.apache.iceberg.Schema
import org.apache.iceberg.Table
import org.apache.iceberg.TableScan
import org.apache.iceberg.expressions.Expression
import org.apache.iceberg.expressions.Expressions
import org.apache.iceberg.hadoop.HadoopTables
import org.apache.iceberg.types.Type
import org.apache.iceberg.types.Types
import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.xolve.Query
import org.apache.xolve.expr.*
import org.apache.xolve.sql.ParquetTable
import org.apache.xolve.sql.RexToXolve

import java.nio.file.Path

/**
 * Apache Iceberg tables read by Xolve. Iceberg does what a table format does: it picks the
 * snapshot, and plans the data files a scan needs, pruning by partition values and column
 * statistics. Xolve does what an engine does: it scans those Parquet files and runs the query on
 * them, fused, on the GPU or the CPU. The query's filter is translated into an Iceberg expression
 * for pruning only; Xolve still applies all of it to every row.
 * <pre>
 *   def sales = XolveIceberg.load('/warehouse/sales')
 *   sales.query('price &gt; 20 &amp;&amp; region == 3').project(...).aggregate(...).execute()
 *   new XolveSql().table('sales', sales.sqlTable())        // SQL, with pruning from WHERE
 * </pre>
 * Refused, with the reason, rather than read wrongly: data files with row-level deletes (format
 * v2 position or equality deletes), files that aren't Parquet, and files whose columns don't carry
 * the current schema's names (after a rename, Iceberg matches columns by field id; this reader
 * matches by name).
 */
@CompileStatic
class XolveIceberg {
    final Table table
    final String location

    private XolveIceberg(Table table, String location) { this.table = table; this.location = location }

    static XolveIceberg load(String location) {
        new XolveIceberg(new HadoopTables(new Configuration()).load(location), location)
    }

    /** a scan's plan: the files, how many the table had, and what pruned them */
    static class Planned {
        List<Path> files
        int total
        Expression pruning
        Long snapshotId
        String toString() { "${files.size()} of $total data file(s)${pruning != Expressions.alwaysTrue() ? ", pruned by $pruning" : ''}${snapshotId != null ? " at snapshot $snapshotId" : ''}" }
    }

    /** the data files of the current (or a given) snapshot a scan with this filter needs */
    Planned plan(Expr filter = null, Long snapshotId = null) {
        Expression pruning = filter == null ? Expressions.alwaysTrue() : toIceberg(filter, table.schema())
        TableScan scan = table.newScan()
        if (snapshotId != null) scan = scan.useSnapshot(snapshotId)
        int total = 0
        scan.planFiles().withCloseable { tasks -> tasks.each { total++ } }
        List<Path> files = []
        scan.filter(pruning).planFiles().withCloseable { tasks ->
            for (FileScanTask task : tasks) {
                if (task.file().format() != FileFormat.PARQUET) throw new RexToXolve.Refused("${task.file().location()} is ${task.file().format()}, not Parquet")
                if (!task.deletes().isEmpty()) {
                    throw new RexToXolve.Refused("${task.file().location()} has ${task.deletes().size()} delete file(s): row-level deletes aren't supported yet")
                }
                files << Path.of(URI.create(task.file().location().startsWith('/') ? 'file:' + task.file().location() : task.file().location()))
            }
        }
        checkColumns(files, snapshotId)
        new Planned(files: files, total: total, pruning: pruning, snapshotId: snapshotId)
    }

    /** the schema's column names must be in each file: after a rename they aren't (Iceberg reads by field id) */
    private void checkColumns(List<Path> files, Long snapshotId) {
        Schema schema = snapshotId == null ? table.schema() : table.schemas()[table.snapshot(snapshotId).schemaId()]
        Set<String> wanted = schema.columns()*.name() as Set
        files.each { Path f ->
            def names = ParquetFileReader.open(org.apache.xolve.io.PathInputFiles.inputFile(f), ParquetReadOptions.builder(new PlainParquetConfiguration()).build())
                    .withCloseable { it.footer.fileMetaData.schema.fields*.name } as Set
            def missing = wanted - names
            if (missing) throw new RexToXolve.Refused("${f.fileName} has no column(s) $missing: renamed since it was written? (Iceberg matches columns by field id; this reader by name)")
        }
    }

    /** a Query over the files the filter needs, with the filter applied (Groovy syntax, as Query takes) */
    Query query(String filter = null, Long snapshotId = null) {
        Expr f = filter == null ? null : ExprParser.parse(filter)
        def planned = plan(f, snapshotId)
        def q = Query.parquet((planned.files ?: plan(null, snapshotId).files.take(1)) as Object[])
        f == null ? q : q.filter(f)
    }

    /** the table for Xolve's SQL front end: its row type from Iceberg's schema, pruning from WHERE */
    ParquetTable sqlTable() { new IcebergSqlTable(this) }

    @CompileStatic
    static class IcebergSqlTable extends ParquetTable {
        final XolveIceberg iceberg

        IcebergSqlTable(XolveIceberg iceberg) {
            super(Path.of(iceberg.location), iceberg.plan().files)
            this.iceberg = iceberg
        }

        RelDataType getRowType(RelDataTypeFactory types) {
            def builder = types.builder()
            iceberg.table.schema().columns().each { Types.NestedField f ->
                def sql = sqlType(f.type())
                if (sql != null) builder.add(f.name(), types.createTypeWithNullability(types.createSqlType(sql), f.optional))
            }
            builder.build()
        }

        private static SqlTypeName sqlType(Type t) {
            switch (t.typeId()) {
                case Type.TypeID.INTEGER: return SqlTypeName.INTEGER
                case Type.TypeID.FLOAT: return SqlTypeName.REAL
                case Type.TypeID.DOUBLE: return SqlTypeName.DOUBLE
                case Type.TypeID.STRING: return SqlTypeName.VARCHAR
                default: return null           // columns Xolve's scan can't decode yet are left out
            }
        }

        List<Path> filesFor(Expr filter) { iceberg.plan(filter).files }

        String describePruning(Expr filter) { iceberg.plan(filter).toString() }
    }

    // ---- Xolve's filter as an Iceberg expression, for pruning only

    /**
     * Conservative: whatever isn't translated becomes alwaysTrue (prunes nothing). A comparison is
     * translated only when its literal has the column's own type, so Iceberg compares statistics
     * exactly as the kernels compare values. An AND keeps what it can, an OR only if both sides
     * translate, and a NOT nothing (pruning on a negation needs the residual's precision).
     */
    static Expression toIceberg(Expr e, Schema schema) {
        switch (e) {
            case Logic:
                def l = (Logic) e
                def a = toIceberg(l.left, schema), b = toIceberg(l.right, schema)
                if (l.op == 'and') return Expressions.and(a, b)
                return a == Expressions.alwaysTrue() || b == Expressions.alwaysTrue() ? Expressions.alwaysTrue() : Expressions.or(a, b)
            case IsNull:
                def n = (IsNull) e
                if (!(n.operand instanceof Col) || schema.findField(((Col) n.operand).name) == null) return Expressions.alwaysTrue()
                String c = ((Col) n.operand).name
                return n.negated ? Expressions.notNull(c) : Expressions.isNull(c)
            case Cmp:
                return comparison((Cmp) e, schema)
        }
        Expressions.alwaysTrue()
    }

    private static Expression comparison(Cmp c, Schema schema) {
        if (c.totalOrder) return Expressions.alwaysTrue()
        Col col; Lit lit; String op = c.op
        if (c.left instanceof Col && c.right instanceof Lit) { col = (Col) c.left; lit = (Lit) c.right }
        else if (c.left instanceof Lit && c.right instanceof Col) { col = (Col) c.right; lit = (Lit) c.left; op = flip(op) }
        else return Expressions.alwaysTrue()
        def field = schema.findField(col.name)
        if (field == null || lit.value == null) return Expressions.alwaysTrue()
        Object value
        switch (field.type().typeId()) {
            case Type.TypeID.INTEGER:
                // an int literal, or a float one holding an integer the kernels compare exactly
                double d = lit.value.doubleValue()
                if (lit.type != 'int' && (lit.type == 'double' || d != Math.rint(d) || Math.abs(d) >= (1 << 24))) return Expressions.alwaysTrue()
                value = (int) d; break
            case Type.TypeID.FLOAT:
                if (lit.type != null && lit.type != 'float' && lit.type != 'int') return Expressions.alwaysTrue()
                value = lit.value.floatValue(); break
            case Type.TypeID.DOUBLE:
                value = lit.value.doubleValue(); break
            default:
                return Expressions.alwaysTrue()
        }
        String name = col.name
        switch (op) {
            case '>': return Expressions.greaterThan(name, value)
            case '>=': return Expressions.greaterThanOrEqual(name, value)
            case '<': return Expressions.lessThan(name, value)
            case '<=': return Expressions.lessThanOrEqual(name, value)
            case '==': return Expressions.equal(name, value)
            default: return Expressions.alwaysTrue()      // != prunes little and NaN makes it subtle
        }
    }

    private static String flip(String op) {
        switch (op) {
            case '>': return '<'
            case '>=': return '<='
            case '<': return '>'
            case '<=': return '>='
            default: return op
        }
    }
}
