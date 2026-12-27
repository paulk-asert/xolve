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
package xolve.iceberg

import groovy.transform.CompileStatic
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.DeleteFile
import org.apache.iceberg.FileContent
import org.apache.iceberg.FileFormat
import org.apache.iceberg.FileScanTask
import org.apache.iceberg.PartitionField
import org.apache.iceberg.Schema
import org.apache.iceberg.Table
import org.apache.iceberg.TableProperties
import org.apache.iceberg.TableScan
import org.apache.iceberg.data.BaseDeleteLoader
import org.apache.iceberg.expressions.Expression
import org.apache.iceberg.expressions.Expressions
import org.apache.iceberg.hadoop.HadoopTables
import org.apache.iceberg.io.InputFile
import org.apache.iceberg.mapping.MappedField
import org.apache.iceberg.mapping.NameMappingParser
import org.apache.iceberg.types.Type
import org.apache.iceberg.types.Types
import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.hadoop.ParquetFileReader
import xolve.Query
import xolve.expr.*
import xolve.io.FieldIdFormat
import xolve.io.ParquetFormat
import xolve.io.ScanFormat
import xolve.sql.ParquetTable
import xolve.sql.RexToXolve

import java.nio.file.Path
import java.util.function.Function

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
 * Rows deleted by position are left out by the scan: deletion vectors (format v3) and position delete
 * files (v2), which Iceberg's own loader reads. So are those deleted by value ({@link EqualityDeletes}),
 * once their positions are found. Refused, with the reason, rather than read wrongly: files that aren't Parquet.
 * <p>
 * Columns are found by field id, as Iceberg's specification says ({@link FieldIdFormat}), so a table
 * whose schema has changed reads as Iceberg reads it: renamed, reordered, dropped and added columns,
 * INT widened to BIGINT and FLOAT to DOUBLE. A column a file doesn't have is the file's partition
 * value if the table is partitioned by it, else the column's initial default (format v3), else NULL.
 * Files without field ids (imported ones) need the table's name mapping.
 */
@CompileStatic
class XolveIceberg {
    final Table table
    final String location

    private XolveIceberg(Table table, String location) { this.table = table; this.location = location }

    /** a table that Iceberg has opened: one of a catalog's, say ({@link IcebergCatalog}) */
    XolveIceberg(Table table) { this(table, table.location()) }

    /** where one of the table's files is: read with the table's own credentials, if its catalog gave it any */
    private Path pathOf(String location) {
        if (table.io() instanceof PathFileIO) return ((PathFileIO) table.io()).path(location)
        Path.of(URI.create(location.startsWith('/') ? 'file:' + location : location))
    }

    static XolveIceberg load(String location) {
        new XolveIceberg(new HadoopTables(new Configuration()).load(location), location)
    }

    /** a scan's plan: the files, how many the table had, and what pruned them */
    static class Planned {
        List<Path> files
        int total
        Expression pruning
        Long snapshotId
        /** the table's schema (the snapshot's own, for an older one) */
        Schema schema
        /** how the files are read: by field id, in that schema */
        FieldIdFormat format
        /** the files with deleted rows: what says which (a deletion vector, or position and equality delete files) */
        Map<Path, Set<String>> deletes
        String toString() { "${files.size()} of $total data file(s)${deletes ? ", ${deletes.size()} with deleted rows" : ''}${pruning != Expressions.alwaysTrue() ? ", pruned by $pruning" : ''}${snapshotId != null ? " at snapshot $snapshotId" : ''}" }
    }

    /** the data files of the current (or a given) snapshot a scan with this filter needs */
    Planned plan(Expr filter = null, Long snapshotId = null) { plan(filter, snapshotId, true) }

    /** {@code toRead} false: only which files and which deletes, without opening any of them (and so without a format) */
    private Planned plan(Expr filter, Long snapshotId, boolean toRead) {
        TableScan scan = table.newScan()
        if (snapshotId != null) scan = scan.useSnapshot(snapshotId)
        Schema schema = scan.schema()
        def timestamps = schema.columns().findAll { it.type().typeId() == Type.TypeID.TIMESTAMP && !((Types.TimestampType) it.type()).shouldAdjustToUTC() }*.name()
        Expression pruning = filter == null ? Expressions.alwaysTrue() : toIceberg(Ranges.pruning(filter, timestamps), schema)
        int total = 0
        scan.planFiles().withCloseable { tasks -> tasks.each { total++ } }
        Map<Path, Map<Integer, Object>> files = [:]
        Map<Path, List<DeleteFile>> deletes = [:]
        Map<Path, FileScanTask> byValue = [:]
        Map<Path, String> locations = [:]        // as the table has them, which is how delete files name them
        scan.filter(pruning).planFiles().withCloseable { tasks ->
            for (FileScanTask task : tasks) {
                if (task.file().format() != FileFormat.PARQUET) throw new RexToXolve.Refused("${task.file().location()} is ${task.file().format()}, not Parquet")
                def path = pathOf(task.file().location())
                files[path] = partitionValues(task)
                locations[path] = task.file().location()
                if (task.deletes()) deletes[path] = task.deletes()
                if (task.deletes().any { it.content() == FileContent.EQUALITY_DELETES }) byValue[path] = task
            }
        }
        FieldIdFormat format = null
        if (toRead) {
            Map<Path, BitSet> deleted = [:]
            deletes.each { Path f, List<DeleteFile> d ->
                def positions = d.findAll { it.content() == FileContent.POSITION_DELETES }
                deleted[f] = positions ? deletedRows(locations[f], positions) : new BitSet()
            }
            if (byValue) new EqualityDeletes(table).positions(byValue).each { Path f, BitSet rows -> deleted[f] = deleted[f] | rows }
            format = new FieldIdFormat(columns(schema), nameMapping(), files, deleted)
            checkColumns(files.keySet(), format)
        }
        new Planned(files: files.keySet().toList(), total: total, pruning: pruning, snapshotId: snapshotId, schema: schema, format: format,
                deletes: deletes.collectEntries { Path f, List<DeleteFile> d ->
                    [f, d.collect { "${it.location()}@${it.contentOffset() ?: 0}".toString() } as Set<String>] } as Map<Path, Set<String>>)
    }

    /** a data file's deleted rows, by position: from its deletion vector, or every position delete file that may name it */
    private BitSet deletedRows(String location, List<DeleteFile> deletes) {
        def rows = new FieldIdFormat.Positions(location)
        new BaseDeleteLoader({ DeleteFile d -> table.io().newInputFile(d) } as Function<DeleteFile, InputFile>)
                .loadPositionDeletes(deletes, location).forEach(rows)
        rows.rows
    }

    /** the schema's columns, in the types Xolve's scan decodes (a column of another type is refused if a query reads it) */
    private static List<FieldIdFormat.Column> columns(Schema schema) {
        schema.columns().collect { Types.NestedField f ->
            String type = scanType(f.type())
            new FieldIdFormat.Column(f.fieldId(), f.name(), type, f.type().toString(), f.optional, type == null ? null : f.initialDefault(),
                    type == 'vector' ? (int) ((Types.FixedType) f.type()).length().intdiv(4) : 0,
                    type == 'decimal' ? ((Types.DecimalType) f.type()).precision() : 0, type == 'decimal' ? ((Types.DecimalType) f.type()).scale() : 0)
        }
    }

    private static boolean isRead(Types.DecimalType t) { xolve.io.DecimalUnits.supports(t.precision(), t.scale()) }

    private static String scanType(Type t) {
        switch (t.typeId()) {
            case Type.TypeID.INTEGER: return 'int'
            case Type.TypeID.LONG: return 'bigint'
            case Type.TypeID.FLOAT: return 'float'
            case Type.TypeID.DOUBLE: return 'double'
            case Type.TypeID.DATE: return 'date'
            case Type.TypeID.TIMESTAMP: return ((Types.TimestampType) t).shouldAdjustToUTC() ? 'instant' : 'timestamp'
            case Type.TypeID.STRING: return 'string'
            case Type.TypeID.DECIMAL: return isRead((Types.DecimalType) t) ? 'decimal' : null
            case Type.TypeID.FIXED: return ((Types.FixedType) t).length() % 4 == 0 ? 'vector' : null     // an embedding, as Xolve writes one
            default: return null
        }
    }

    /**
     * The values a file's partition gives its rows, by field id: only for columns the file's own spec
     * partitions by as they are (identity). Writers may leave such columns out of the data file.
     */
    private static Map<Integer, Object> partitionValues(FileScanTask task) {
        Map<Integer, Object> values = [:]
        task.spec().fields().eachWithIndex { PartitionField f, int i ->
            if (f.transform().isIdentity()) {
                def v = task.file().partition().get(i, Object)
                values[f.sourceId()] = v instanceof CharSequence ? v.toString() : v
            }
        }
        values
    }

    /** the table's mapping of column names to field ids, for files written without ids, or null */
    private Map<String, Integer> nameMapping() {
        String json = table.properties()[TableProperties.DEFAULT_NAME_MAPPING]
        if (json == null) return null
        Map<String, Integer> ids = [:]
        NameMappingParser.fromJson(json).asMappedFields().fields().each { MappedField f -> f.names().each { String n -> if (f.id() != null) ids[n] = f.id() } }
        ids
    }

    /** each file must have the schema's columns, by field id, in a type that can be read as the table's, or a value for them */
    private static void checkColumns(Collection<Path> files, FieldIdFormat format) {
        def names = format.columns.findAll { it.type != null }*.name
        files.each { Path f ->
            def schema = ParquetFileReader.open(xolve.io.PathInputFiles.inputFile(f), ParquetReadOptions.builder(new PlainParquetConfiguration()).build())
                    .withCloseable { it.footer.fileMetaData.schema }
            try {
                format.sources(f, schema, names)
            } catch (UnsupportedOperationException e) {
                throw new RexToXolve.Refused(e.message)
            }
        }
    }

    /** the query's rows as a new snapshot of this table (see {@link IcebergWrites#append}) */
    IcebergWrites.Appended append(Map<String, Object> options = [:], Query query) { IcebergWrites.append(table, query, options) }

    /** a Query over the files the filter needs, with the filter applied (Groovy syntax, as Query takes) */
    Query query(String filter = null, Long snapshotId = null) {
        Expr f = filter == null ? null : ExprParser.parse(filter)
        def planned = plan(f, snapshotId)
        // nothing can match: one file still gives the scan its rows, and the filter rejects them
        def files = planned.files
        if (!files) {
            planned = plan(null, snapshotId)
            files = planned.files.take(1)
        }
        def q = Query.files(planned.format, files as Object[])
        f == null ? q : q.filter(f)
    }

    /** the table for Xolve's SQL front end: its row type from Iceberg's schema, pruning from WHERE */
    ParquetTable sqlTable() { new IcebergSqlTable(this) }

    @CompileStatic
    static class IcebergSqlTable extends ParquetTable {
        final XolveIceberg iceberg
        private final Planned planned

        IcebergSqlTable(XolveIceberg iceberg) { this(iceberg, iceberg.plan()) }

        private IcebergSqlTable(XolveIceberg iceberg, Planned planned) {
            super(iceberg.table.io() instanceof PathFileIO ? iceberg.pathOf(iceberg.location) : Path.of(iceberg.location), planned.files)
            this.iceberg = iceberg
            this.planned = planned
        }

        ScanFormat getFormat() { planned == null ? ParquetFormat.INSTANCE : planned.format }

        RelDataType getRowType(RelDataTypeFactory types) {
            def builder = types.builder()
            planned.schema.columns().each { Types.NestedField f ->
                def sql = sqlType(f.type())
                if (f.type() instanceof Types.DecimalType) {
                    def d = (Types.DecimalType) f.type()
                    if (isRead(d)) builder.add(f.name(), types.createTypeWithNullability(types.createSqlType(SqlTypeName.DECIMAL, d.precision(), d.scale()), f.optional))
                }
                if (sql != null) builder.add(f.name(), types.createTypeWithNullability(types.createSqlType(sql), f.optional))
            }
            builder.build()
        }

        private static SqlTypeName sqlType(Type t) {
            switch (t.typeId()) {
                case Type.TypeID.INTEGER: return SqlTypeName.INTEGER
                case Type.TypeID.LONG: return SqlTypeName.BIGINT
                case Type.TypeID.DATE: return SqlTypeName.DATE
                case Type.TypeID.TIMESTAMP: return ((Types.TimestampType) t).shouldAdjustToUTC() ? SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE : SqlTypeName.TIMESTAMP
                case Type.TypeID.FLOAT: return SqlTypeName.REAL
                case Type.TypeID.DOUBLE: return SqlTypeName.DOUBLE
                case Type.TypeID.STRING: return SqlTypeName.VARCHAR
                default: return null           // columns Xolve's scan can't decode yet are left out
            }
        }

        List<Path> filesFor(Expr filter) {
            def now = iceberg.plan(filter, null, false)
            // the format has the deletes this table was planned with
            now.files.each { Path f ->
                if (now.deletes[f] != planned.deletes[f]) throw new IllegalStateException("rows of ${f.fileName} were deleted since the table was planned: load the table again")
            }
            now.files
        }

        String describePruning(Expr filter) { iceberg.plan(filter, null, false).toString() }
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
                value = lit.inDouble(); break
            case Type.TypeID.LONG:
                if (!(lit.type in ['int', 'long'])) return Expressions.alwaysTrue()
                value = lit.value.longValue(); break
            case Type.TypeID.DECIMAL:
                // the units Xolve SQL compares, as the number they stand for
                if (lit.type != 'long') return Expressions.alwaysTrue()
                value = BigDecimal.valueOf(lit.value.longValue(), ((Types.DecimalType) field.type()).scale()); break
            case Type.TypeID.DATE:
                if (lit.type != 'int') return Expressions.alwaysTrue()
                value = lit.value.intValue(); break
            case Type.TypeID.TIMESTAMP:
                if (lit.type != 'long') return Expressions.alwaysTrue()
                value = lit.value.longValue(); break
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
