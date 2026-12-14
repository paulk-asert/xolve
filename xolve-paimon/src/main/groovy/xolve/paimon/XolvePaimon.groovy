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
package xolve.paimon

import groovy.transform.CompileStatic
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.paimon.catalog.Catalog
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.deletionvectors.DeletionVector
import org.apache.paimon.predicate.Predicate
import org.apache.paimon.predicate.PredicateBuilder
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.Table
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.table.source.DeletionFile
import org.apache.paimon.table.source.RawFile
import org.apache.paimon.table.source.Split
import org.apache.paimon.types.DataField
import org.apache.paimon.types.DataType
import org.apache.paimon.types.DataTypeRoot
import org.apache.paimon.types.DecimalType
import org.apache.paimon.types.RowType
import org.apache.paimon.types.TimestampType
import org.apache.paimon.types.VarCharType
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

/**
 * Apache Paimon tables read by Xolve. Paimon does what a table format does: it picks the snapshot
 * and plans the splits a scan needs, pruning by partition, bucket and file statistics. Xolve does
 * what an engine does: it scans the Parquet files of those splits and runs the query on them, fused,
 * on the GPU or the CPU. The query's filter is translated into a Paimon predicate for pruning only;
 * Xolve still applies all of it to every row.
 * <pre>
 *   def sales = XolvePaimon.load(catalog, 'shop', 'sales')
 *   sales.query('price &gt; 20 &amp;&amp; region == 3').project(...).aggregate(...).execute()
 *   new XolveSql().table('sales', sales.sqlTable())        // SQL, with pruning from WHERE
 * </pre>
 * A split is read only when Paimon says its files can be read as they are
 * ({@link DataSplit#convertToRawFiles}): an append table's, or a primary-key table's bucket after a
 * full compaction or with deletion vectors, whose rows the scan leaves out. Refused, with the reason,
 * rather than read wrongly: splits that need a merge on read (a primary-key bucket with more than one
 * sorted run), and files that aren't Parquet or are read in part.
 * <p>
 * Columns are found by field id, as Paimon finds them ({@link FieldIdFormat}): renamed, reordered,
 * dropped and added columns (NULL in older files), INT widened to BIGINT and FLOAT to DOUBLE. Paimon
 * allows other type changes too; files written before one of those are refused.
 */
@CompileStatic
class XolvePaimon {
    final Table table

    /** the table itself when {@code table} is a view of it (t$ro), for the schemas its files were written with; null if not known */
    private final FileStoreTable base

    XolvePaimon(Table table, FileStoreTable base = null) {
        this.table = table
        this.base = table instanceof FileStoreTable ? (FileStoreTable) table : base
    }

    static XolvePaimon load(Catalog catalog, String database, String name) {
        def table = catalog.getTable(Identifier.create(database, name))
        int view = name.indexOf('$')
        def base = view > 0 ? catalog.getTable(Identifier.create(database, name.substring(0, view))) : null
        new XolvePaimon(table, base instanceof FileStoreTable ? (FileStoreTable) base : null)
    }

    /** a scan's plan: the files, how many the table had, and what pruned them */
    static class Planned {
        List<Path> files
        int total
        Predicate pruning
        Long snapshotId
        RowType schema
        /** how the files are read: by field id, in that schema */
        FieldIdFormat format
        /** the files with deleted rows: the deletion vector of each */
        Map<Path, DeletionFile> deletes
        String toString() { "${files.size()} of $total data file(s)${deletes ? ", ${deletes.size()} with deleted rows" : ''}${pruning != null ? ", pruned by $pruning" : ''}${snapshotId != null ? " at snapshot $snapshotId" : ''}" }
    }

    /** the data files of the latest (or a given) snapshot a scan with this filter needs */
    Planned plan(Expr filter = null, Long snapshotId = null) { plan(filter, snapshotId, true) }

    /** {@code toRead} false: only which files and which deletion vectors, without opening any of them (and so without a format) */
    private Planned plan(Expr filter, Long snapshotId, boolean toRead) {
        Table t = snapshotId == null ? table : table.copy(['scan.snapshot-id': snapshotId.toString()])
        def timestamps = t.rowType().fields.findAll { it.type().typeRoot == DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE }*.name()
        Predicate pruning = filter == null ? null : toPaimon(Ranges.pruning(filter, timestamps), t.rowType())
        int total = (int) splits(t, null).sum { Split s -> ((DataSplit) s).dataFiles().size() } ?: 0
        Map<Path, Long> files = [:]        // and the id of the schema each was written with
        Map<Path, DeletionFile> deletes = [:]
        for (Split s : splits(t, pruning)) {
            def split = (DataSplit) s
            String where = "bucket ${split.bucket()}${t.partitionKeys() ? " of partition ${partitionOf(t, split)}" : ''}"
            List<DeletionFile> deletions = split.deletionFiles().orElse([])
            List<RawFile> raw = split.convertToRawFiles().orElse(null)
            if (raw == null) {
                throw new RexToXolve.Refused("$where needs a merge on read (${split.dataFiles().size()} files in more than " +
                        "one sorted run): fully compact the table, or read its read-optimized view (${table.name()}\$ro)")
            }
            if (deletions && deletions.size() != raw.size()) throw new RexToXolve.Refused("$where has ${raw.size()} files but ${deletions.size()} deletion vectors")
            raw.eachWithIndex { RawFile f, int i ->
                if (f.format() != 'parquet') throw new RexToXolve.Refused("${f.path()} is ${f.format()}, not Parquet")
                if (f.offset() != 0 || f.length() != f.fileSize()) throw new RexToXolve.Refused("${f.path()} is read in part (bytes ${f.offset()}+${f.length()})")
                def path = Path.of(URI.create(f.path().startsWith('/') ? 'file:' + f.path() : f.path()))
                files[path] = f.schemaId()
                if (deletions && deletions[i] != null) deletes[path] = deletions[i]
            }
        }
        FieldIdFormat format = null
        if (toRead) {
            if (deletes && base == null) throw new RexToXolve.Refused("${deletes.keySet()[0].fileName} has a deletion vector, and a view can't read it: use XolvePaimon.load")
            format = XolvePaimon.format(t.rowType(), files.keySet(), deletes.collectEntries { Path f, DeletionFile d -> [f, deletedRows(f, d)] } as Map<Path, BitSet>)
            checkColumns(t.rowType(), snapshotId == null ? base : base?.copy(['scan.snapshot-id': snapshotId.toString()]), files, format)
        }
        new Planned(files: files.keySet().toList(), total: total, pruning: pruning, snapshotId: snapshotId, schema: t.rowType(), format: format, deletes: deletes)
    }

    /** a data file's deleted rows, by position, from its deletion vector */
    private BitSet deletedRows(Path file, DeletionFile vector) {
        def rows = new FieldIdFormat.Positions(file.fileName.toString())
        DeletionVector.read(base.fileIO(), vector).forEachDeletedPosition(rows)
        rows.rows
    }

    private static List<Split> splits(Table t, Predicate pruning) {
        def builder = t.newReadBuilder()
        if (pruning != null) builder.withFilter(pruning)
        builder.newScan().plan().splits()
    }

    private static String partitionOf(Table t, DataSplit split) {
        def keys = t.partitionKeys()
        def type = t.rowType()
        keys.withIndex().collect { String k, int i ->
            def field = type.getField(k)
            "$k=${split.partition().isNullAt(i) ? 'null' : org.apache.paimon.data.InternalRow.createFieldGetter(field.type(), i).getFieldOrNull(split.partition())}"
        }.join(', ')
    }

    /** the schema's columns, in the types Xolve's scan decodes (a column of another type is refused if a query reads it) */
    private static FieldIdFormat format(RowType schema, Collection<Path> files, Map<Path, BitSet> deleted) {
        def columns = schema.fields.collect { DataField f -> 
            def d = f.type() instanceof DecimalType ? (DecimalType) f.type() : null
            new FieldIdFormat.Column(f.id(), f.name(), scanType(f.type()), f.type().toString(), f.type().nullable, null, 0, d == null ? 0 : d.precision, d == null ? 0 : d.scale)
        }
        // names are only for files without ids: see checkColumns
        new FieldIdFormat(columns, columns.collectEntries { [it.name, it.id] } as Map<String, Integer>,
                files.collectEntries { [it, [:]] } as Map<Path, Map<Integer, Object>>, deleted)
    }

    private static boolean isRead(DecimalType t) { xolve.io.DecimalUnits.supports(t.precision, t.scale) }

    private static String scanType(DataType t) {
        switch (t.typeRoot) {
            case DataTypeRoot.DECIMAL: return isRead((DecimalType) t) ? 'decimal' : null
            case DataTypeRoot.INTEGER: return 'int'
            case DataTypeRoot.BIGINT: return 'bigint'
            case DataTypeRoot.FLOAT: return 'float'
            case DataTypeRoot.DOUBLE: return 'double'
            case DataTypeRoot.DATE: return 'date'
            case DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE: return ((TimestampType) t).precision <= 6 ? 'timestamp' : null     // finer ones are INT96
            case DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE: return ((org.apache.paimon.types.LocalZonedTimestampType) t).precision <= 6 ? 'instant' : null
            case DataTypeRoot.VARCHAR: return 'string'
            default: return null
        }
    }

    /**
     * Each file must have the schema's columns, by field id, in a type that can be read as the table's.
     * A file without ids (Paimon's own writer gives them) has the names of the schema it was written
     * with, so it is read by name only if that is the current one. A VARCHAR(n) that was longer when the
     * file was written is refused: Paimon cuts the old values short.
     */
    private static void checkColumns(RowType type, FileStoreTable base, Map<Path, Long> files, FieldIdFormat format) {
        def names = format.columns.findAll { it.type != null }*.name
        long current = base == null ? -1 : base.schema().id()
        def limited = type.fields.findAll { DataField f -> f.type() instanceof VarCharType && ((VarCharType) f.type()).length < VarCharType.MAX_LENGTH }
        if (limited && base == null) throw new RexToXolve.Refused("${limited[0].name()} is ${limited[0].type()}, and a view doesn't say what it was in older files: use XolvePaimon.load")
        // the columns, by the schema files were written with, that have been narrowed since
        Map<Long, DataField> narrowed = [:]
        if (limited) (files.values() as Set<Long>).each { Long id ->
            if (id == current) return
            def then = base.schemaManager().schema(id).fields()
            def f = limited.find { DataField now ->
                def old = then.find { it.id() == now.id() }?.type()
                old instanceof VarCharType && ((VarCharType) old).length > ((VarCharType) now.type()).length
            }
            if (f != null) narrowed[id] = f
        }
        files.each { Path f, Long written ->
            def schema = ParquetFileReader.open(xolve.io.PathInputFiles.inputFile(f), ParquetReadOptions.builder(new PlainParquetConfiguration()).build())
                    .withCloseable { it.footer.fileMetaData.schema }
            if (written != current && schema.fields.every { it.id == null }) {
                throw new RexToXolve.Refused("${f.fileName} has no field ids, and was written with an older schema")
            }
            if (narrowed[written] != null) {
                throw new RexToXolve.Refused("${f.fileName} was written before column '${narrowed[written].name()}' was narrowed to ${narrowed[written].type()}")
            }
            try {
                format.sources(f, schema, names)
            } catch (UnsupportedOperationException e) {
                throw new RexToXolve.Refused(e.message)
            }
        }
    }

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

    /** the table for Xolve's SQL front end: its row type from Paimon's schema, pruning from WHERE */
    ParquetTable sqlTable() { new PaimonSqlTable(this) }

    @CompileStatic
    static class PaimonSqlTable extends ParquetTable {
        final XolvePaimon paimon

        private final Planned planned

        PaimonSqlTable(XolvePaimon paimon) { this(paimon, paimon.plan()) }

        private PaimonSqlTable(XolvePaimon paimon, Planned planned) {
            super(Path.of(paimon.table.name()), planned.files)
            this.paimon = paimon
            this.planned = planned
        }

        ScanFormat getFormat() { planned == null ? ParquetFormat.INSTANCE : planned.format }

        RelDataType getRowType(RelDataTypeFactory types) {
            def builder = types.builder()
            planned.schema.fields.each { DataField f ->
                def sql = sqlType(f.type())
                if (f.type() instanceof DecimalType) {
                    def d = (DecimalType) f.type()
                    if (isRead(d)) builder.add(f.name(), types.createTypeWithNullability(types.createSqlType(SqlTypeName.DECIMAL, d.precision, d.scale), d.nullable))
                }
                if (sql != null) builder.add(f.name(), types.createTypeWithNullability(types.createSqlType(sql), f.type().nullable))
            }
            builder.build()
        }

        private static SqlTypeName sqlType(DataType t) {
            switch (t.typeRoot) {
                case DataTypeRoot.INTEGER: return SqlTypeName.INTEGER
                case DataTypeRoot.BIGINT: return SqlTypeName.BIGINT
                case DataTypeRoot.DATE: return SqlTypeName.DATE
                case DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE: return ((TimestampType) t).precision <= 6 ? SqlTypeName.TIMESTAMP : null
                case DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE: return ((org.apache.paimon.types.LocalZonedTimestampType) t).precision <= 6 ? SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE : null
                case DataTypeRoot.FLOAT: return SqlTypeName.REAL
                case DataTypeRoot.DOUBLE: return SqlTypeName.DOUBLE
                case DataTypeRoot.VARCHAR: return SqlTypeName.VARCHAR
                default: return null           // columns Xolve's scan can't decode yet are left out
            }
        }

        List<Path> filesFor(Expr filter) {
            def now = paimon.plan(filter, null, false)
            // the format has the deletion vectors this table was planned with
            now.files.each { Path f ->
                if (now.deletes[f] != planned.deletes[f]) throw new IllegalStateException("rows of ${f.fileName} were deleted since the table was planned: load the table again")
            }
            now.files
        }

        String describePruning(Expr filter) { paimon.plan(filter, null, false).toString() }
    }

    // ---- Xolve's filter as a Paimon predicate, for pruning only

    /**
     * Conservative, as for Iceberg: what isn't translated is null (prunes nothing). A comparison is
     * translated only when its literal has the column's own type, so Paimon compares statistics
     * exactly as the kernels compare values. An AND keeps what it can, an OR only if both sides
     * translate, and a NOT nothing.
     */
    static Predicate toPaimon(Expr e, RowType type) {
        def builder = new PredicateBuilder(type)
        switch (e) {
            case Logic:
                def l = (Logic) e
                def a = toPaimon(l.left, type), b = toPaimon(l.right, type)
                if (l.op == 'and') return a == null ? b : b == null ? a : PredicateBuilder.and(a, b)
                return a == null || b == null ? null : PredicateBuilder.or(a, b)
            case IsNull:
                def n = (IsNull) e
                if (!(n.operand instanceof Col)) return null
                int i = type.getFieldIndex(((Col) n.operand).name)
                if (i < 0) return null
                return n.negated ? builder.isNotNull(i) : builder.isNull(i)
            case Cmp:
                return comparison((Cmp) e, type, builder)
        }
        null
    }

    private static Predicate comparison(Cmp c, RowType type, PredicateBuilder builder) {
        if (c.totalOrder) return null
        Col col; Lit lit; String op = c.op
        if (c.left instanceof Col && c.right instanceof Lit) { col = (Col) c.left; lit = (Lit) c.right }
        else if (c.left instanceof Lit && c.right instanceof Col) { col = (Col) c.right; lit = (Lit) c.left; op = flip(op) }
        else return null
        int i = type.getFieldIndex(col.name)
        if (i < 0 || lit.value == null) return null
        Object value
        double d = lit.value.doubleValue()
        switch (type.getTypeAt(i).typeRoot) {
            case DataTypeRoot.INTEGER:
                // an int literal, or a float one holding an integer the kernels compare exactly
                if (lit.type != 'int' && (lit.type == 'double' || d != Math.rint(d) || Math.abs(d) >= (1 << 24))) return null
                value = (int) d; break
            case DataTypeRoot.BIGINT:
                if (lit.type != 'int' && lit.type != 'long') return null
                value = lit.value.longValue(); break
            case DataTypeRoot.FLOAT:
                if (lit.type != null && lit.type != 'float' && lit.type != 'int') return null
                value = lit.value.floatValue(); break
            case DataTypeRoot.DOUBLE:
                value = lit.inDouble(); break
            case DataTypeRoot.DECIMAL:
                // the units Xolve SQL compares, as the number they stand for
                if (lit.type != 'long') return null
                def t = (DecimalType) type.getTypeAt(i)
                def v = BigDecimal.valueOf(lit.value.longValue(), t.scale)
                if (v.precision() > t.precision) return null             // past what the type holds
                value = org.apache.paimon.data.Decimal.fromBigDecimal(v, t.precision, t.scale); break
            case DataTypeRoot.DATE:
                if (lit.type != 'int') return null
                value = lit.value.intValue(); break
            case DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE:
                if (lit.type != 'long' || ((TimestampType) type.getTypeAt(i)).precision != 6) return null
                value = org.apache.paimon.data.Timestamp.fromMicros(lit.value.longValue()); break
            case DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                if (lit.type != 'long' || ((org.apache.paimon.types.LocalZonedTimestampType) type.getTypeAt(i)).precision != 6) return null
                value = org.apache.paimon.data.Timestamp.fromMicros(lit.value.longValue()); break
            default:
                return null
        }
        switch (op) {
            case '>': return builder.greaterThan(i, value)
            case '>=': return builder.greaterOrEqual(i, value)
            case '<': return builder.lessThan(i, value)
            case '<=': return builder.lessOrEqual(i, value)
            case '==': return builder.equal(i, value)
            default: return null      // != prunes little and NaN makes it subtle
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
