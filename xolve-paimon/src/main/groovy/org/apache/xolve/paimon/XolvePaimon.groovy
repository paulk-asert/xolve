package org.apache.xolve.paimon

import groovy.transform.CompileStatic
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.paimon.catalog.Catalog
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.predicate.Predicate
import org.apache.paimon.predicate.PredicateBuilder
import org.apache.paimon.table.Table
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.table.source.DeletionFile
import org.apache.paimon.table.source.RawFile
import org.apache.paimon.table.source.Split
import org.apache.paimon.types.DataField
import org.apache.paimon.types.DataType
import org.apache.paimon.types.DataTypeRoot
import org.apache.paimon.types.RowType
import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.xolve.Query
import org.apache.xolve.expr.*
import org.apache.xolve.sql.ParquetTable
import org.apache.xolve.sql.RexToXolve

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
 * full compaction. Refused, with the reason, rather than read wrongly: splits that need a merge on
 * read (a primary-key bucket with more than one sorted run), splits with deletion vectors, files that
 * aren't Parquet or are read in part, and files whose columns don't carry the current schema's names
 * (after a rename, Paimon matches columns by field id; this reader matches by name).
 */
@CompileStatic
class XolvePaimon {
    final Table table

    XolvePaimon(Table table) { this.table = table }

    static XolvePaimon load(Catalog catalog, String database, String name) {
        new XolvePaimon(catalog.getTable(Identifier.create(database, name)))
    }

    /** a scan's plan: the files, how many the table had, and what pruned them */
    static class Planned {
        List<Path> files
        int total
        Predicate pruning
        Long snapshotId
        String toString() { "${files.size()} of $total data file(s)${pruning != null ? ", pruned by $pruning" : ''}${snapshotId != null ? " at snapshot $snapshotId" : ''}" }
    }

    /** the data files of the latest (or a given) snapshot a scan with this filter needs */
    Planned plan(Expr filter = null, Long snapshotId = null) {
        Table t = snapshotId == null ? table : table.copy(['scan.snapshot-id': snapshotId.toString()])
        Predicate pruning = filter == null ? null : toPaimon(filter, t.rowType())
        int total = (int) splits(t, null).sum { Split s -> ((DataSplit) s).dataFiles().size() } ?: 0
        List<Path> files = []
        for (Split s : splits(t, pruning)) {
            def split = (DataSplit) s
            String where = "bucket ${split.bucket()}${t.partitionKeys() ? " of partition ${partitionOf(t, split)}" : ''}"
            List<DeletionFile> deletions = split.deletionFiles().orElse([])
            if (deletions.any { it != null }) {
                throw new RexToXolve.Refused("$where has deletion vectors: they aren't supported yet")
            }
            List<RawFile> raw = split.convertToRawFiles().orElse(null)
            if (raw == null) {
                throw new RexToXolve.Refused("$where needs a merge on read (${split.dataFiles().size()} files in more than " +
                        "one sorted run): fully compact the table, or read its read-optimized view (${table.name()}\$ro)")
            }
            raw.each { RawFile f ->
                if (f.format() != 'parquet') throw new RexToXolve.Refused("${f.path()} is ${f.format()}, not Parquet")
                if (f.offset() != 0 || f.length() != f.fileSize()) throw new RexToXolve.Refused("${f.path()} is read in part (bytes ${f.offset()}+${f.length()})")
                files << Path.of(URI.create(f.path().startsWith('/') ? 'file:' + f.path() : f.path()))
            }
        }
        checkColumns(t, files)
        new Planned(files: files, total: total, pruning: pruning, snapshotId: snapshotId)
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

    /** the schema's column names must be in each file: after a rename they aren't (Paimon reads by field id) */
    private static void checkColumns(Table t, List<Path> files) {
        Set<String> wanted = t.rowType().fieldNames as Set
        files.each { Path f ->
            def names = ParquetFileReader.open(org.apache.xolve.io.PathInputFiles.inputFile(f), ParquetReadOptions.builder(new PlainParquetConfiguration()).build())
                    .withCloseable { it.footer.fileMetaData.schema.fields*.name } as Set
            def missing = wanted - names
            if (missing) throw new RexToXolve.Refused("${f.fileName} has no column(s) $missing: renamed since it was written? (Paimon matches columns by field id; this reader by name)")
        }
    }

    /** a Query over the files the filter needs, with the filter applied (Groovy syntax, as Query takes) */
    Query query(String filter = null, Long snapshotId = null) {
        Expr f = filter == null ? null : ExprParser.parse(filter)
        def planned = plan(f, snapshotId)
        def q = Query.parquet((planned.files ?: plan(null, snapshotId).files.take(1)) as Object[])
        f == null ? q : q.filter(f)
    }

    /** the table for Xolve's SQL front end: its row type from Paimon's schema, pruning from WHERE */
    ParquetTable sqlTable() { new PaimonSqlTable(this) }

    @CompileStatic
    static class PaimonSqlTable extends ParquetTable {
        final XolvePaimon paimon

        PaimonSqlTable(XolvePaimon paimon) {
            super(Path.of(paimon.table.name()), paimon.plan().files)
            this.paimon = paimon
        }

        RelDataType getRowType(RelDataTypeFactory types) {
            def builder = types.builder()
            paimon.table.rowType().fields.each { DataField f ->
                def sql = sqlType(f.type())
                if (sql != null) builder.add(f.name(), types.createTypeWithNullability(types.createSqlType(sql), f.type().nullable))
            }
            builder.build()
        }

        private static SqlTypeName sqlType(DataType t) {
            switch (t.typeRoot) {
                case DataTypeRoot.INTEGER: return SqlTypeName.INTEGER
                case DataTypeRoot.BIGINT: return SqlTypeName.BIGINT
                case DataTypeRoot.FLOAT: return SqlTypeName.REAL
                case DataTypeRoot.DOUBLE: return SqlTypeName.DOUBLE
                case DataTypeRoot.VARCHAR: return SqlTypeName.VARCHAR
                default: return null           // columns Xolve's scan can't decode yet are left out
            }
        }

        List<Path> filesFor(Expr filter) { paimon.plan(filter).files }

        String describePruning(Expr filter) { paimon.plan(filter).toString() }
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
                if (lit.type != 'int' && lit.type != 'bigint') return null
                value = lit.value.longValue(); break
            case DataTypeRoot.FLOAT:
                if (lit.type != null && lit.type != 'float' && lit.type != 'int') return null
                value = lit.value.floatValue(); break
            case DataTypeRoot.DOUBLE:
                value = d; break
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
