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
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.util.Text
import org.apache.calcite.DataContext
import org.apache.calcite.jdbc.JavaTypeFactoryImpl
import org.apache.calcite.rel.type.RelDataType
import org.apache.calcite.linq4j.Enumerable
import org.apache.calcite.linq4j.Linq4j
import org.apache.calcite.schema.ScannableTable
import org.apache.calcite.schema.Statistic
import org.apache.calcite.schema.Statistics
import org.apache.calcite.schema.impl.AbstractTable
import xolve.io.ScanFormat
import xolve.memory.DeviceBatch

import java.nio.file.Path

/**
 * Files of one format (Parquet's or ORC's) as a Calcite table. Subclasses give the row type and row
 * count from the format's metadata; Calcite only plans against it, and Xolve scans the files with
 * the format's scan.
 */
@CompileStatic
abstract class FileTable extends AbstractTable implements ScannableTable {
    final Path path
    final List<Path> files

    FileTable(Path path, List<Path> files) {
        this.path = path
        this.files = files
        if (!files) throw new IllegalArgumentException("no ${format.name} files at $path")
    }

    abstract ScanFormat getFormat()

    /** the number of rows, from the files' metadata */
    abstract long getRows()

    Statistic getStatistic() { Statistics.of((double) rows, null) }

    /**
     * The files a scan with this filter needs to read (the filter is still applied to every row):
     * all of them here; a table format with partitions and column statistics can prune.
     */
    List<Path> filesFor(xolve.expr.Expr filter) { files }

    /** the DECIMAL columns of a table, and their scales: what Xolve reads them as units of */
    static Map<String, Integer> scales(RelDataType row) {
        row.fieldList.findAll { it.type.sqlTypeName == org.apache.calcite.sql.type.SqlTypeName.DECIMAL }.collectEntries { [it.name, it.type.scale] } as Map<String, Integer>
    }

    /** what filesFor did, for EXPLAIN */
    String describePruning(xolve.expr.Expr filter) { "${files.size()} file(s)" }

    /**
     * Row at a time, for Calcite's own (Enumerable) execution: not how Xolve runs a query, but an
     * independent implementation to check Xolve's answers against.
     */
    Enumerable<Object[]> scan(DataContext root) {
        List<String> columns = getRowType(new JavaTypeFactoryImpl()).fieldNames
        List<Object[]> out = []
        new RootAllocator().withCloseable { BufferAllocator allocator ->
            def scan = format.open(files, columns, allocator, 64 * 1024, null)
            try {
                def scales = scales(getRowType(new JavaTypeFactoryImpl()))
                if (scales) ((xolve.ops.DecimalScan) scan).readUnits(scales)
                DeviceBatch b
                while ((b = scan.next()) != null) {
                    def vectors = columns.collect { b.vector(it) }
                    for (int r = 0; r < b.rowCount; r++) {
                        Object[] row = new Object[vectors.size()]
                        for (int c = 0; c < row.length; c++) {
                            def o = vectors[c].getObject(r)
                            // Calcite's runtime holds a TIMESTAMP as milliseconds
                            def scale = scales[columns[c]]
                            if (o instanceof Long && vectors[c] instanceof org.apache.arrow.vector.TimeStampVector) { row[c] = Math.floorDiv((Long) o, 1000L); continue }
                            row[c] = scale != null && o != null ? (Object) BigDecimal.valueOf((Long) o, scale) : o instanceof Text ? o.toString() : o instanceof java.time.LocalDateTime ?
                                    (Object) ((java.time.LocalDateTime) o).toInstant(java.time.ZoneOffset.UTC).toEpochMilli() : o
                        }
                        out << row
                    }
                }
            } finally {
                scan.close()
            }
        }
        Linq4j.asEnumerable(out)
    }
}
