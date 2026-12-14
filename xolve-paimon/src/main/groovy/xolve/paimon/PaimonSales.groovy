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
import org.apache.paimon.catalog.Catalog
import org.apache.paimon.catalog.CatalogContext
import org.apache.paimon.catalog.CatalogFactory
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.data.BinaryRow
import org.apache.paimon.disk.IOManager
import org.apache.paimon.data.BinaryString
import org.apache.paimon.data.GenericRow
import org.apache.paimon.fs.Path as PaimonPath
import org.apache.paimon.schema.Schema
import org.apache.paimon.table.Table
import org.apache.paimon.table.sink.BatchTableWrite
import org.apache.paimon.table.sink.BatchWriteBuilder
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.DataTypes
import xolve.io.SalesData

/**
 * The sales data set as Paimon tables, written with Paimon's own writer into a filesystem catalog:
 * an append table partitioned by region, and a primary-key table (key {@code id}, 4 buckets) whose
 * second commit updates rows of the first, so its splits need a merge until it is fully compacted.
 */
@CompileStatic
class PaimonSales {
    static final String DATABASE = 'shop'

    static Schema.Builder columns() {
        Schema.newBuilder()
                .column('id', DataTypes.INT().notNull())
                .column('region', DataTypes.INT().notNull())
                .column('price', DataTypes.FLOAT().notNull())
                .column('qty', DataTypes.FLOAT())
                .column('tax', DataTypes.FLOAT().notNull())
                .column('category', DataTypes.STRING().notNull())
                .column('review', DataTypes.STRING())
                .option('file.format', 'parquet')
    }

    static Catalog catalog(String warehouse) {
        CatalogFactory.createCatalog(CatalogContext.create(new PaimonPath(warehouse)))
    }

    /** an append table partitioned by region: `commits` commits of rowsPerCommit rows */
    static Table appendTable(Catalog catalog, String name, int rowsPerCommit, int commits = 2) {
        def id = recreate(catalog, name, columns().partitionKeys('region').build())
        def table = catalog.getTable(id)
        (0..<commits).each { int c -> write(table, SalesData.rows(rowsPerCommit, 42 + c, c * rowsPerCommit)) }
        catalog.getTable(id)
    }

    /**
     * A primary-key table: the first commit writes ids 0..rows-1, the second rewrites every other one
     * of them with new values, so a bucket holds two sorted runs to merge.
     */
    static Table keyedTable(Catalog catalog, String name, int rows, Map<String, String> options = [:]) {
        def builder = columns().primaryKey('id').option('bucket', '4')
        options.each { k, v -> builder.option(k, v) }
        def id = recreate(catalog, name, builder.build())
        def table = catalog.getTable(id)
        write(table, SalesData.rows(rows, 42, 0))
        List<Map<String, Object>> updates = SalesData.rows(rows, 43, 0).toList().findAll { Map<String, Object> r -> ((Integer) r.id) % 2 == 0 }
        write(table, updates.iterator())
        catalog.getTable(id)
    }

    /** a full compaction of every bucket: afterwards each bucket is one sorted run, readable without a merge */
    static Table fullyCompact(Catalog catalog, Table table) {
        BatchWriteBuilder builder = table.newBatchWriteBuilder()
        Set<List<Object>> buckets = [] as Set
        table.newReadBuilder().newScan().plan().splits().each { s ->
            def d = (DataSplit) s
            buckets << ([d.partition(), d.bucket()] as List<Object>)
        }
        BatchTableWrite w = builder.newWrite().withIOManager(ioManager())
        try {
            buckets.each { List<Object> pb -> w.compact((BinaryRow) pb[0], (int) pb[1], true) }
            List<CommitMessage> messages = w.prepareCommit()
            builder.newCommit().withCloseable { it.commit(messages) }
        } finally {
            w.close()
        }
        catalog.getTable(Identifier.create(DATABASE, table.name()))
    }

    static void write(Table table, Iterator<Map<String, Object>> rows) {
        BatchWriteBuilder builder = table.newBatchWriteBuilder()
        BatchTableWrite w = builder.newWrite().withIOManager(ioManager())
        try {
            rows.each { Map<String, Object> r ->
                w.write(GenericRow.of(r.id, r.region, r.price, r.qty, r.tax,
                        BinaryString.fromString((String) r.category),
                        r.review == null ? null : BinaryString.fromString((String) r.review)))
            }
            List<CommitMessage> messages = w.prepareCommit()
            builder.newCommit().withCloseable { it.commit(messages) }
        } finally {
            w.close()
        }
    }

    /** spill space: Paimon's lookups (deletion vectors, lookup compaction) need a temp directory */
    private static IOManager ioManager() { IOManager.create(System.getProperty('java.io.tmpdir')) }

    private static Identifier recreate(Catalog catalog, String name, Schema schema) {
        catalog.createDatabase(DATABASE, true)
        def id = Identifier.create(DATABASE, name)
        catalog.dropTable(id, true)
        catalog.createTable(id, schema, false)
        id
    }
}
