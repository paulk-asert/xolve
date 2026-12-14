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
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.PartitionKey
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Schema
import org.apache.iceberg.Table
import org.apache.iceberg.TableProperties
import org.apache.iceberg.data.GenericRecord
import org.apache.iceberg.data.Record
import org.apache.iceberg.data.parquet.GenericParquetWriter
import org.apache.iceberg.hadoop.HadoopTables
import org.apache.iceberg.io.DataWriter
import org.apache.iceberg.parquet.Parquet
import org.apache.iceberg.types.Types
import xolve.io.SalesData

/**
 * The sales data set as an Iceberg table (format v2, partitioned by region), written with
 * Iceberg's own Parquet writer: each append is one snapshot with one data file per region.
 */
@CompileStatic
class SalesTable {
    static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, 'id', Types.IntegerType.get()),
            Types.NestedField.required(2, 'region', Types.IntegerType.get()),
            Types.NestedField.required(3, 'price', Types.FloatType.get()),
            Types.NestedField.optional(4, 'qty', Types.FloatType.get()),
            Types.NestedField.required(5, 'tax', Types.FloatType.get()),
            Types.NestedField.required(6, 'category', Types.StringType.get()),
            Types.NestedField.optional(7, 'review', Types.StringType.get()))

    static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity('region').build()

    /** creates the table at location (replacing one there) with `appends` snapshots of rowsPerAppend rows */
    static Table create(String location, int rowsPerAppend, int appends = 2) {
        def tables = new HadoopTables(new Configuration())
        if (tables.exists(location)) tables.dropTable(location)
        Table table = tables.create(SCHEMA, SPEC, [(TableProperties.FORMAT_VERSION): '2'], location)
        (0..<appends).each { int a -> append(table, SalesData.rows(rowsPerAppend, 42 + a, a * rowsPerAppend)) }
        table
    }

    /** one snapshot: the rows split by partition, one Parquet data file each */
    static void append(Table table, Iterator<Map<String, Object>> rows) {
        Map<Integer, List<Record>> byRegion = [:]
        rows.each { Map<String, Object> r ->
            Record rec = GenericRecord.create(SCHEMA)
            SCHEMA.columns().each { Types.NestedField f -> rec.setField(f.name(), r[f.name()]) }
            byRegion.computeIfAbsent((Integer) r.region) { [] } << rec
        }
        def append = table.newAppend()
        byRegion.each { Integer region, List<Record> records ->
            def key = new PartitionKey(SPEC, SCHEMA)
            key.partition(records[0])
            String path = "${table.location()}/data/region=$region/${UUID.randomUUID()}.parquet"
            DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(path))
                    .forTable(table).withSpec(SPEC).withPartition(key)
                    .createWriterFunc({ Schema s, org.apache.parquet.schema.MessageType t -> GenericParquetWriter.create(s, t) } as java.util.function.BiFunction<Schema, org.apache.parquet.schema.MessageType, org.apache.iceberg.parquet.ParquetValueWriter<?>>)
                    .overwrite().build()
            try {
                records.each { writer.write(it) }
            } finally {
                writer.close()
            }
            append.appendFile(writer.toDataFile())
        }
        append.commit()
    }
}
