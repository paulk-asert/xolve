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

import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.DataFiles
import org.apache.iceberg.DeleteFile
import org.apache.iceberg.PartitionKey
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Schema
import org.apache.iceberg.Table
import org.apache.iceberg.TableProperties
import org.apache.iceberg.data.GenericRecord
import org.apache.iceberg.data.parquet.GenericParquetWriter
import org.apache.iceberg.hadoop.HadoopTables
import org.apache.iceberg.mapping.MappingUtil
import org.apache.iceberg.mapping.NameMappingParser
import org.apache.iceberg.parquet.Parquet
import org.apache.iceberg.types.Types
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend
import xolve.io.TableCache
import xolve.sql.XolveSql

import java.nio.file.Files
import java.nio.file.Path

import static xolve.iceberg.RowDeletesTest.dataFiles
import static xolve.iceberg.RowDeletesTest.deleted
import static xolve.iceberg.RowDeletesTest.positions
import static xolve.iceberg.RowDeletesTest.some
import static xolve.iceberg.RowDeletesTest.vectors
import static xolve.iceberg.SchemaEvolutionTest.START
import static xolve.iceberg.SchemaEvolutionTest.append
import static xolve.iceberg.SchemaEvolutionTest.iceberg
import static xolve.iceberg.SchemaEvolutionTest.same
import static xolve.iceberg.SchemaEvolutionTest.xolve

/** Rows deleted by value (equality deletes, as Flink's upserts write them), every cell against Iceberg's own generic reader. */
class EqualityDeletesTest {
    @TempDir
    Path dir

    @AfterEach
    void noCache() { TableCache.disable() }

    Table create(String name, int version = 2, Schema schema = START, PartitionSpec spec = PartitionSpec.unpartitioned()) {
        new HadoopTables(new Configuration()).create(schema, spec, [(TableProperties.FORMAT_VERSION): "$version".toString()], dir.resolve(name).toString())
    }

    /** a delete file of rows by the values of these columns, in the partition of {@code in} if the table has any */
    static DeleteFile byValue(Table t, List<String> columns, List<List> rows, Map<String, Object> partition = null) {
        def keys = t.schema().select(columns)
        def key = null
        if (t.spec().partitioned && partition != null) {
            key = new PartitionKey(t.spec(), t.schema())
            key.partition(GenericRecord.create(t.schema()).copy(partition))
        }
        def writer = Parquet.writeDeletes(t.io().newOutputFile("${t.location()}/data/eq-${UUID.randomUUID()}.parquet"))
                .withSpec(t.spec()).withPartition(key).rowSchema(keys).equalityFieldIds(columns.collect { t.schema().findField(it).fieldId() })
                .createWriterFunc { s, type -> GenericParquetWriter.create(s, type) }.overwrite().buildEqualityWriter()
        writer.withCloseable { w ->
            rows.each { row ->
                def r = GenericRecord.create(keys)
                columns.eachWithIndex { c, i -> r.setField(c, row[i]) }
                w.write(r)
            }
        }
        writer.toDeleteFile()
    }

    static void delete(Table t, List<String> columns, List<List> rows, Map<String, Object> partition = null) {
        t.newRowDelta().addDeletes(byValue(t, columns, rows, partition)).commit()
    }

    @Test
    void upserts() {
        def t = create('upserts')
        2.times { append(t, it * 5_000, 5_000) }
        long before = t.currentSnapshot().snapshotId()
        delete(t, ['id'], (0..<10_000).step(7).collect { [it] })
        same(t)
        assert deleted(t) == 1_429
        append(t, 0, 3)                      // the same ids again: a delete is for the rows there were before it
        same(t)
        assert iceberg(t).count { it.id == 0 } == 1
        // more, some of rows gone already, which the newest file's rows are deleted by too
        delete(t, ['id'], [[0], [7], [8], [99_999]])
        same(t)
        assert iceberg(t).count { it.id == 0 } == 0
        same(t, before)
        // and a file with none of its rows left
        delete(t, ['id'], (5_000..<10_000).collect { [it] })
        same(t)
    }

    @Test
    void keysOfSeveralColumnsAndNulls() {
        def t = create('keys')
        append(t, 0, 5_000)
        def rows = iceberg(t)
        delete(t, ['a', 's'], [[null, null], [2_003, 's5-1'], [2_004, null], [null, 's5-2']])
        same(t)
        int gone = rows.count { [it.a, it.s] in [[null, null], [2_003, 's5-1'], [2_004, null], [null, 's5-2']] }
        assert gone > 100 && deleted(t) == gone
        delete(t, ['d'], [[null], [java.time.LocalDate.of(2026, 3, 4)]])            // deletes by other columns beside them
        delete(t, ['s'], [['s5-5']])
        delete(t, ['x'], [[8.5f], [Float.NaN]])
        same(t)
        assert deleted(t) > gone
    }

    @Test
    void besideDeletesByPosition() {
        [2, 3].each { int version ->
            def t = create("both$version", version)
            2.times { append(t, it * 3_000, 3_000) }
            def f = dataFiles(t)
            def gone = { version == 2 ? t.newRowDelta().addDeletes(positions(t, it)).commit() : vectors(t, it) }
            gone([(f[0]): some(f[0], 1, 0.2)])
            delete(t, ['b'], [[3_001], [3_002], [null]])
            same(t)
            int n = deleted(t)
            delete(t, ['id'], [[1], [2], [3_500]])
            same(t)
            assert deleted(t) >= n
        }
    }

    @Test
    void keysOfColumnsThatHaveChanged() {
        def t = create('changed')
        append(t, 0, 3_000)
        delete(t, ['a'], [[2_001], [2_002]])
        t.updateSchema().renameColumn('a', 'alpha').updateColumn('a', Types.LongType.get()).commit()   // deleted as INT, read as BIGINT
        append(t, 3_000, 3_000)
        delete(t, ['alpha'], [[2_003L], [null]])
        same(t)
        t.updateSchema().deleteColumn('b').commit()
        t.updateSchema().addColumn('b', Types.IntegerType.get()).commit()
        delete(t, ['b'], [[null]])                                          // another column b, which no row has a value of yet
        assert XolveIceberg.load(t.location()).plan().files.every { Path f -> XolveIceberg.load(t.location()).plan().format.deletedRows(f).cardinality() == 3_000 }
    }

    /** the key's column has gone from the table since, and the rows it deleted stay deleted */
    @Test
    void aKeyThatWasDropped() {
        def t = create('dropped')
        append(t, 0, 3_000)
        def left = iceberg(t).findAll { !(it.b in [3_001, 3_002]) }*.id
        delete(t, ['b'], [[3_001], [3_002]])
        t.updateSchema().deleteColumn('b').commit()
        assert left.size() < 3_000 && xolve(XolveIceberg.load(t.location()).query())*.id == left
    }

    @Test
    void partitionsAndSql() {
        def spec = PartitionSpec.builderFor(START).identity('a').build()
        def t = create('parts', 2, START, spec)
        def withoutA = new Schema(START.columns().findAll { it.name() != 'a' })
        append(t, 0, 1_000, withoutA, [a: 5])                              // the key's value is in the metadata alone
        append(t, 1_000, 1_000, t.schema(), [a: 6])
        append(t, 2_000, 1_000, t.schema(), [a: 7])
        delete(t, ['a', 's'], [[5, 's5-1'], [5, 's5-2'], [6, 's5-3']], [a: 5])   // for the partition a = 5 alone
        delete(t, ['id'], [[1_001], [1_002]], [a: 6])
        same(t)
        def table = XolveIceberg.load(t.location())
        assert table.plan().deletes.size() == 2
        def sql = new XolveSql().table('t', table.sqlTable()), rows = iceberg(t)
        ['', ' WHERE a = 5', ' WHERE a IN (6, 7) AND x > 40', ' WHERE a = 7'].each { String where ->
            def keep = ['': { true }, ' WHERE a = 5': { it.a == 5 }, ' WHERE a IN (6, 7) AND x > 40': { it.a in [6, 7] && it.x != null && it.x > 40f }, ' WHERE a = 7': { it.a == 7 }][where]
            assert sql.execute("SELECT a, COUNT(*), COUNT(s), MAX(id) FROM t$where GROUP BY a".toString(), new CpuBackend()).rows.sort { it[0] } ==
                    rows.findAll(keep).groupBy { it.a }.sort().collect { k, v -> [k, v.size(), v.count { it.s != null }, v*.id.max()] }, where
        }
        assert sql.explain('SELECT COUNT(*) FROM t WHERE a = 5').contains('1 of 3 data file(s), 1 with deleted rows')
    }

    @Test
    void filesWithoutFieldIds() {
        def schema = new Schema(START.columns().findAll { it.name() != 'd' })
        def t = create('source', 2, schema)
        append(t, 0, 1_000)
        // the columns in another order than their ids, so that only the mapping finds them
        def file = XolveIceberg.load(t.location()).query().project(s: 's', b: 'b', id: 'id', x: 'x', a: 'a').write(dir.resolve('plain.parquet'), new CpuBackend()).files[0]
        def imported = create('imported', 2, schema)
        imported.updateProperties().set(TableProperties.DEFAULT_NAME_MAPPING, NameMappingParser.toJson(MappingUtil.create(schema))).commit()
        imported.newAppend().appendFile(DataFiles.builder(PartitionSpec.unpartitioned()).withPath(file.toString())
                .withFileSizeInBytes(Files.size(file)).withRecordCount(1_000).build()).commit()
        def left = iceberg(t).findAll { !(it.a in [2_001, 2_002, null]) }
        delete(imported, ['a'], [[2_001], [2_002], [null]])
        assert left.size() < 700 && xolve(XolveIceberg.load(imported.location()).query()).collect { it.sort() } == left.collect { it.sort() }
    }

    /** in a column that Xolve doesn't decode */
    @Test
    void aKeyInsideAStruct() {
        def schema = new Schema(Types.NestedField.required(1, 'id', Types.IntegerType.get()),
                Types.NestedField.optional(2, 'at', Types.StructType.of(Types.NestedField.optional(3, 'k', Types.IntegerType.get()))))
        def t = create('nested', 2, schema)
        def write = { writer, List rows -> writer.withCloseable { w -> rows.each { w.write(it) } }; writer }
        def at = { int k -> def r = GenericRecord.create(schema.findType('at').asStructType()); r.setField('k', k); r }
        t.newAppend().appendFile(write(Parquet.writeData(t.io().newOutputFile("${t.location()}/data/a.parquet")).schema(schema).withSpec(t.spec())
                .createWriterFunc { s, type -> GenericParquetWriter.create(s, type) }.build(), (0..<10).collect { GenericRecord.create(schema).copy([id: it, at: at(it)]) }).toDataFile()).commit()
        def keys = schema.select('at.k')
        t.newRowDelta().addDeletes(write(Parquet.writeDeletes(t.io().newOutputFile("${t.location()}/data/d.parquet")).withSpec(t.spec()).rowSchema(keys).equalityFieldIds(3)
                .createWriterFunc { s, type -> GenericParquetWriter.create(s, type) }.buildEqualityWriter(), [GenericRecord.create(keys).copy([at: at(3)])]).toDeleteFile()).commit()
        def left = org.apache.iceberg.data.IcebergGenerics.read(t).build().withCloseable { it.collect { it.getField('id') } }
        assert left == (0..<10).toList() - 3
        assert new XolveSql().table('t', XolveIceberg.load(t.location()).sqlTable()).execute('SELECT id FROM t', new CpuBackend()).rows*.get(0) == left
    }
}
