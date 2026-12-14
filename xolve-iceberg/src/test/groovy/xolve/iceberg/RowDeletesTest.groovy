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
import org.apache.iceberg.DataFile
import org.apache.iceberg.DeleteFile
import org.apache.iceberg.FileFormat
import org.apache.iceberg.PartitionKey
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Table
import org.apache.iceberg.TableProperties
import org.apache.iceberg.data.GenericRecord
import org.apache.iceberg.data.parquet.GenericParquetWriter
import org.apache.iceberg.deletes.BaseDVFileWriter
import org.apache.iceberg.deletes.PositionDelete
import org.apache.iceberg.hadoop.HadoopTables
import org.apache.iceberg.io.OutputFileFactory
import org.apache.iceberg.parquet.Parquet
import org.apache.iceberg.types.Types
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend
import xolve.io.TableCache
import xolve.sql.RexToXolve
import xolve.sql.XolveSql

import java.nio.file.Path
import java.util.function.Function

import static org.junit.jupiter.api.Assertions.assertThrows
import static xolve.iceberg.SchemaEvolutionTest.append
import static xolve.iceberg.SchemaEvolutionTest.iceberg
import static xolve.iceberg.SchemaEvolutionTest.same

/**
 * Rows deleted by position, every cell against Iceberg's own generic reader: position delete files
 * (format v2, one for several data files, or several for one), deletion vectors (v3, each replacing the last),
 * a v2 table upgraded, deletes before and after schema changes, older snapshots; and equality deletes refused.
 */
class RowDeletesTest {
    @TempDir
    Path dir

    @AfterEach
    void noCache() { TableCache.disable() }

    Table create(String name, int version = 2) {
        new HadoopTables(new Configuration()).create(SchemaEvolutionTest.START, PartitionSpec.unpartitioned(),
                [(TableProperties.FORMAT_VERSION): "$version".toString()], dir.resolve(name).toString())
    }

    static List<DataFile> dataFiles(Table t) {
        t.newScan().planFiles().withCloseable { tasks -> tasks.collect { it.file() } }.sort { it.location() }
    }

    static PartitionKey keyOf(Table t, DataFile f) {
        if (!t.spec().partitioned) return null
        def key = new PartitionKey(t.spec(), t.schema())
        key.set(0, f.partition().get(0, Object))
        key
    }

    /** one position delete file naming rows of each of these files (of one partition) */
    static DeleteFile positions(Table t, Map<DataFile, List<Long>> rows) {
        def writer = Parquet.writeDeletes(t.io().newOutputFile("${t.location()}/data/deletes-${UUID.randomUUID()}.parquet"))
                .withSpec(t.spec()).withPartition(keyOf(t, rows.keySet()[0])).overwrite().buildPositionWriter()
        writer.withCloseable { w -> rows.sort { it.key.location() }.each { f, ps -> ps.sort(false).each { w.write(PositionDelete.create().set(f.location(), it)) } } }
        writer.toDeleteFile()
    }

    /** deletion vectors, in one Puffin file: each has the rows of the file's last one too, which it replaces */
    static void vectors(Table t, Map<DataFile, List<Long>> rows) {
        def current = t.newScan().planFiles().withCloseable { tasks -> tasks.collectEntries { [it.file().location(), it.deletes()] } }
        def loader = new org.apache.iceberg.data.BaseDeleteLoader({ DeleteFile d -> t.io().newInputFile(d) } as Function)
        def writer = new BaseDVFileWriter(OutputFileFactory.builderFor(t, 1, 1).format(FileFormat.PUFFIN).build(),
                { String f -> current[f] ? loader.loadPositionDeletes(current[f], f) : null } as Function)
        rows.each { f, ps -> ps.each { writer.delete(f.location(), it, t.spec(), keyOf(t, f)) } }
        writer.close()
        def result = writer.result()
        def delta = t.newRowDelta().validateFromSnapshot(t.currentSnapshot().snapshotId())
        result.deleteFiles().each { delta.addDeletes(it) }
        result.rewrittenDeleteFiles().each { delta.removeDeletes(it) }
        delta.commit()
    }

    static List<Long> some(DataFile f, int seed, double share) {
        def random = new Random(seed)
        (0L..<f.recordCount()).findAll { random.nextDouble() < share }
    }

    static int deleted(Table t) {
        def planned = XolveIceberg.load(t.location()).plan()
        planned.files.sum(0) { Path f -> planned.format.deletedRows(f)?.cardinality() ?: 0 } as int
    }

    @Test
    void positionDeleteFiles() {
        def t = create('positions')
        3.times { append(t, it * 5_000, 5_000) }
        def files = dataFiles(t)
        def a = some(files[0], 1, 0.01), b = some(files[1], 2, 0.4)
        t.newRowDelta().addDeletes(positions(t, [(files[0]): a, (files[1]): b])).commit()
        same(t)
        assert deleted(t) == a.size() + b.size()
        long before = t.currentSnapshot().snapshotId()
        def c = some(files[0], 3, 0.1)                                         // a second file for the same data, some rows twice
        t.newRowDelta().addDeletes(positions(t, [(files[0]): c])).commit()
        same(t)
        assert deleted(t) == (a + c).toSet().size() + b.size()
        same(t, before)                                                        // as it was, from the same data files
        def first = t.history()[2].snapshotId()
        assert iceberg(t, first).size() == 15_000
        same(t, first)
        // rows appended after the deletes aren't touched by them
        append(t, 15_000, 1_000)
        same(t)
    }

    @Test
    void deletionVectorsEachReplacingTheLast() {
        def t = create('vectors', 3)
        3.times { append(t, it * 5_000, 5_000) }
        def files = dataFiles(t)
        vectors(t, [(files[0]): some(files[0], 1, 0.01), (files[2]): some(files[2], 2, 0.6)])
        same(t)
        int once = deleted(t)
        long before = t.currentSnapshot().snapshotId()
        vectors(t, [(files[0]): some(files[0], 3, 0.2), (files[1]): (1_000L..<3_000L).toList()])
        same(t)
        assert deleted(t) > once + 2_000
        same(t, before)
        // a file with none of its rows left
        vectors(t, [(files[1]): (0L..<files[1].recordCount()).toList()])
        same(t)
    }

    @Test
    void aV2TableUpgradedMidway() {
        def t = create('upgraded')
        append(t, 0, 5_000)
        def f = dataFiles(t)[0]
        t.newRowDelta().addDeletes(positions(t, [(f): some(f, 1, 0.1)])).commit()
        t.updateProperties().set('format-version', '3').commit()
        same(t)
        int old = deleted(t)
        vectors(t, [(f): some(f, 2, 0.1)])                                     // takes over the position deletes
        same(t)
        assert deleted(t) > old
    }

    @Test
    void deletesAroundSchemaChanges() {
        def t = create('changing', 3)
        append(t, 0, 5_000)
        def old = dataFiles(t)[0]
        vectors(t, [(old): some(old, 1, 0.3)])
        t.updateSchema().renameColumn('a', 'b2').deleteColumn('s').commit()
        t.updateSchema().addColumn('s', Types.IntegerType.get()).updateColumn('x', Types.DoubleType.get()).commit()
        append(t, 5_000, 5_000)
        same(t)
        dataFiles(t).each { vectors(t, [(it): some(it, 5, 0.3)]) }
        same(t)
    }

    @Test
    void sqlOverAPartitionedTableWithDeletes() {
        def t = SalesTable.create(dir.resolve('sales').toString(), 8_000, 2)
        dataFiles(t).eachWithIndex { f, i -> if (i % 2 == 0) t.newRowDelta().addDeletes(positions(t, [(f): some(f, i, 0.25)])).commit() }
        def table = XolveIceberg.load(t.location()).sqlTable()
        def sql = new XolveSql().table('sales', table)
        def rows = XolveIcebergTest.icebergRows(t)
        assert rows.size() < 16_000
        [['', { true }], [' WHERE region IN (2, 5) AND price > 20', { Map r -> r.region in [2, 5] && r.price > 20f }],
         [" WHERE category = 'books'", { Map r -> r.category == 'books' }]].each { where, Closure keep ->
            def got = sql.execute("SELECT region, COUNT(*), COUNT(review), MAX(id) FROM sales$where GROUP BY region".toString(), new CpuBackend()).rows.sort { it[0] }
            def want = rows.findAll(keep).groupBy { it.region }.sort()
            assert got == want.collect { k, v -> [k, v.size(), v.count { it.review != null }, v*.id.max()] }, where
        }
        assert sql.plan('SELECT COUNT(*) FROM sales WHERE price > 0').describe[0].contains('with deleted rows')
    }

    /** the table object sees its own later commits: the same data files, but not with the deletes it was planned with */
    @Test
    void aTableChangedSinceItWasPlannedIsNotReadWithTheOldDeletes() {
        def t = create('later', 3)
        append(t, 0, 2_000)
        def f = dataFiles(t)[0]
        vectors(t, [(f): [5L]])
        def loaded = XolveIceberg.load(t.location())
        def sql = new XolveSql().table('t', loaded.sqlTable())
        def text = 'SELECT COUNT(*) FROM t WHERE id >= 0'
        assert sql.execute(text, new CpuBackend()).rows[0][0] == 1_999
        vectors(loaded.table, [(f): [6L, 7L]])
        def e = assertThrows(IllegalStateException) { sql.execute(text, new CpuBackend()) }
        assert e.message.contains('load the table again'), e.message
        assert new XolveSql().table('t', loaded.sqlTable()).execute(text, new CpuBackend()).rows[0][0] == 1_997
    }

    @Test
    void equalityDeletesAreRefused() {
        def t = create('equality')
        append(t, 0, 1_000)
        def ids = t.schema().select('id')
        def writer = Parquet.writeDeletes(t.io().newOutputFile("${t.location()}/data/eq-${UUID.randomUUID()}.parquet"))
                .withSpec(t.spec()).rowSchema(ids).equalityFieldIds(1).createWriterFunc { s, type -> GenericParquetWriter.create(s, type) }
                .overwrite().buildEqualityWriter()
        writer.withCloseable { w -> w.write(GenericRecord.create(ids).copy([id: 3])) }
        t.newRowDelta().addDeletes(writer.toDeleteFile()).commit()
        assert iceberg(t).size() == 999
        def e = assertThrows(RexToXolve.Refused) { XolveIceberg.load(t.location()).plan() }
        assert e.message.contains('equality delete file'), e.message
    }
}
