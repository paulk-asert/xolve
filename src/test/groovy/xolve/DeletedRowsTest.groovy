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
package xolve

import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.hadoop.ParquetFileReader
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend
import xolve.io.FieldIdFormat
import xolve.io.PathInputFiles
import xolve.io.TableCache
import xolve.memory.Compaction

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows
import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.max
import static xolve.ops.HashAggregate.min
import static xolve.ops.HashAggregate.sum

/**
 * A table format's deleted rows (FieldIdFormat.deletedRows) are gone from every answer: against the
 * same query over the same files with the deleted ids filtered out in Groovy, for every column type
 * the scan reads, few and many deletes in runs and scattered, batches that cross row groups and
 * files, whole row groups deleted, with and without the cache, and through each operator that reads
 * a scan's batches itself.
 */
class DeletedRowsTest {
    @TempDir
    static Path dir
    static final int ROWS = 15_000, FILES = 3
    static List<Path> files = []
    static List<Map<String, Object>> rows = []
    static final List<FieldIdFormat.Column> COLUMNS = [
            new FieldIdFormat.Column(1, 'id', 'int', 'INT', false), new FieldIdFormat.Column(2, 'k', 'int', 'INT', true),
            new FieldIdFormat.Column(3, 'x', 'float', 'FLOAT', true), new FieldIdFormat.Column(4, 'y', 'double', 'DOUBLE', true),
            new FieldIdFormat.Column(5, 'big', 'bigint', 'BIGINT', true), new FieldIdFormat.Column(6, 'tag', 'string', 'STRING', true),
            new FieldIdFormat.Column(7, 'full', 'string', 'STRING', false), new FieldIdFormat.Column(8, 'emb', 'vector', 'FIXED', true, null, 2),
            new FieldIdFormat.Column(9, 'part', 'string', 'STRING', true), new FieldIdFormat.Column(10, 'later', 'int', 'INT', true)]

    @BeforeAll
    static void data() {
        def random = new Random(7)
        def maybe = { Object v -> random.nextInt(4) == 0 ? null : v }
        FILES.times { int f ->
            def part = (0..<ROWS).collect { int i ->
                [id: f * ROWS + i, k: maybe(random.nextInt(9)), x: maybe((float) (random.nextInt(4000) / 8f)), y: maybe(random.nextInt(9000) / 16d),
                 big: maybe((1L << 40) + random.nextInt(1000)), tag: maybe("tag-${random.nextInt(11)}".toString()),
                 full: 'v' * random.nextInt(5) + random.nextInt(3000), emb: maybe(String.format('%08d', i))] as Map<String, Object>
            }
            def path = dir.resolve("part-${f}.parquet")
            JoinTest.write(path, '''message m { required int32 id = 1; optional int32 k = 2; optional float x = 3; optional double y = 4; optional int64 big = 5;
                optional binary tag (UTF8) = 6; required binary full (UTF8) = 7; optional fixed_len_byte_array(8) emb = 8; }''', part)
            files << path
            rows.addAll(part)
        }
    }

    @AfterEach
    void off() { TableCache.disable() }

    static FieldIdFormat format(Map<Path, BitSet> deleted) {
        new FieldIdFormat(COLUMNS, null, files.withIndex().collectEntries { Path f, int i -> [f, [9: "p$i".toString()]] } as Map<Path, Map<Integer, Object>>, deleted)
    }

    /** the files' rows deleted where the test says so, by id */
    static Map<Path, BitSet> deleted(Closure<Boolean> test) {
        files.withIndex().collectEntries { Path f, int i ->
            def bits = new BitSet()
            ROWS.times { int r -> if (test(i * ROWS + r)) bits.set(r) }
            [f, bits]
        } as Map<Path, BitSet>
    }

    static Object plain(Object v) {
        v instanceof List ? v.collect { plain(it) } : v instanceof Number || v == null ? v : v.toString()
    }

    static List<String> text(List<Map<String, Object>> rs) { rs.collect { Map r -> r.collectEntries { k, v -> [k, plain(v)] }.toString() }.sort() }

    static List<String> run(Query q, int batch) { text(q.batchSize(batch).execute(new CpuBackend()).rows) }

    static Map<String, Closure<Boolean>> patterns() {
        def scattered = new Random(3), half = new Random(4)
        def few = (0..<60).collect { scattered.nextInt(ROWS * FILES) } as Set, many = (0..<ROWS * FILES).findAll { half.nextBoolean() } as Set
        [few         : { int id -> id in few },
         half        : { int id -> id in many },
         runs        : { int id -> (id.intdiv(37)) % 3 == 1 },
         ends        : { int id -> id % ROWS == 0 || id % ROWS == ROWS - 1 },
         'one file'  : { int id -> id >= ROWS && id < 2 * ROWS },
         'all but one': { int id -> id != ROWS + 4321 },
         all         : { int id -> true }]
    }

    /** every cell of the rows left, whichever way they come */
    @Test
    void everyCellOfTheRowsLeft() {
        patterns().each { String name, Closure<Boolean> gone ->
            def f = format(deleted(gone))
            def plainRows = run(Query.files(format([:]), files as Object[]), 4096)
            def ids = Query.files(format([:]), files as Object[]).execute(new CpuBackend()).rows
            def expected = text(ids.findAll { !gone(it.id as int) })
            assert plainRows.size() == ROWS * FILES
            [8, 1000, 4096, 65536].each { int batch ->
                assert run(Query.files(f, files as Object[]), batch) == expected, "$name, batches of $batch"
            }
            def cache = TableCache.enable('200MB')
            assert run(Query.files(f, files as Object[]), 1000) == expected, "$name, filling the cache"
            assert run(Query.files(f, files as Object[]), 4096) == expected, "$name, from the cache"
            // the cache holds the whole row groups: the same files without the deletes, or with others
            assert run(Query.files(format([:]), files as Object[]), 4096) == plainRows, name
            assert name == 'all' ? cache.hits == 0 : cache.hits > 0          // a row group with no rows left isn't read
            TableCache.disable()
        }
    }

    /** operators that read a scan's batches themselves: the fused aggregate, dense and hashed keys, string codes, joins, top k */
    @Test
    void everyOperatorOverAScan() {
        patterns().each { String name, Closure<Boolean> gone ->
            if (name == 'all') return
            def left = rows.findAll { !gone(it.id as int) }
            def scan = { -> Query.files(format(deleted(gone)), files as Object[]).batchSize(1000) }
            def all = scan().aggregate([], count(), sum('y')).execute(new CpuBackend()).rows[0]
            assert all.count == left.size(), name
            assert Math.abs((all.sum_y ?: 0d) - left.sum(0d) { it.y ?: 0d }) < 1e-6, name
            ['k', 'tag'].each { String key ->
                def got = scan().filter('x > 100').aggregate([key], count(), sum('y'), min('id'), max('id')).execute(new CpuBackend()).rows
                def want = left.findAll { it.x != null && it.x > 100f }.groupBy { it[key] }
                assert got.collect { plain(it[key]) } as Set == want.keySet(), "$name by $key"
                got.each { g ->
                    def w = want[plain(g[key])]
                    assert g.count == w.size() && g.min_id == w*.id.min() && g.max_id == w*.id.max(), "$name by $key"
                }
            }
            assert run(scan().filter("tag == 'tag-3'").project(id: 'id', tag: 'tag'), 1000) == text(left.findAll { it.tag == 'tag-3' }.collect { [id: it.id, tag: it.tag] }), name
            assert scan().project(id: 'id').topK(5, 'id').execute(new CpuBackend()).rows*.id == left*.id.sort().reverse().take(5), name
            // as both sides of a join
            def joined = scan().project(id: 'id', x: 'x').join(scan().project(id: 'id', full: 'full'), on: 'id').execute(new CpuBackend()).rows
            assert joined*.id.sort() == left*.id.sort(), name
        }
    }

    @Test
    void slicesAndPruningKeepTheirPositions() {
        def gone = { int id -> id % 5 == 2 }
        def f = format(deleted(gone))
        def blocks = ParquetFileReader.open(PathInputFiles.inputFile(files[1]), ParquetReadOptions.builder(new PlainParquetConfiguration()).build()).withCloseable { it.footer.blocks }
        assert blocks.size() > 2
        int start = blocks[0].rowCount as int, n = blocks[1].rowCount as int
        // the second row group alone: its first row isn't the file's
        def ids = Query.files(f, files as Object[]).over([(files[1]): [1]] as Map<Path, List<Integer>>).project(id: 'id').execute(new CpuBackend()).rows*.id
        assert ids == (ROWS + start..<ROWS + start + n).findAll { !gone(it) }
        // pruned to the row groups that can match
        def result = Query.files(f, files as Object[]).filter("id >= ${2 * ROWS - 10}").project(id: 'id').execute(new CpuBackend())
        assert result.rows*.id.sort() == (2 * ROWS - 10..<3 * ROWS).findAll { !gone(it) }
        assert result.profile.join('\n') =~ /row group\(s\) pruned/ && result.profile.join('\n') =~ /deleted row\(s\) left out/
    }

    @Test
    void runsOfLiveRows() {
        def bits = { int... on -> def b = new BitSet(); on.each { b.set(it) }; b }
        assert Compaction.liveRuns(bits(), 0, 10) == null
        assert Compaction.liveRuns(bits(9, 20), 10, 10) == null                 // on either side
        assert Compaction.liveRuns(bits(10), 10, 10) as List == [1, 9]
        assert Compaction.liveRuns(bits(19), 10, 10) as List == [0, 9]
        assert Compaction.liveRuns(bits(12, 13, 15), 10, 10) as List == [0, 2, 4, 1, 6, 4]
        assert Compaction.liveRuns(bits(10, 11, 12), 10, 3) as List == []
        def e = assertThrows(UnsupportedOperationException) { new FieldIdFormat.Positions('f.parquet').accept(1L << 33) }
        assert e.message.contains('f.parquet')
    }
}
