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

import org.apache.arrow.c.ArrowArray
import org.apache.arrow.c.ArrowArrayStream
import org.apache.arrow.c.ArrowSchema
import org.apache.arrow.c.Data
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.util.Text
import xolve.cdata.CData
import xolve.exec.CpuBackend
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.lang.foreign.Arena
import java.lang.foreign.FunctionDescriptor
import java.lang.foreign.Linker
import java.lang.foreign.MemorySegment
import java.lang.foreign.SymbolLookup
import java.lang.foreign.ValueLayout
import java.lang.invoke.MethodHandle
import java.nio.file.Path

import static xolve.ops.HashAggregate.*

/**
 * The FFM C Data export against two independent consumers: Arrow Java's own C Data importer (a
 * separate, JNI-based implementation) and a plain C program calling back through the structs.
 */
class CDataTest {
    @TempDir
    static Path dir

    @BeforeAll
    static void data() { SalesData.write(dir.resolve('sales'), 30_000, 2) }

    /** a filter (a selection on the batch), a computed column, NULLs and strings */
    static Query rowsQuery() {
        Query.parquet(dir.resolve('sales')).filter('price > 100')
                .project(id: 'id', category: 'category', qty: 'qty', revenue: 'price * qty * (1 + tax)', review: 'review')
    }

    static Query aggregateQuery() {
        Query.parquet(dir.resolve('sales')).filter('qty != null')
                .project(region: 'region', revenue: 'price * qty')
                .aggregate(['region'], sum('revenue'), count(), avg('revenue'))
    }

    static List<List<Object>> normalized(List<List<Object>> rows) {
        rows.collect { r -> r.collect { it instanceof Text ? it.toString() : it } }.sort { it.toString() }
    }

    static List<List<Object>> expected(Query q, List<String> columns) {
        normalized(q.execute(new CpuBackend()).rows.collect { Map r -> columns.collect { r[it] } })
    }

    @Test
    void arrowJavaImportsAnExportedBatch() {
        new RootAllocator().withCloseable { alloc ->
            def op = rowsQuery().build(new CpuBackend(), alloc)
            def batch = op.next()
            assert batch.selection != null                       // compacted on export
            List<List<Object>> want = normalized(Result.rowsOf(batch, Integer.MAX_VALUE).collect { Map r -> ['id', 'category', 'qty', 'revenue', 'review'].collect { r[it] } })
            def schema = ArrowSchema.allocateNew(alloc), array = ArrowArray.allocateNew(alloc)
            CData.exportBatch(batch, ['id', 'category', 'qty', 'revenue', 'review'], schema.memoryAddress(), array.memoryAddress())
            def root = Data.importVectorSchemaRoot(alloc, array, schema, null)
            List<List<Object>> got = []
            for (int r = 0; r < root.rowCount; r++) got << root.fieldVectors.collect { it.getObject(r) }
            assert normalized(got) == want
            assert root.schema.fields*.name == ['id', 'category', 'qty', 'revenue', 'review']
            root.close()
            schema.close(); array.close()
            op.close()
            assert CData.liveExports() == 0               // the importer released what we exported
        }
    }

    @Test
    void arrowJavaReadsAnExportedStream() {
        [rowsQuery(), aggregateQuery()].each { Query q ->
            new RootAllocator().withCloseable { alloc ->
                def stream = ArrowArrayStream.allocateNew(alloc)
                CData.exportQuery(q, new CpuBackend(), stream.memoryAddress())
                List<List<Object>> got = []
                List<String> columns
                Data.importArrayStream(alloc, stream).withCloseable { reader ->
                    columns = reader.vectorSchemaRoot.schema.fields*.name
                    while (reader.loadNextBatch()) {
                        def root = reader.vectorSchemaRoot
                        for (int r = 0; r < root.rowCount; r++) got << root.fieldVectors.collect { it.getObject(r) }
                    }
                }
                assert normalized(got) == expected(q, columns)
                stream.close()
            }
        }
        assert CData.liveExports() == 0
    }

    @Test
    void zeroCopyStreamsRefuseConsumersThatHoldBatches() {
        new RootAllocator().withCloseable { alloc ->
            def stream = ArrowArrayStream.allocateNew(alloc)
            CData.exportQuery(rowsQuery(), new CpuBackend(), stream.memoryAddress(), true)
            // Arrow Java's reader asks for the next batch before releasing the one it has
            try {
                Data.importArrayStream(alloc, stream).withCloseable { reader -> while (reader.loadNextBatch()) {} }
                assert false, 'expected the zero-copy stream to refuse'
            } catch (IOException e) {
                assert e.message.contains('release the previous batch')
            }
            stream.close()
        }
    }

    // ---- the C consumer

    static MethodHandle consumeStream, consumeBatch
    static synchronized void loadConsumer() {
        if (consumeStream != null) return
        def lib = SymbolLookup.libraryLookup(Path.of(System.getProperty('xolve.cdata.consumer')), Arena.global())
        def linker = Linker.nativeLinker()
        def addr = ValueLayout.ADDRESS, i64 = ValueLayout.JAVA_LONG
        consumeStream = linker.downcallHandle(lib.find('xolve_consume_stream').get(),
                FunctionDescriptor.of(i64, addr, addr, addr, i64, addr, ValueLayout.JAVA_INT, addr, i64))
        consumeBatch = linker.downcallHandle(lib.find('xolve_consume_batch').get(),
                FunctionDescriptor.of(i64, addr, addr, addr, addr, i64))
    }

    /** what the C consumer computes: per column, the sum of non-null values (string lengths) and their count */
    static List expectedSums(Query q, List<String> columns) {
        def rows = q.execute(new CpuBackend()).rows
        def sums = columns.collect { String c ->
            rows.sum(0d) { Map r -> def v = r[c]; v == null ? 0d : v instanceof Text || v instanceof String ? (double) v.toString().length() : ((Number) v).doubleValue() }
        }
        def counts = columns.collect { String c -> rows.count { Map r -> r[c] != null } as long }
        [sums, counts, rows.size() as long]
    }

    static Map runC(Query q, boolean zeroCopy, int keepAll) {
        loadConsumer()
        Arena.ofConfined().withCloseable { Arena arena ->
            def stream = arena.allocate(CData.STREAM_SIZE, 8)
            CData.exportQuery(q, new CpuBackend(), stream.address(), zeroCopy)
            def sums = arena.allocate(8 * 16, 8), counts = arena.allocate(8 * 16, 8), rows = arena.allocate(8, 8)
            def error = arena.allocate(256, 1)
            long batches = (long) consumeStream.invokeWithArguments(stream, sums, counts, 16L, rows, keepAll, error, 256L)
            [batches: batches, sums: (0..<16).collect { sums.getAtIndex(ValueLayout.JAVA_DOUBLE, it) },
             counts: (0..<16).collect { counts.getAtIndex(ValueLayout.JAVA_LONG, it) }, rows: rows.get(ValueLayout.JAVA_LONG, 0),
             error: error.getUtf8String(0)]
        }
    }

    @Test
    void aCConsumerReadsStreamsThroughUpcalls() {
        def columns = ['id', 'category', 'qty', 'revenue', 'review']
        def (List<Double> sums, List<Long> counts, long rows) = expectedSums(rowsQuery(), columns)
        // copying (the default): the consumer may hold every batch; zero-copy: it releases each first
        [[false, 1], [false, 0], [true, 0]].each { List mode ->
            def r = runC(rowsQuery(), (boolean) mode[0], (int) mode[1])
            assert r.batches > 0 && r.rows == rows, "mode $mode: $r"
            for (int c = 0; c < columns.size(); c++) {
                assert r.counts[c] == counts[c], "mode $mode, ${columns[c]}"
                assert Math.abs(r.sums[c] - sums[c]) <= 1e-9 * Math.abs(sums[c]), "mode $mode, ${columns[c]}: C ${r.sums[c]}, Xolve ${sums[c]}"
            }
        }
        // zero-copy with a consumer that holds batches: an error, through get_last_error
        def held = runC(rowsQuery(), true, 1)
        assert held.batches == -CData.EBUSY && held.error.contains('release the previous batch')
        assert CData.liveExports() == 0
    }

    @Test
    void aCConsumerReadsAZeroCopyBatch() {
        loadConsumer()
        new RootAllocator().withCloseable { alloc ->
            def op = aggregateQuery().build(new CpuBackend(), alloc)
            def batch = op.next()
            def columns = op.outputFields.keySet().toList()
            def want = Result.rowsOf(batch, Integer.MAX_VALUE)
            Arena.ofConfined().withCloseable { Arena arena ->
                def schema = arena.allocate(CData.SCHEMA_SIZE, 8), array = arena.allocate(CData.ARRAY_SIZE, 8)
                CData.exportBatch(batch, columns, schema.address(), array.address())
                def sums = arena.allocate(8 * 8, 8), counts = arena.allocate(8 * 8, 8)
                long rows = (long) consumeBatch.invokeWithArguments(schema, array, sums, counts, 8L)
                assert rows == want.size()
                columns.eachWithIndex { String c, int i ->
                    double expected = want.sum(0d) { Map r -> r[c] == null ? 0d : ((Number) r[c]).doubleValue() } as double
                    assert Math.abs(sums.getAtIndex(ValueLayout.JAVA_DOUBLE, i) - expected) <= 1e-9 * Math.abs(expected), c
                }
            }
            op.close()
        }
        assert CData.liveExports() == 0
    }
}
