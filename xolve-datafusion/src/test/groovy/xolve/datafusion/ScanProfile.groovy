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
package xolve.datafusion

import org.apache.arrow.memory.RootAllocator
import org.apache.datafusion.SessionContext
import xolve.Query
import xolve.exec.CpuBackend

import java.nio.file.Path
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import java.util.function.Supplier

/** Where the time goes when DataFusion reads a Xolve scan. Usage: ScanProfile dir [runs] */
class ScanProfile {
    static double best(int runs, Closure c) { (1..runs).collect { long t = System.nanoTime(); c(); (System.nanoTime() - t) / 1e6d }.min() }

    static void main(String[] args) {
        XolveTables.handBack = false   // the costs of Xolve's tables themselves
        Path dir = Path.of(args[0]).toAbsolutePath()
        int runs = args.length > 1 ? args[1] as int : 7
        int batch = args.length > 2 ? args[2] as int : 64 * 1024
        if (args.length > 3) XolveTables.readAhead = args[3] as int
        println "read-ahead ${XolveTables.readAhead}"
        def b = new CpuBackend()
        if (System.getProperty('loop')) {   // for a sampling profiler: the 5-partition query, over and over
            new SessionContext().withCloseable { ctx ->
                XolveTables.registerParquet(ctx, 'sales', dir, b, 5)
                long end = System.nanoTime() + (System.getProperty('loop') as long) * 1_000_000_000L
                int n = 0
                println "LOOP pid ${ProcessHandle.current().pid()}"
                System.out.flush()
                while (System.nanoTime() < end) { XolveDataFusionTest.run(ctx, 'SELECT region, COUNT(*), SUM(price) FROM sales WHERE qty IS NOT NULL GROUP BY region'); n++ }
                println "LOOP $n queries"
            }
            return
        }
        List<String> cols = ['region', 'price', 'qty']
        def pool = Executors.newCachedThreadPool()
        [1, 5].each { int parts ->
            def slices = XolveTables.split(Query.parquet(dir).files, parts)
            def each = { Closure<Long> work -> pool.invokeAll(slices.collect { s -> { -> work(s) } as Callable<Long> })*.get().sum() }
            double scan = best(runs) {
                each { Map<Path, List<Integer>> s ->
                    new RootAllocator().withCloseable { a ->
                        def op = Query.parquet(dir).batchSize(batch).over(s).columns(cols as String[]).build(b, a)
                        long n = 0; def got
                        while ((got = op.next()) != null) n += got.rowCount
                        op.close(); n
                    }
                }
            }
            double reader = best(runs) {
                each { Map<Path, List<Integer>> s ->
                    new RootAllocator().withCloseable { a ->
                        def r = new XolveTables.XolveReader(a, Query.parquet(dir).batchSize(batch).over(s).columns(cols as String[]), b, null)
                        long n = 0
                        while (r.loadNextBatch()) n += r.vectorSchemaRoot.rowCount
                        r.close(); n
                    }
                }
            }
            double df = new SessionContext().withCloseable { ctx ->
                XolveTables.register(ctx, 'sales', { -> Query.parquet(dir).batchSize(batch) } as Supplier<Query>, b, parts)
                best(runs) { XolveDataFusionTest.run(ctx, 'SELECT region, COUNT(*), SUM(price) FROM sales WHERE qty IS NOT NULL GROUP BY region') }
            }
            printf "batch ${batch >> 10}K, " + '%d partition(s): Xolve scan %.1f ms | + reader copy %.1f ms | DataFusion GROUP BY over it %.1f ms%n', parts, scan, reader, df
        }
        // the floor: batches built in advance (untimed), handed over by plain Java tables
        [1, 5].each { int parts ->
            def slices = XolveTables.split(Query.parquet(dir).files, parts)
            def prepared = slices.collect { [] as List<List<org.apache.arrow.vector.FieldVector>> }
            def alloc = new RootAllocator()
            def prepare = {
                slices.eachWithIndex { Map<Path, List<Integer>> sl, int i ->
                    prepared[i].clear()
                    def r = new XolveTables.XolveReader(alloc, Query.parquet(dir).batchSize(batch).over(sl).columns(cols as String[]), b, null)
                    while (r.loadNextBatch()) {
                        prepared[i] << r.vectorSchemaRoot.fieldVectors.collect { v -> def tp = v.getTransferPair(alloc); tp.transfer(); (org.apache.arrow.vector.FieldVector) tp.to }
                    }
                    r.close()
                }
            }
            def schema = new org.apache.arrow.vector.types.pojo.Schema(Query.parquet(dir).columns(cols as String[]).build(b, alloc).with { op -> def f = op.outputFields.values().collect { new org.apache.arrow.vector.types.pojo.Field(it.name, it.fieldType, it.children) }; op.close(); f })
            new SessionContext().withCloseable { ctx ->
                prepared.eachWithIndex { List<List<org.apache.arrow.vector.FieldVector>> batches, int i ->
                    ctx.registerTable("pre$i", new org.apache.datafusion.TableProvider() {
                        org.apache.arrow.vector.types.pojo.Schema schema() { schema }
                        org.apache.arrow.vector.ipc.ArrowReader scan(org.apache.arrow.memory.BufferAllocator a) {
                            new org.apache.arrow.vector.ipc.ArrowReader(a) {
                                int next = 0
                                int[] ident = new int[0]
                                protected org.apache.arrow.vector.types.pojo.Schema readSchema() { schema }
                                boolean loadNextBatch() {
                                    if (next >= batches.size()) return false
                                    def root = vectorSchemaRoot
                                    def vs = batches[next++]
                                    int n = vs[0].valueCount
                                    if (ident.length < n) ident = (0..<n) as int[]
                                    vs.eachWithIndex { v, c ->
                                        def fresh = root.getVector(c).field.createVector(allocator)
                                        fresh.setInitialCapacity(n); fresh.allocateNew()
                                        xolve.memory.Compaction.compact(v, ident, n, fresh)
                                        fresh.makeTransferPair(root.getVector(c)).transfer()
                                    }
                                    root.rowCount = n
                                    true
                                }
                                long bytesRead() { 0 }
                                protected void closeReadSource() {}
                            }
                        }
                    })
                }
                XolveDataFusionTest.run(ctx, 'CREATE VIEW sales AS ' + (0..<prepared.size()).collect { "SELECT * FROM pre$it" }.join(' UNION ALL '))
                double t = (1..runs).collect {
                    prepare()
                    long t0 = System.nanoTime()
                    XolveDataFusionTest.run(ctx, 'SELECT region, COUNT(*), SUM(price) FROM sales WHERE qty IS NOT NULL GROUP BY region')
                    (System.nanoTime() - t0) / 1e6d
                }.min()
                printf "batch ${batch >> 10}K, " + '%d partition(s): the floor, batches made in advance: DataFusion GROUP BY %.1f ms%n', parts, t
            }
        }
        new SessionContext().withCloseable { ctx ->
            ctx.registerParquet('sales', dir.toString())
            printf 'DataFusion alone: %.1f ms%n', best(runs) { XolveDataFusionTest.run(ctx, 'SELECT region, COUNT(*), SUM(price) FROM sales WHERE qty IS NOT NULL GROUP BY region') }
        }
        pool.shutdown()
    }
}
