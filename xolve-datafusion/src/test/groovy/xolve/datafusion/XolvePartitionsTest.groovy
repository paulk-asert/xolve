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

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.datafusion.ExecutionPlan
import org.apache.datafusion.ScanArgs
import org.apache.datafusion.SessionContext
import org.apache.datafusion.TableProvider
import xolve.Query
import xolve.ops.HashAggregate
import xolve.exec.CpuBackend
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.util.function.Supplier

import static xolve.datafusion.XolveDataFusionTest.run
import static xolve.datafusion.XolveDataFusionTest.same
import static xolve.ops.HashAggregate.*

/** Xolve tables as several DataFusion partitions, running side by side. */
class XolvePartitionsTest {
    // these check Xolve's tables themselves: every one Xolve's, whatever DataFusion could do alone (HandBackTest has that)
    @BeforeAll
    static void xolveTables() { XolveTables.handBack = false }

    @AfterAll
    static void asBefore() { XolveTables.handBack = true }

    @TempDir
    static Path dir
    static Path sales

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, 15_000, 6)
    }

    /** a table whose one batch, a row holding its partition, takes 300 ms to produce */
    static TableProvider slow(List<String> calls) {
        def schema = new Schema([new Field('v', FieldType.nullable(new ArrowType.Int(32, true)), null)])
        new TableProvider() {
            Schema schema() { schema }
            ArrowReader scan(BufferAllocator a) { throw new UnsupportedOperationException() }
            ExecutionPlan scanWithArgs(ScanArgs args) {
                return { int p, BufferAllocator a ->
                    calls << "partition $p".toString()
                    new ArrowReader(a) {
                        boolean done
                        protected Schema readSchema() { schema }
                        boolean loadNextBatch() {
                            if (done) return false
                            done = true
                            Thread.sleep(300)
                            prepareLoadNextBatch()
                            def v = (IntVector) vectorSchemaRoot.getVector(0)
                            v.allocateNew(1); v.set(0, p); v.valueCount = 1; vectorSchemaRoot.rowCount = 1
                            true
                        }
                        long bytesRead() { 0 }
                        protected void closeReadSource() {}
                    }
                } as ExecutionPlan
            }
        }
    }

    /**
     * Why the tables are unions: DataFusion Java asks a Java table for partition 0 only (if this
     * fails, DataFusion Java has learned partitions, and XolveTables should use them instead), and
     * runs the inputs of a UNION ALL side by side.
     */
    @Test
    void dataFusionJavaRunsOnePartitionPerJavaTableButUnionInputsConcurrently() {
        List<String> calls = Collections.synchronizedList([])
        new SessionContext().withCloseable { ctx ->
            ctx.registerTable('one', slow(calls))
            assert run(ctx, 'SELECT v, COUNT(*) FROM one GROUP BY v') == [[0, 1L]]
            assert calls == ['partition 0']

            (0..<4).each { ctx.registerTable("t$it", slow(calls)) }
            run(ctx, 'CREATE VIEW four AS ' + (0..<4).collect { "SELECT * FROM t$it" }.join(' UNION ALL '))
            long t0 = System.nanoTime()
            assert run(ctx, 'SELECT COUNT(*) FROM four WHERE v >= 0') == [[4L]]
            double ms = (System.nanoTime() - t0) / 1e6d
            assert ms < 1000, "4 x 300 ms took $ms ms: not concurrent"
        }
    }

    @Test
    void partitionedTablesAgreeWithOnePartitionAndWithDataFusionAlone() {
        def b = new CpuBackend()
        Supplier<Query> agg = { -> Query.parquet(sales).filter('price > 20 && qty != null')
                .project(region: 'region', revenue: 'price * qty * (1 + tax)', price: 'price')
                .aggregate(['region'], sum('revenue'), count(), avg('price', 'avg_price'), min('price', 'lo'), max('revenue', 'hi')) }
        Supplier<Query> global = { -> Query.parquet(sales).filter('qty > 3').project(v: 'price * qty')
                .aggregate([], sum('v'), count('v', 'n'), avg('v', 'mean'), min('v', 'lo'), max('v', 'hi')) }
        Supplier<Query> nothing = { -> Query.parquet(sales).filter('price > 1000000').project(region: 'region', price: 'price')
                .aggregate(['region'], sum('price'), avg('price', 'mean')) }
        new SessionContext().withCloseable { alone ->
            new SessionContext().withCloseable { one ->
                new SessionContext().withCloseable { many ->
                    alone.registerParquet('sales', sales.toString())
                    XolveTables.registerParquet(one, 'sales', sales, b, 1)
                    XolveTables.registerParquet(many, 'sales', sales, b, 4)
                    [one: one, many: many].each { k, ctx ->
                        int partitions = k == 'one' ? 1 : 4
                        XolveTables.register(ctx, 'agg', agg, b, partitions)
                        XolveTables.register(ctx, 'global', global, b, partitions)
                        XolveTables.register(ctx, 'nothing', nothing, b, partitions)
                    }
                    // 6 files in 4 partitions: two of 2 files, two of 1
                    assert XolveTables.split(Query.parquet(sales).files, 4)*.size().sort() == [1, 1, 2, 2]
                    [
                        'SELECT region, COUNT(*), SUM(price), MIN(qty), MAX(tax) FROM sales WHERE qty IS NOT NULL GROUP BY region',
                        "SELECT category, COUNT(*) FROM sales WHERE price BETWEEN 10 AND 30 AND category LIKE '%a%' GROUP BY category",
                        'SELECT price, qty FROM sales WHERE price > 99.5 ORDER BY price, qty',
                        'SELECT COUNT(*) FROM sales',
                    ].each { String sql ->
                        def expected = run(alone, sql)
                        same(expected, run(one, sql), "one partition: $sql")
                        same(expected, run(many, sql), "four partitions: $sql")
                    }
                    ['SELECT * FROM agg', 'SELECT * FROM global', 'SELECT * FROM nothing',
                     'SELECT a.region, a.count, g.n FROM agg a CROSS JOIN global g WHERE a.hi > 1000'].each { String sql ->
                        def single = run(one, sql), split = run(many, sql)
                        assert split.size() == single.size(), sql
                        if (single) same(single, split, "partials merged: $sql")
                    }
                    // the merged view has the same columns as the single table
                    assert run(many, 'SELECT * FROM agg LIMIT 0') == []
                    assert many.tableSchema('agg').fields*.name == one.tableSchema('agg').fields*.name
                }
            }
        }
    }

    /** an estimate of distinct values isn't the sum of the partitions' estimates */
    @Test
    void whatCannotBeMergedIsComputedInOnePartition() {
        def b = new CpuBackend()
        Supplier<Query> q = { -> Query.parquet(sales).aggregate(['region'], HashAggregate.approxCountDistinct('category', 'kinds'), HashAggregate.approxQuantile('price', 0.5d, 'middle'), HashAggregate.stddev('price', 'spread'), count()) }
        new SessionContext().withCloseable { ctx ->
            XolveTables.register(ctx, 'q', q, b, 4)
            def expected = q.get().execute(b).rows.collect { r -> [r.region, r.kinds, r.middle, r.spread, r.count] }.sort { it[0] }
            def got = run(ctx, 'SELECT * FROM q ORDER BY region')
            assert got.collect { it[0, 1, 3, 4] } == expected.collect { it[0, 1, 3, 4] }
            // a KLL sketch picks what it keeps at random: near, not the same
            [got, expected].transpose().each { g, e -> assert Math.abs(g[2] - e[2]) < 8 }
        }
    }

    /** one file, many row groups: partitions take row groups, not files */
    @Test
    void rowGroupPartitionsOfOneFile() {
        Path one = dir.resolve('one')
        SalesData.write(one, 60_000, 1, 7, 256 * 1024)
        Path file = Query.parquet(one).files[0]
        int groups = xolve.ops.ParquetScan.rowGroupBytes(file).length
        assert groups >= 5, "only $groups row groups"

        def parts = XolveTables.split([file], 4)
        assert parts.size() == 4
        List<Integer> all = parts.collectMany { Map<Path, List<Integer>> m -> m[file] }
        assert all.sort() == (0..<groups).toList(), 'every row group in exactly one partition'
        assert XolveTables.split([file], 100).size() == groups, 'no more partitions than row groups'
        assert XolveTables.split([file], 1) == [[(file): null]], 'one partition reads the whole file'

        def b = new CpuBackend()
        Supplier<Query> agg = { -> Query.parquet(one).filter('qty != null').project(region: 'region', v: 'price * qty')
                .aggregate(['region'], sum('v'), count(), avg('v', 'mean'), min('v', 'lo'), max('v', 'hi')) }
        new SessionContext().withCloseable { alone ->
            new SessionContext().withCloseable { many ->
                alone.registerParquet('sales', one.toString())
                XolveTables.registerParquet(many, 'sales', one, b, 4)
                XolveTables.register(many, 'agg', agg, b, 4)
                ['SELECT COUNT(*), SUM(price), MIN(id), MAX(id) FROM sales',
                 'SELECT region, COUNT(*), SUM(qty) FROM sales WHERE price > 50 GROUP BY region',
                 'SELECT id FROM sales WHERE qty > 9.9 ORDER BY id'].each { String sql ->
                    same(run(alone, sql), run(many, sql), "row-group partitions: $sql")
                }
                same(run(alone, 'SELECT region, SUM(price * qty) AS sum_v, COUNT(*) AS count, AVG(price * qty) AS mean, ' +
                        'MIN(price * qty) AS lo, MAX(price * qty) AS hi FROM sales WHERE qty IS NOT NULL GROUP BY region'),
                        run(many, 'SELECT region, sum_v, count, mean, lo, hi FROM agg'), 'partials over row groups')
            }
        }
    }
}
