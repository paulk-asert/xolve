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
package xolve.hardwood

import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.exec.CpuBackend
import xolve.io.SalesData

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/** Parquet through Hardwood, when asked for: the same rows as Xolve's own scan reads and parquet-java's writer writes. */
class HardwoodTest {
    @TempDir
    static Path dir
    static Path sales

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, 40_000, 3, 42, 256 * 1024)          // several row groups a file
    }

    static List<Map<String, Object>> rows(Query q) { q.execute(new CpuBackend()).rows.sort { it.toString() } }

    @Test
    void readsWhatXolveReads() {
        assert HardwoodFormat.INSTANCE.unitBytes(sales.resolve('part-00000.parquet')).length > 3
        assert rows(HardwoodFormat.query(sales)) == rows(Query.parquet(sales))
        [{ Query q -> q.filter("price > 50 && category == 'books'").project(id: 'id', v: 'price * qty', review: 'review') },
         { Query q -> q.filter('qty != null').aggregate(['region'], count(), sum('tax', 'tax')) },
         { Query q -> q.project(id: 'id') }].each { Closure<Query> of ->
            def want = rows(of(Query.parquet(sales))), got = rows(of(HardwoodFormat.query(sales)))
            assert got.size() == want.size()
            want.eachWithIndex { Map w, int i -> w.each { k, v -> assert v instanceof Float || v instanceof Double ? Math.abs(v - got[i][k]) <= 1e-4 * Math.abs(v) : got[i][k] == v } }
        }
        // split by row groups, as parallel readers and writers split it: every row once
        def parts = HardwoodFormat.query(sales).partitions(5)
        assert parts.size() == 5
        assert parts.collectMany { it.execute(new CpuBackend()).rows*.id }.sort() == (0..<120_000).toList()
    }

    @Test
    void writesWhatXolveReads() {
        def want = rows(Query.parquet(sales))
        ['snappy', 'zstd', 'gzip', 'uncompressed'].each { String codec ->
            def out = dir.resolve("out-$codec")
            def done = Query.parquet(sales).write(out, format: HardwoodFormat.INSTANCE, compression: codec, parallel: 3)
            assert done.rows == 120_000
            assert rows(Query.parquet(out)) == want, codec          // by Xolve's scan and parquet-java's footers
            assert rows(HardwoodFormat.query(out)) == want, codec
        }
        // only the rows a filter keeps, and a computed column
        def q = { Query from -> from.filter('region == 3 && qty != null').project(id: 'id', total: 'price * qty', category: 'category', review: 'review') }
        def some = dir.resolve('some')
        q(Query.parquet(sales)).write(some, format: HardwoodFormat.INSTANCE, parallel: 1)
        assert rows(Query.parquet(some)) == rows(q(Query.parquet(sales)))
    }
}
