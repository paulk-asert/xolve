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

import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.io.TableCache
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Files
import java.nio.file.Path
import java.time.LocalDate

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * The table cache never changes an answer: queries give the same rows cold, warm (served from the
 * cache) and without it, over every column type the scan reads (INT, FLOAT, nullable FLOAT, DATE,
 * BIGINT, strings with NULLs, a float vector), with batches that cross row groups, string predicates
 * and GROUP BYs by code, pruning, column sets that only partly overlap, a rewritten file and a
 * budget too small to hold everything.
 */
class TableCacheTest {
    @TempDir
    static Path dir
    static Path sales, mixed

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, 30_000, 3, 5, 48 * 1024)      // small row groups: batches cross them
        mixed = dir.resolve('mixed.parquet')
        def start = LocalDate.of(2026, 1, 1)
        JoinTest.write(mixed, '''message m { required int32 id; optional int32 day (DATE); optional int64 big; optional binary tag (UTF8);
                                  optional fixed_len_byte_array(8) emb; }''', (0..<5000).collect { int i ->
            [id: i, day: i % 9 == 0 ? null : (Object) (int) start.plusDays(i % 40).toEpochDay(), big: i % 7 == 0 ? null : (Object) (1L << 40) + i,
             tag: i % 5 == 0 ? null : (Object) "tag-${i % 13}".toString(),
             emb: i % 11 == 0 ? null : (Object) String.format('%08d', i)] as Map<String, Object>   // 8 bytes: a 2-float vector
        })
    }

    @AfterEach
    void off() { TableCache.disable() }

    static List<Map<String, Object>> run(Closure<Query> q) { q().batchSize(4096).execute(new CpuBackend()).rows }

    static List<String> sorted(List<Map<String, Object>> rows) { rows.collect { it.toString() }.sort() }

    static final List<Closure<Query>> QUERIES = [
        { Query.parquet(sales).filter("price > 150 && category in ['books', 'toys']").project(id: 'id', revenue: 'price * qty', review: 'review') },
        { Query.parquet(sales).filter('qty != null').aggregate(['category'], sum('price'), count()) },
        { Query.parquet(sales).filter("review == null && region == 3").aggregate(['region'], count()) },
        { Query.parquet(sales).filter('id < 2000') },
        { Query.parquet(mixed).filter("day >= date('2026-01-10') && tag != null").project(id: 'id', day: 'day', big: 'big', tag: 'tag') },
        { Query.parquet(mixed).aggregate(['tag'], count()) },
    ]

    @Test
    void theSameRowsColdWarmAndWithout() {
        def without = QUERIES.collect { sorted(run(it)) }
        def cache = TableCache.enable('512MB')
        def cold = QUERIES.collect { sorted(run(it)) }
        long misses = cache.misses
        def warm = QUERIES.collect { sorted(run(it)) }
        assert cold == without && warm == without
        assert cache.hits > 0 && cache.misses == misses, cache.describe()       // the second pass was served from the cache
        def profile = Query.parquet(sales).filter('id < 2000').execute(new CpuBackend()).profile.join('\n')
        assert profile =~ /row group\(s\) from the cache/
    }

    @Test
    void aVectorColumnIsCachedToo() {
        TableCache.enable('64MB')
        def q = { Query.parquet(mixed).project(id: 'id', emb: 'emb') }
        def a = run(q), b = run(q)
        assert a*.emb == b*.emb && a.size() == 5000 && a.count { it.emb == null } == 455 && a.find { it.emb != null }.emb instanceof List
    }

    /** a batch that starts with a decoded file whose last strings are NULL, and goes on with a cached one */
    @Test
    void aCachedRowGroupFollowsDecodedRowsThatEndInNull() {
        def files = [[0, 'first'], [1000, 'second']].collect { List f ->
            def file = dir.resolve("${f[1]}.parquet")
            JoinTest.write(file, 'message m { required int32 id; optional binary tag (UTF8); }',
                    (0..<1000).collect { int i -> [id: (int) f[0] + i, tag: i < 600 ? (Object) "${f[1]}-$i".toString() : null] as Map<String, Object> })
            file
        }
        def q = { Query.parquet(files as Object[]).project(id: 'id', tag: 'tag') }
        def without = run(q)
        assert without[0].tag.toString() == 'first-0' && without[1000].tag.toString() == 'second-0'
        def cache = TableCache.enable('64MB')
        run { Query.parquet(files[1]).project(id: 'id', tag: 'tag') }
        long hits = cache.hits
        assert run(q)*.toString() == without*.toString()
        assert cache.hits == hits + 1
    }

    @Test
    void aPartlyCachedRowGroupIsReadFromTheFileAndCompletesTheCache() {
        def cache = TableCache.enable('512MB')
        run { Query.parquet(sales).project(id: 'id', price: 'price') }
        long hits = cache.hits
        // needs category too: those row groups aren't served (one column missing), they are read and kept
        def first = sorted(run { Query.parquet(sales).project(id: 'id', category: 'category') })
        assert cache.hits == hits
        def second = sorted(run { Query.parquet(sales).project(id: 'id', category: 'category') })
        assert cache.hits > hits && first == second
    }

    @Test
    void pruningStillPrunes() {
        TableCache.enable('512MB')
        def q = { Query.parquet(sales).filter('id >= 89000') }
        def a = run(q)
        def r = Query.parquet(sales).filter('id >= 89000').batchSize(4096).execute(new CpuBackend())
        assert sorted(r.rows) == sorted(a) && r.rows.every { (it.id as int) >= 89000 }
        assert r.profile.find { it.contains('ParquetScan') } =~ /row group\(s\) pruned/
    }

    @Test
    void aRewrittenFileIsReadAgain() {
        def cache = TableCache.enable('512MB')
        Path f = dir.resolve('rewritten')
        SalesData.write(f, 5000, 1, 1)
        def total = { run { Query.parquet(f).aggregate([], sum('price')) }[0].sum_price as double }
        double before = total()
        total()
        Thread.sleep(1100)                                        // a different modified time, whatever the file system's resolution
        SalesData.write(f, 5000, 1, 2)                            // another seed: other prices
        double after = total()
        assert after != before
        double expected = SalesData.rows(5000, 2, 0).sum { (double) (it.price as float) } as double
        assert Math.abs(after - expected) <= 1e-6 * expected      // the new file's prices (summed in float)
    }

    @Test
    void aSmallBudgetEvictsAndStaysCorrect() {
        def cache = TableCache.enable('300KB')
        def without = QUERIES.take(3).collect { TableCache.disable(); sorted(run(it)) }
        cache = TableCache.enable('300KB')
        3.times { assert QUERIES.take(3).collect { sorted(run(it)) } == without }
        assert cache.evictions > 0 && cache.bytes <= cache.maxBytes, cache.describe()
    }
}
