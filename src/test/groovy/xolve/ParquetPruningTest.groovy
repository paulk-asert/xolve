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
import xolve.expr.*
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static org.junit.jupiter.api.Assertions.*

/**
 * Row-group pruning from Parquet statistics never changes an answer: hundreds of random filters
 * over row groups built to be awkward (NaN beside a constant, only signed zeros, infinities, all
 * NULL, INTs near 2^24 against float literals) give the same rows with pruning as without; and on
 * ordinary data a selective filter skips most row groups.
 */
class ParquetPruningTest {
    @TempDir
    static Path dir
    static Path awkward, sales

    static final String SCHEMA = 'message t { required int32 id; optional int32 n; optional float x; optional double d; }'

    /** one file (one row group) per block, each block built around one trap */
    @BeforeAll
    static void data() {
        awkward = dir.resolve('awkward')
        java.nio.file.Files.createDirectories(awkward)
        def rnd = new Random(11)
        int id = 0
        def blocks = [
            { int i -> [n: 5, x: i == 7 ? Float.NaN : 5f, d: 5d] },                         // constant, but a NaN
            { int i -> [n: null, x: null, d: null] },                                      // all NULL
            { int i -> [n: i % 2, x: i % 2 == 0 ? -0.0f : 0.0f, d: i % 2 == 0 ? 0.0d : -0.0d] },   // signed zeros
            { int i -> [n: i, x: i % 3 == 0 ? Float.POSITIVE_INFINITY : (float) i, d: i % 5 == 0 ? Double.NEGATIVE_INFINITY : (double) i] },
            { int i -> [n: 16_777_216 + i, x: (float) (16_777_216 + i), d: 16_777_216d + i] },   // INT beyond float's exact range
            { int i -> [n: i % 4 == 0 ? null : i - 50, x: i % 4 == 1 ? null : (Object) (float) ((i - 50) / 4f), d: i % 6 == 0 ? Double.NaN : (Object) (double) ((i - 50) / 3d)] },
            { int i -> [n: -i, x: Float.NaN, d: Double.NaN] },                              // only NaN
        ]
        int file = 0
        5.times { int round ->
            blocks.each { Closure<Map> gen ->
                def rows = (0..<200).collect { int i -> [id: id++] + gen(i) }
                if (round > 0) rows.each { if (it.n != null && rnd.nextInt(10) == 0) it.n = null }
                JoinTest.write(awkward.resolve(String.format('f%03d.parquet', file++)), SCHEMA, rows as List<Map<String, Object>>)
            }
            // a few ordinary blocks with ranges that differ per file
            3.times {
                int base = rnd.nextInt(2000) - 1000
                def rows = (0..<200).collect { int i -> [id: id++, n: base + i, x: (float) ((base + i) / 10f), d: (double) ((base + i) / 7d)] as Map<String, Object> }
                JoinTest.write(awkward.resolve(String.format('f%03d.parquet', file++)), SCHEMA, rows)
            }
        }
        sales = dir.resolve('sales')
        SalesData.write(sales, 200_000, 1, 42, 64 * 1024)   // ids ascending, many small row groups
    }

    static List<Map<String, Object>> withPruning(Path p, Expr f) {
        Query.parquet(p).filter(f).execute(new CpuBackend()).rows
    }

    /** the same filter after a pass-through projection: not the leading step, so never pushed to the scan */
    static List<Map<String, Object>> withoutPruning(Path p, Expr f) {
        Query.parquet(p).project(id: 'id', n: 'n', x: 'x', d: 'd').filter(f).execute(new CpuBackend()).rows
    }

    static final List<String> OPS = ['>', '>=', '<', '<=', '==', '!=']
    static final List<Number> FLOATS = [0f, -0.0f, 5f, 4.999f, 5.001f, -12.5f, 1e30f, -1e30f, 16_777_216f, 16_777_217f, 49.25f, -1f]
    static final List<Number> INTS = [0, 5, -1, 49, 199, 16_777_216, 16_777_217, -1000, 1000]

    static Expr randomFilter(Random rnd, int depth = 0) {
        int pick = rnd.nextInt(depth > 1 ? 4 : 7)
        switch (pick) {
            case 0: case 1: case 2:
                String c = ['n', 'x', 'd', 'id'][rnd.nextInt(4)]
                Lit lit
                switch (rnd.nextInt(3)) {
                    case 0: lit = new Lit(INTS[rnd.nextInt(INTS.size())], 'int'); break
                    case 1: lit = new Lit(FLOATS[rnd.nextInt(FLOATS.size())]); break
                    default: lit = new Lit(FLOATS[rnd.nextInt(FLOATS.size())].doubleValue(), 'double')
                }
                def cmp = rnd.nextBoolean() ? new Cmp(OPS[rnd.nextInt(OPS.size())], new Col(c), lit, rnd.nextInt(4) == 0)
                        : new Cmp(OPS[rnd.nextInt(OPS.size())], lit, new Col(c), rnd.nextInt(4) == 0)
                return cmp
            case 3:
                String c = ['n', 'x', 'd'][rnd.nextInt(3)]
                return rnd.nextBoolean() ? new IsNull(new Col(c), rnd.nextBoolean()) : new Cmp(rnd.nextBoolean() ? '!=' : '==', new Col(c), new Col(c))
            case 4: return new Logic('and', randomFilter(rnd, depth + 1), randomFilter(rnd, depth + 1))
            case 5: return new Logic('or', randomFilter(rnd, depth + 1), randomFilter(rnd, depth + 1))
            default: return new Not(randomFilter(rnd, depth + 1))
        }
    }

    @Test
    void pruningNeverChangesAnAnswer() {
        def rnd = new Random(2026)
        int pruningFilters = 0
        400.times {
            def f = randomFilter(rnd)
            def q = Query.parquet(awkward).filter(f)
            def r = q.execute(new CpuBackend())
            if (r.profile.any { it.contains('pruned') }) pruningFilters++
            assertEquals(withoutPruning(awkward, f), r.rows, "filter $f")
        }
        assertTrue(pruningFilters > 100, "only $pruningFilters of 400 filters pruned anything")
    }

    /** 0.1 with no type is a FLOAT to the kernels, so also to the statistics of a DOUBLE column */
    @Test
    void anUntypedLiteralIsAFloatToTheStatisticsToo() {
        def file = dir.resolve('tenth.parquet')
        JoinTest.write(file, SCHEMA, (0..<100).collect { int i -> [id: i, n: i, x: 0.1f, d: (double) 0.1f] as Map<String, Object> })
        ['d == 0.1': 100, 'd <= 0.1': 100, 'd >= 0.1': 100, 'd > 0.1': 0, 'd < 0.1': 0, 'd != 0.1': 0].each { String f, int n ->
            def e = ExprParser.parse(f)
            assertEquals(n, withoutPruning(file, e).size(), f)
            assertEquals(n, withPruning(file, e).size(), f)
        }
    }

    @Test
    void theTrapsKeepTheirRows() {
        // NaN beside a constant 5: x != 5 is TRUE for NaN, so that file stays
        def nan = withPruning(awkward, new Cmp('!=', new Col('x'), new Lit(5f)))
        assertTrue(nan.any { it.x != null && Float.isNaN((float) it.x) })
        assertEquals(withoutPruning(awkward, new Cmp('!=', new Col('x'), new Lit(5f))), nan)
        // in total order NaN is above everything
        def above = new Cmp('>', new Col('x'), new Lit(1e30f), true)
        assertEquals(withoutPruning(awkward, above), withPruning(awkward, above))
        assertFalse(withPruning(awkward, above).isEmpty())
        // -0.0 and 0.0 are equal
        def zero = new Cmp('==', new Col('x'), new Lit(0.0f))
        assertEquals(withoutPruning(awkward, zero), withPruning(awkward, zero))
        // an INT column against a float literal compares in float: 16777217 rounds to 16777216
        def big = new Cmp('==', new Col('n'), new Lit(16_777_216f))
        assertEquals(withoutPruning(awkward, big), withPruning(awkward, big))
        assertTrue(withPruning(awkward, big).size() > 1)
    }

    @Test
    void aSelectiveFilterSkipsMostRowGroups() {
        def r = Query.parquet(sales).filter('id < 5000 && price > 10').aggregate([], count()).execute(new CpuBackend())
        def scan = r.profile.find { it.contains('ParquetScan') }
        def m = scan =~ /(\d+) of (\d+) row group\(s\) pruned/
        assertTrue(m.find(), scan)
        int prunedGroups = m.group(1) as int, total = m.group(2) as int
        assertTrue(total > 20 && prunedGroups >= total - 3, scan)
        long expected = SalesData.rows(200_000).findAll { (int) it.id < 5000 && (float) it.price > 10f }.size()
        assertEquals(expected, ((Number) r.rows[0].count).longValue())
    }

    @Test
    void whenNothingCanMatchNoFileIsRead() {
        def r = Query.parquet(sales).filter('id < -1').aggregate([], count()).execute(new CpuBackend())
        assertEquals(0L, ((Number) r.rows[0].count).longValue())
        assertTrue(r.profile.any { it.contains('all') && it.contains('pruned') }, r.profile.join('\n'))
    }
}
