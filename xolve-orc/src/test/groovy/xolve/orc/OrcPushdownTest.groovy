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
package xolve.orc

import xolve.Query
import xolve.exec.CpuBackend
import xolve.sql.XolveSql
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/** Xolve's filters as ORC search arguments: fewer rows decoded, never different answers. */
class OrcPushdownTest {
    @TempDir
    static Path dir
    static Path sales, tricky

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        OrcData.sales(sales, 50_000, 1)   // ids 0..49999 in order: 5 row groups of 10,000 (ORC's default stride)
        tricky = dir.resolve('tricky')
        java.nio.file.Files.createDirectories(tricky)
        // row groups built to trip up float statistics: all zeros (and -0.0), values below 1, NaN mixed
        // into ordinary values, NULLs, and a mix of everything
        def rnd = new Random(3)
        def rows = (0..<50_000).collect { int i ->
            int g = i.intdiv(10_000)
            Float x
            switch (g) {
                case 0: x = rnd.nextInt(50) == 0 ? Float.NaN : (rnd.nextBoolean() ? 0.0f : -0.0f); break
                case 1: x = rnd.nextInt(50) == 0 ? Float.NaN : (float) (rnd.nextFloat() * 0.99f); break
                case 2: x = rnd.nextInt(5) == 0 ? null : (float) (rnd.nextGaussian() * 3); break
                case 3: x = rnd.nextInt(50) == 0 ? Float.NaN : (float) (2 + rnd.nextFloat()); break
                default: x = [Float.NaN, 0.0f, -0.0f, 1.0f, -1.0f, 2.5f, null, Float.POSITIVE_INFINITY][rnd.nextInt(8)]
            }
            [id: i, x: x, y: (Double) (rnd.nextInt(7) == 0 ? Double.NaN : rnd.nextGaussian())] as Map<String, Object>
        }
        OrcData.write(tricky.resolve('t.orc'), 'struct<id:int,x:float,y:double>', rows.iterator())
    }

    /** the ids a filter selects, and how many rows ORC decoded for it */
    static List run(Path data, String filter, boolean pushdown) {
        OrcScan.pushdown = pushdown
        try {
            OrcScan.rowsRead.set(0)
            def ids = OrcFormat.query(data).filter(filter).project(id: 'id').execute(new CpuBackend()).rows.collect { it.id }.sort()
            [ids, OrcScan.rowsRead.get()]
        } finally {
            OrcScan.pushdown = true
        }
    }

    @Test
    void orcSkipsRowGroupsTheFilterRulesOut() {
        ['id < 5000'                    : 10_000L,
         'id >= 45000 && price > 10'    : 10_000L,
         'id < 3000 || id > 47000'      : 20_000L,
         '!(id >= 4000)'                : 10_000L,
         'id >= 12000 && id < 18000'    : 10_000L].each { String filter, long most ->
            def (List on, long readOn) = run(sales, filter, true)
            def (List off, long readOff) = run(sales, filter, false)
            assert on == off, filter
            assert on.size() > 0, filter
            assert readOff == 50_000
            assert readOn <= most, "$filter: ORC decoded $readOn rows"
        }
    }

    @Test
    void nanSignedZeroAndNullCannotMakeItWrong() {
        ['x < 0', 'x <= 0', 'x > 0', 'x >= 0', 'x == 0', 'x != 0', 'x < 1', 'x > 1', 'x >= 2',
         '!(x < 1)', '!(x > 0)', 'x == null', 'x != null', 'x < y', 'x > 1 || id < 5', '!(id < 10000) && x <= 0',
        ].each { String filter ->
            def (List on, long readOn) = run(tricky, filter, true)
            def (List off, long readOff) = run(tricky, filter, false)
            assert on == off, "$filter: ${on.size()} rows with the search argument, ${off.size()} without"
        }
        // and the safe ones still skip where they can. ORC doesn't prune a float column in a row group
        // holding NaN (its statistics can't rule anything out then), so of the five groups only the one
        // without NaN (values around 0, with NULLs) can be ruled out by x < -100
        def (List ids, long read) = run(tricky, 'x < -100', true)
        assert read == 40_000, "x < -100 decoded $read rows"
        println "ORC decoded ${run(tricky, 'x >= 2', true)[1]} rows for x >= 2: groups with NaN are not pruned"
    }

    /** 0.1 with no type is a FLOAT to the kernels, so also to the statistics of a DOUBLE column */
    @Test
    void anUntypedLiteralIsAFloatToTheStatisticsToo() {
        def tenth = dir.resolve('tenth')
        java.nio.file.Files.createDirectories(tenth)
        OrcData.write(tenth.resolve('t.orc'), 'struct<id:int,x:float,y:double>',
                (0..<20_000).collect { int i -> [id: i, x: 0.1f, y: (Double) (double) 0.1f] as Map<String, Object> }.iterator())
        ['y == 0.1': 20_000, 'y <= 0.1': 20_000, 'y > 0.1': 0].each { String filter, int n ->
            assert run(tenth, filter, true)[0].size() == n && run(tenth, filter, false)[0].size() == n, filter
        }
    }

    @Test
    void sqlOverOrcTablesGetsItToo() {
        def sql = new XolveSql().table('sales', new OrcTable(sales))
        String q = 'SELECT region, COUNT(*) AS n, SUM(price) AS s FROM sales WHERE id < 8000 GROUP BY region'
        OrcScan.rowsRead.set(0)
        def on = sql.execute(q, new CpuBackend()).rows.sort { it.toString() }
        long read = OrcScan.rowsRead.get()
        OrcScan.pushdown = false
        def off
        try {
            off = sql.execute(q, new CpuBackend()).rows.sort { it.toString() }
        } finally {
            OrcScan.pushdown = true
        }
        assert on == off
        assert read == 10_000, "ORC decoded $read rows"
    }
}
