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

import org.apache.arrow.memory.RootAllocator
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.memory.MemoryBudget
import xolve.memory.MemoryBudgetExceeded
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.*
import static org.junit.jupiter.api.Assertions.*

/**
 * Per-query memory budgets: a query over its budget stops with a message naming the operator
 * that asked, a join whose build table won't fit is refused before it runs, the profile shows
 * each operator's peak, and a refused query leaves nothing behind in the caller's allocator.
 */
class MemoryBudgetTest {
    @TempDir
    static Path dir
    static Path sales

    @BeforeAll
    static void data() {
        sales = dir.resolve('sales')
        SalesData.write(sales, 100_000, 2)
    }

    static Query query() {
        Query.parquet(sales).filter('price > 20').aggregate(['region'], sum('price'), count())
    }

    @Test
    void budgetsParse() {
        assertEquals(512L * 1024 * 1024, MemoryBudget.parse('512m'))
        assertEquals(2L << 30, MemoryBudget.parse('2G'))
        assertEquals(1536L, MemoryBudget.parse('1.5k'))
        assertEquals(1000L, MemoryBudget.parse(1000))
        assertThrows(IllegalArgumentException) { MemoryBudget.parse('lots') }
        assertTrue(MemoryBudget.DEFAULT > 0)
    }

    @Test
    void aQueryWithinItsBudgetShowsEachOperatorsPeak() {
        def r = query().memory('512m').execute(new CpuBackend())
        assertEquals(8, r.rows.size())
        assertTrue(r.profile.every { it.contains(' peak ') }, r.profile.join('\n'))
        assertEquals(r.rows, query().execute(new CpuBackend()).rows)
    }

    @Test
    void aQueryOverItsBudgetNamesTheOperator() {
        def e = assertThrows(MemoryBudgetExceeded) { query().memory('64k').execute(new CpuBackend()) }
        assertEquals(64 * 1024, e.budget)
        assertTrue(e.message.startsWith('query memory budget of 64.0 KB exceeded: '), e.message)
        assertTrue(e.operator.contains('ParquetScan') || e.operator.contains('FusedAggregate'), e.operator)
        assertTrue(e.message.contains('Query.memory'), e.message)
        assertTrue(e.requested > 0)
    }

    @Test
    void aRefusedQueryLeavesNothingInTheCallersAllocator() {
        new RootAllocator().withCloseable { allocator ->
            try {
                query().memory('64k').build(new CpuBackend(), allocator).withCloseable { op -> while (op.next() != null) {} }
                fail('not refused')
            } catch (MemoryBudgetExceeded expected) {
            }
            assertEquals(0L, allocator.allocatedMemory)
        }
    }

    @Test
    void aJoinTableTooBigForTheBudgetIsRefusedBeforeTheProbeRuns() {
        // the build side (every sale, by id) runs with its own budget; the probe query's is too small for its table
        def build = Query.parquet(sales).memory('1g')
        def e = assertThrows(MemoryBudgetExceeded) {
            Query.parquet(sales).memory('4m').join(build, on: 'id', columns: [p2: 'price', c2: 'category'], name: 'all sales')
                    .aggregate([], count()).execute(new CpuBackend())
        }
        assertTrue(e.message.startsWith('join: the build side all sales takes about '), e.message)
        assertEquals('all sales', e.operator)
        assertTrue(e.requested > 4L << 20, "estimate ${e.requested}")
    }

    @Test
    void theBuildSideRunsWithinTheProbeQuerysBudget() {
        def e = assertThrows(MemoryBudgetExceeded) {
            Query.parquet(sales).memory('64k').join(Query.parquet(sales), on: 'id', columns: [p2: 'price'])
                    .aggregate([], count()).execute(new CpuBackend())
        }
        assertTrue(e.message.contains('64.0 KB'), e.message)
    }

    @Test
    void aJoinThatFitsRunsAndIsCharged() {
        def r = Query.parquet(sales).memory('1g').join(Query.parquet(sales).filter('id < 1000'), on: 'id', columns: [p2: 'price'])
                .aggregate([], count()).execute(new CpuBackend())
        assertEquals(1000L, ((Number) r.rows[0].count).longValue())
    }
}
