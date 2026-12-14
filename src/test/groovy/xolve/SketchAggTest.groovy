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

import org.apache.datasketches.hll.HllSketch
import org.apache.datasketches.hll.TgtHllType
import org.apache.datasketches.hll.Union
import xolve.exec.CpuBackend
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.*
import static org.junit.jupiter.api.Assertions.*

/**
 * Approximate aggregates with Apache DataSketches: estimates identical to a sketch built directly
 * over the same values, close to the exact answers, mergeable, and never in a fused kernel.
 */
class SketchAggTest {
    @TempDir
    static Path dir
    static List<Map<String, Object>> rows

    @BeforeAll
    static void data() {
        def rnd = new Random(11)
        // region r has 1,000 * (r + 1) distinct users; names repeat users' ids as text; amounts ~10% NULL
        rows = (0..<120_000).collect { int i ->
            int region = i % 8
            int user = rnd.nextInt(1000 * (region + 1))
            [region: region, user: user, name: user % 50 == 0 ? '' : "user-$user".toString(),
             amount: rnd.nextInt(10) == 0 ? null : (Object) (float) (rnd.nextGaussian() * 100 + 500)] as Map<String, Object>
        }
        JoinTest.write(dir.resolve('t.parquet'), '''message t { required int32 region; required int32 user; required binary name (UTF8);
            optional float amount; }''', rows)
    }

    static Query t() { Query.parquet(dir.resolve('t.parquet')).batchSize(8192) }

    static Map<Integer, Map> byRegion(List<Map> rs) { rs.collectEntries { [((Number) it.region).intValue(), it] } }

    @Test
    void distinctCountsAreTheSketchesOwnEstimates() {
        def r = byRegion(t().aggregate(['region'], approxCountDistinct('user'), approxCountDistinct('name'), count()).execute(new CpuBackend()).rows)
        (0..<8).each { int g ->
            def mine = rows.findAll { it.region == g }
            def users = new HllSketch(12, TgtHllType.HLL_8), names = new HllSketch(12, TgtHllType.HLL_8)
            mine.each {
                users.update((long) (int) it.user)
                byte[] b = ((String) it.name).getBytes('UTF-8')
                if (b.length > 0) names.update(b)                    // as Spark: empty strings aren't counted
            }
            assertEquals(Math.round(users.estimate), r[g].approx_distinct_user, "region $g")
            assertEquals(Math.round(names.estimate), r[g].approx_distinct_name, "region $g")
            long exact = mine*.user.toSet().size()
            assertEquals(exact, (long) r[g].approx_distinct_user, exact * 0.03d, "region $g against the exact count")
        }
    }

    @Test
    void quantilesAreWithinTheRankError() {
        def r = t().aggregate([], approxQuantile('amount', 0.5), approxQuantile('amount', 0.9, 'p90')).execute(new CpuBackend()).rows[0]
        List<Float> sorted = rows*.amount.findAll { it != null }.sort() as List<Float>
        [[0.5d, r.q50_amount], [0.9d, r.p90]].each { List q ->
            double fraction = (double) q[0], value = (double) q[1]
            double rank = sorted.count { it <= value } / (double) sorted.size()
            assertEquals(fraction, rank, 0.03d, "the rank of the $fraction quantile $value")
        }
    }

    @Test
    void sketchesSerialiseAndMerge() {
        def perRegion = t().aggregate(['region'], hllSketch('user'), approxCountDistinct('user')).execute(new CpuBackend()).rows
        def union = new Union(12)
        perRegion.each { row ->
            def sketch = HllSketch.heapify((byte[]) row.hll_user)
            assertEquals(row.approx_distinct_user, Math.round(sketch.estimate))
            union.update(sketch)
        }
        long global = (long) t().aggregate([], approxCountDistinct('user')).execute(new CpuBackend()).rows[0].approx_distinct_user
        long exact = rows*.user.toSet().size()
        assertEquals((double) exact, union.result.estimate, exact * 0.03d)       // merged regions ~ all of them
        assertEquals((double) exact, (double) global, exact * 0.03d)
    }

    @Test
    void sketchesStayOnTheHost() {
        def r = t().aggregate(['region'], approxCountDistinct('user'), sum('amount')).execute(new CpuBackend())
        def plan = r.profile.join('\n')
        assertTrue(plan.contains('HashAggregate') && !plan.contains('FusedAggregate'), plan)
        // the same query without the sketch fuses
        assertTrue(t().aggregate(['region'], sum('amount')).execute(new CpuBackend()).profile.join('\n').contains('FusedAggregate'))
    }

    @Test
    void emptyInputAndNulls() {
        def none = t().filter('user < 0').aggregate([], approxCountDistinct('user'), approxQuantile('amount', 0.5), count()).execute(new CpuBackend()).rows[0]
        assertEquals(0L, none.approx_distinct_user)
        assertNull(none.q50_amount)
        assertEquals(0L, none.count)
        assertThrows(IllegalArgumentException) { t().aggregate([], approxQuantile('name', 0.5)).execute(new CpuBackend()) }
        assertThrows(IllegalArgumentException) { approxQuantile('amount', 1.5) }
    }
}
