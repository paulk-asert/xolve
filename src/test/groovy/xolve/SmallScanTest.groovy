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
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum
import static org.junit.jupiter.api.Assertions.assertEquals

/**
 * A scan of fewer rows than a batch holds gets a batch of that size, not 64K rows (a 1024-float
 * vector column is 4 KB a row). Its row count is then no multiple of the fused aggregate's rows per
 * work item, whose last, partial item must still be counted.
 */
class SmallScanTest {
    @TempDir
    Path dir

    @Test
    void aFusedAggregateOverASmallScanCountsEveryRow() {
        [1, 7, 300, 1001].each { int n ->
            def files = SalesData.write(dir.resolve("s$n"), n, 1)
            def rows = SalesData.rows(n, 42).toList()
            def r = Query.parquet(files[0]).filter('price > 20').aggregate(['region'], count(), sum('price'))
                    .execute(new CpuBackend())
            def want = rows.findAll { ((Number) it.price).floatValue() > 20f }.groupBy { it.region }
            assertEquals(want.collectEntries { k, v -> [k, v.size()] }, r.rows.collectEntries { [it.region, ((Number) it.count).intValue()] }, "$n rows")
            assertEquals(1, r.profile.count { it.contains('FusedAggregate') }, r.profile.join('\n'))
            String scan = r.profile.find { it.contains('ParquetScan') }
            assert !(scan =~ /peak [0-9.]+ MB/) || n > 1000, scan
        }
    }
}
