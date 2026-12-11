package org.apache.xolve

import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.io.SalesData
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static org.apache.xolve.ops.HashAggregate.count
import static org.apache.xolve.ops.HashAggregate.sum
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
