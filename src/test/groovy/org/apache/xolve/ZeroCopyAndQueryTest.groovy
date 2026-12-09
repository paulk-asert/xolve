package org.apache.xolve

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.Float4Vector
import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.expr.ExprParser
import org.apache.xolve.io.SalesData
import org.apache.xolve.memory.DeviceColumn
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static org.apache.xolve.expr.Exprs.*
import static org.apache.xolve.ops.HashAggregate.*

class ZeroCopyAndQueryTest {
    @TempDir
    Path tmp

    @Test
    void arrowAndTornadoShareOneBuffer() {
        new RootAllocator().withCloseable { alloc ->
            new DeviceColumn(alloc, DeviceColumn.float4('x'), 64).withCloseable { col ->
                col.valueCount = 3
                col.setFloat(0, 1.5f)
                col.setNull(1)
                col.floats.set(2, 7f)                         // written through TornadoVM's view...
                def v = (Float4Vector) col.vector
                assert v.get(0) == 1.5f && v.isNull(1)
                col.validity.set(0, (byte) 0b101)              // ...and its validity bitmap
                assert v.get(2) == 7f                          // ...seen by Arrow, no copy
                assert col.floats.get(0) == 1.5f
                assert col.floats.size == 64
                assert v.dataBuffer.memoryAddress() - DeviceColumn.HEADER == col.floats.segmentWithHeader.address()
            }
        }
    }

    @Test
    void parserProducesTheIr() {
        assert ExprParser.parse('price > 10 && qty != null') == col('price').gt(10).and(col('qty').isNotNull())
        assert ExprParser.parse('-a * sqrt(b)').toString() == '((0 - a) * sqrt(b))'
        assert ExprParser.parse('x > 1 ? x : 0').toString() == 'CASE WHEN (x > 1) THEN x ELSE 0 END'
    }

    @Test
    void endToEndQueryMatchesIndependentComputation() {
        int perFile = 30_000
        SalesData.write(tmp, perFile, 2)
        def result = Query.parquet(tmp).batchSize(8192)
                .filter('price > 20 && qty != null')
                .project(region: 'region', revenue: 'price * qty * (1 + tax)')
                .aggregate(['region'], sum('revenue'), count())
                .execute(new CpuBackend())

        // the same thing, row at a time, from the generator rather than the Parquet files
        Map<Integer, List<Number>> expected = [:].withDefault { [0d, 0L] }
        (0..1).each { int f ->
            SalesData.rows(perFile, 42 + f, f * perFile).each { Map r ->
                if (r.price > 20f && r.qty != null) {
                    float revenue = (float) ((float) ((float) r.price * (float) r.qty) * (float) (1f + (float) r.tax))
                    def e = expected[(int) r.region]
                    e[0] = e[0] + revenue
                    e[1] = e[1] + 1
                }
            }
        }
        assert result.rows.size() == expected.size()
        result.rows.each { Map row ->
            def e = expected[(int) row.region]
            assert row.count == e[1]
            assert Math.abs((double) row.sum_revenue - (double) e[0]) < 1e-6 * (double) e[0]
        }
    }
}
