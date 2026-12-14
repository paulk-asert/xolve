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
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.expr.ExprParser
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.ops.ComputeOperator
import xolve.ops.FusedAggregate
import xolve.ops.HashAggregate
import xolve.expr.Col
import xolve.ops.Operator
import org.apache.arrow.vector.types.pojo.Field

/**
 * Kernel throughput without I/O: one in-memory batch fed to the same fused operator many times,
 * for a cheap and a compute-heavy projection. Shows where offload pays: arithmetic intensity
 * must outweigh moving the columns to the device and back.
 */
class KernelBench {
    static final Map<String, String> EXPRESSIONS = [
            cheap: 'price * qty * (1 + tax)',
            heavy: '''sqrt(abs(sin(price) * cos(qty) + exp(tax * 0.1))) +
                      pow(abs(tanh(price / 50) - cos(qty * 0.3)), 1.7) +
                      ln(1 + abs(sin(price * qty) * cos(price - qty))) +
                      sqrt(abs(sin(price * 0.01) * exp(cos(qty)))) * tanh(price * tax + 0.5)''',
    ]

    static void run(Backend backend, Map opts) {
        int rows = (opts.rows ?: '4000000') as int
        int reps = (opts.reps ?: '20') as int
        rows = rows - rows % 8
        if (backend.hasProperty('minCostForGpu')) backend['minCostForGpu'] = 0   // measure the GPU even for cheap kernels
        println "Kernel benchmark: ${String.format('%,d', rows)} rows in one batch, $reps repetitions, backend ${backend.name}"
        new RootAllocator().withCloseable { alloc ->
            def fields = [DeviceColumn.float4('price'), DeviceColumn.float4('qty'), DeviceColumn.float4('tax'), DeviceColumn.int32('region', false)]
            def batch = new DeviceBatch(rows)
            fields.each { batch.addDevice(new DeviceColumn(alloc, it, rows)) }
            def rnd = new Random(1)
            for (int i = 0; i < rows; i++) {
                batch.device('price').setFloat(i, (float) (1 + rnd.nextInt(20000) / 100f))
                if (i % 10) batch.device('qty').setFloat(i, (float) (1 + rnd.nextInt(20))) else batch.device('qty').setNull(i)
                batch.device('tax').setFloat(i, (float) (rnd.nextInt(4) * 0.05f))
                batch.device('region').setInt(i, rnd.nextInt(8))
            }
            batch.rowCount = rows
            EXPRESSIONS.each { name, text ->
                [backend, new CpuBackend()].unique { it.name }.each { Backend b ->
                    def source = new Repeat(batch, fields, reps + 3)
                    def op = new ComputeOperator(source, null, [score: ExprParser.parse(text)], b, alloc)
                    List<Long> times = []
                    while (true) {
                        long t = System.nanoTime()
                        if (op.next() == null) break
                        times << System.nanoTime() - t
                    }
                    def warm = times.drop(3).sort()
                    double median = warm[warm.size().intdiv(2)] / 1e6d
                    printf '  %-6s %-8s median %8.2f ms  (%6.0f M rows/s)  cost/row %d, %s%n', name, b.name, median, rows / median / 1e3d,
                            op.kernel.costPerRow, op.stats.detail
                    op.close()
                }
            }
            batch.close()
            // the fused pipeline as a query runs it: 64K-row batches, refilled in place
            int small = (opts.fusionBatch ?: '65536') as int
            def b64 = new DeviceBatch(small)
            fields.each { b64.addDevice(new DeviceColumn(alloc, it, small)) }
            def rnd2 = new Random(1)
            for (int i = 0; i < small; i++) {
                b64.device('price').setFloat(i, (float) (1 + rnd2.nextInt(20000) / 100f))
                if (i % 10) b64.device('qty').setFloat(i, (float) (1 + rnd2.nextInt(20))) else b64.device('qty').setNull(i)
                b64.device('tax').setFloat(i, (float) (rnd2.nextInt(4) * 0.05f))
                b64.device('region').setInt(i, rnd2.nextInt(8))
            }
            b64.rowCount = small
            fusion(backend, b64, fields, rows.intdiv(small) as int, alloc)
            b64.close()
        }
    }

    /** SELECT region, SUM(expr), COUNT(*) ... GROUP BY region: FilterProject + HashAggregate vs fused */
    static void fusion(Backend backend, DeviceBatch batch, List<Field> fields, int reps, alloc) {
        println "\nGROUP BY region, ${reps} batches of ${String.format('%,d', batch.rowCount)} rows (ms for all ${String.format('%,d', reps * batch.rowCount)} rows):"
        def filter = ExprParser.parse('qty != null')
        EXPRESSIONS.each { name, text ->
            def score = ExprParser.parse(text)
            [backend, new CpuBackend()].unique { it.name }.each { Backend b ->
                double unfused = perBatch(1) {
                    def project = new ComputeOperator(new Repeat(batch, fields, reps), filter, [region: new Col('region'), score: score], b, alloc)
                    def agg = new HashAggregate(project, ['region'], [HashAggregate.sum('score'), HashAggregate.count()], alloc)
                    agg.next(); agg.close()
                }
                double fused = perBatch(1) {
                    def op = new FusedAggregate(new Repeat(batch, fields, reps), filter, 'region', [0, 7] as int[],
                            [HashAggregate.sum('score'), HashAggregate.count()], [score, null], b, alloc, batch.capacity)
                    op.next(); op.close()
                }
                printf '  %-6s %-8s unfused %7.2f   fused %7.2f   (%.1fx)%n', name, b.name, unfused, fused, unfused / fused
            }
        }
    }

    /** median over 5 runs of (time / reps), after one warm-up run */
    static double perBatch(int reps, Closure run) {
        run()
        List<Double> times = (1..5).collect { long t = System.nanoTime(); run(); (System.nanoTime() - t) / 1e6d / reps }
        times.sort()[2]
    }

    /** hands out the same batch n times */
    static class Repeat implements Operator {
        final DeviceBatch batch
        final Map<String, Field> outputFields
        int left
        final Stats stats = new Stats('Repeat')

        Repeat(DeviceBatch batch, List<Field> fields, int n) {
            this.batch = batch
            this.outputFields = fields.collectEntries { [it.name, it] }
            this.left = n
        }

        DeviceBatch next() { left-- > 0 ? batch : null }
        List<Operator> getChildren() { [] }
        void close() {}
    }
}
