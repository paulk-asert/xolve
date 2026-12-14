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

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import uk.ac.manchester.tornado.api.types.arrays.FloatArray
import xolve.exec.CpuBackend
import xolve.exec.TinyValues
import xolve.exec.TornadoBackend
import xolve.expr.ExprParser
import xolve.codegen.KernelGenerator
import xolve.memory.DeviceColumn

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.count

/** FLOATs so near 0 that some devices take them for 0: seen wherever they are, and then computed on the CPU. */
class TinyValuesTest {
    @TempDir
    static Path dir

    static final List<Float> TINY = [1e-40f, -1e-40f, Float.MIN_VALUE, -Float.MIN_VALUE, Math.nextDown(Float.MIN_NORMAL), Math.nextUp(-Float.MIN_NORMAL)]
    static final List<Float> OTHERS = [0f, -0f, Float.MIN_NORMAL, -Float.MIN_NORMAL, 1f, -1f, Float.MAX_VALUE, Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY]

    @Test
    void seenWhereverTheyAre() {
        [1, 7, 8, 1000, 4099].each { int n ->
            def a = new FloatArray(n + 1)
            (0..n).each { a.set(it, OTHERS[it % OTHERS.size()]) }
            assert !TinyValues.any(a, n)
            [0, n.intdiv(2), n - 1].unique().each { int at ->
                float was = a.get(at)
                TINY.each { a.set(at, it); assert TinyValues.any(a, n): "$it at $at of $n" }
                OTHERS.each { a.set(at, it); assert !TinyValues.any(a, n): "$it at $at of $n" }
                a.set(at, was)
            }
            a.set(n, 1e-40f)
            assert !TinyValues.any(a, n)      // past the batch's rows
        }
    }

    @Test
    void aKernelKnowsItsTinyConstants() {
        def kernel = { String filter -> KernelGenerator.generate([f: DeviceColumn.float4('f')], ExprParser.parse(filter), [:]) }
        assert kernel('f > 1.0e-40').tinyConstant
        assert !kernel('f > 1.0e-30').tinyConstant && !kernel('f > 0').tinyConstant
    }

    static final List<String> FILTERS = ['f == 0', 'f > 0', 'f < 0', 'f * 1.0e10 > 0', 'f > 1.0e-41', 'f != null']

    static List<Long> counts(backend, String table) {
        FILTERS.collect { (Query.parquet(dir.resolve(table)).batchSize(1024).filter(it).aggregate([], count()).execute(backend).rows[0].values() as List)[0] as long }
    }

    static void write() {
        [tiny: 1e-40f, plain: 1e-30f].each { String table, float small ->
            def rows = (0..<10_000).collect { int i -> [f: i % 11 == 0 ? null : i % 7 == 0 ? 0f : i > 5000 && i % 5 == 0 ? (i % 2 ? small : -small) : (float) (i - 5000)] }
            JoinTest.write(Files.createDirectories(dir.resolve(table)).resolve('a.parquet'), 'message m { optional float f; }', rows as List<Map<String, Object>>)
        }
    }

    /** testTinyGpu: the device's answers are the CPU's, unless told that they needn't be */
    static void main(String[] args) {
        assert TornadoBackend.available()
        dir = Files.createTempDirectory('xolve-tiny')
        try {
            write()
            boolean flushed = TinyValues.ask()
            assert flushed == TinyValues.flushedByDevice()
            assert !TinyValues.ask(1e-30f)                    // it can say no: an error in asking counts as yes
            ['tiny', 'plain'].each { assert counts(new TornadoBackend(minCostForGpu: 0), it) == counts(new CpuBackend(), it) }
            def ranOn = { String table, Map options ->
                def r = Query.parquet(dir.resolve(table)).filter('f > 0').aggregate([], count()).execute(new TornadoBackend([minCostForGpu: 0] + options))
                r.profile.join(' ').find(/on (tornado|cpu \([^)]*\))/)
            }
            assert ranOn('plain', [:]) == 'on tornado'
            assert ranOn('tiny', [:]) == (flushed ? 'on cpu (tiny values)' : 'on tornado')
            assert ranOn('tiny', [flushTiny: true]) == 'on tornado'
            assert (counts(new TornadoBackend(minCostForGpu: 0, flushTiny: true), 'tiny') == counts(new CpuBackend(), 'tiny')) == !flushed
            println "Tiny FLOATs: ${flushed ? 'the device takes them for 0, so the CPU has those batches' : 'the device keeps them'}; ${FILTERS.size()} filters agree"
        } finally {
            dir.toFile().deleteDir()
        }
    }
}
