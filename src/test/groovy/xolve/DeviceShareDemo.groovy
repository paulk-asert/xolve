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

import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.DeviceGate
import xolve.exec.TornadoBackend
import xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Callable
import java.util.concurrent.Executors

import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * Many sessions, one GPU: several queries at once in one JVM, as in a Kyuubi engine or a Flight SQL
 * service, under DeviceGate's settings. Each setting runs the same heavy float GROUP BY from every
 * session at once, and every answer must be the CPU's. Usage: DeviceShareDemo [sessions=4] [runs=3]
 */
class DeviceShareDemo {
    static final String HEAVY = (1..12).collect { k -> "price * qty * 0.0$k - tax * (price + $k.0) * (qty - tax)" }.join(' + ')

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int sessions = (opts.sessions ?: '4') as int, runs = (opts.runs ?: '3') as int
        Path dir = Path.of('build/sales')
        if (!Files.isDirectory(dir) || !Files.list(dir).withCloseable { it.findAny().present }) SalesData.write(dir, 1_000_000, 4)
        def query = { Backend b ->
            Query.parquet(dir).filter('qty != null').project(region: 'region', score: HEAVY).aggregate(['region'], sum('score'), count()).execute(b)
        }
        def reference = query(new CpuBackend()).rows.sort { it.region }
        query(new TornadoBackend(minCostForGpu: 0))                // compile the kernel once, outside the timings
        println "$sessions sessions at once, each running a heavy float GROUP BY $runs times over ${dir} (4M rows)\n"

        [['the CPU only', null],
         ['1 device slot, wait when busy', new DeviceGate(1, false)],
         ['2 device slots, wait when busy', new DeviceGate(2, false)],
         ['1 device slot, the CPU when busy', new DeviceGate(1, true)]].each { List setting ->
            String name = setting[0]
            DeviceGate gate = (DeviceGate) setting[1]
            def pool = Executors.newFixedThreadPool(sessions)
            long t0 = System.nanoTime()
            List<List<Map<String, Object>>> answers = pool.invokeAll((1..sessions).collect { int s ->
                { ->
                    Backend b = gate == null ? new CpuBackend() : new TornadoBackend(minCostForGpu: 0, gate: gate)
                    List<Map<String, Object>> last = null
                    runs.times { last = query(b).rows.sort { it.region } }
                    last
                } as Callable<List<Map<String, Object>>>
            })*.get()
            long ms = (long) ((System.nanoTime() - t0) / 1e6)
            pool.shutdown()
            boolean same = answers.every { it == reference }
            printf('%-34s %,6d ms for %d queries; answers %s%n', name, ms, sessions * runs, same ? 'the CPU\'s, every one' : 'DIFFERENT')
            if (gate != null) println "  $gate"
            if (!same) throw new IllegalStateException("$name: an answer differs from the CPU's")
        }
    }
}
