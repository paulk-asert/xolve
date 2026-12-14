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
import xolve.cdata.CData
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.memory.DeviceBatch

import java.lang.foreign.Arena
import java.lang.foreign.ValueLayout
import java.nio.file.Files
import java.nio.file.Path

/**
 * A query's results handed to the C consumer through the C Stream interface, against the same query
 * consumed in Java (the floor: no handoff at all). Usage: CDataBench [rows=N] [files=N] [runs=N]
 */
class CDataBench {
    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int, files = (opts.files ?: '4') as int, runs = (opts.runs ?: '5') as int
        Path dir = Path.of("build/cdata-sales-$rows-$files").toAbsolutePath()
        if (!Files.exists(dir)) SalesData.write(dir, rows, files)
        CDataTest.loadConsumer()
        def best = { Closure<Long> c -> (1..runs).collect { c() }.min() / 1e6d }
        ['with a filter (a selection: compacted either way)': { -> Query.parquet(dir).filter('price > 20').project(id: 'id', price: 'price', qty: 'qty', revenue: 'price * qty') },
         'without a filter (zero-copy lends the buffers)': { -> Query.parquet(dir).project(id: 'id', price: 'price', qty: 'qty', revenue: 'price * qty') }].each { String name, Closure<Query> query ->
            println "\n${String.format('%,d', rows * files)} rows, 4 columns out, $name; best of $runs"
            double java = best {
                long start = System.nanoTime()
                new RootAllocator().withCloseable { a ->
                    def op = query().build(new CpuBackend(), a)
                    DeviceBatch b
                    while ((b = op.next()) != null) b.selectedCount()
                    op.close()
                }
                System.nanoTime() - start
            }
            printf '  in Java, no handoff                             %6.1f ms%n', java
            [['zero-copy, consumer releases each batch', true, 0], ['copying, consumer releases each batch', false, 0],
             ['copying, consumer holds every batch', false, 1]].each { List m ->
                long out = 0
                double ms = best {
                    long start = System.nanoTime()
                    def r = CDataTest.runC(query(), (boolean) m[1], (int) m[2])
                    out = (long) r.rows
                    System.nanoTime() - start
                }
                printf '  to C, %-40s %6.1f ms  (%,d rows, %.1f M rows/s)%n', m[0], ms, out, out / ms / 1000
            }
        }
        assert CData.liveExports() == 0
    }
}
