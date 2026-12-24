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
package xolve.jitsql

import ai.beestream.jitsql.runtime.Options
import xolve.exec.CpuBackend
import xolve.sql.XolveSql
import xolve.sql.XolveSqlTest

import java.nio.file.Files
import java.nio.file.Path

/**
 * A GPU with no room left, and then with some: a query that finds none is Xolve's, is tried again after a pause, and
 * is jitSQL's once there is room. The answers are the same throughout. (Until TornadoVM 8.3.1 the second try ended the JVM.)
 * Run by {@code jitsqlMemoryGpu}, with 1 GB for TornadoVM.
 */
class JitsqlMemoryGpu {
    static final long BUDGET = 1L << 30, LEFT = 100_000
    static final Map<String, String> QUERIES = [
            'one table': 'SELECT flag, SUM(cents) AS c, AVG(disc) AS d, COUNT(*) AS n FROM sales WHERE qty < 30 GROUP BY flag ORDER BY flag',
            'a join'   : 'SELECT kind, SUM(cents) AS c, COUNT(*) AS n FROM sales JOIN items ON item = item_id GROUP BY kind ORDER BY kind']

    static void main(String[] args) {
        Path dir = Files.createTempDirectory('xolve-jitsql-memory')
        try {
            check(dir)
        } finally {
            dir.toFile().deleteDir()
        }
        System.exit(0)                         // jitSQL's plans are still on the device
    }

    private static void check(Path dir) {
        def sales = Files.createDirectory(dir.resolve('sales')), items = dir.resolve('items.parquet')
        4.times { XolveSqlTest.write(sales.resolve("part-${it}.parquet"), JitsqlEngineTest.SALES, JitsqlEngineTest.sales(new Random(it), 50_000)) }
        XolveSqlTest.write(items, JitsqlEngineTest.ITEMS, (0..<600).collect { [item_id: it, kind: "kind ${it % 9}".toString(), price: 100L * it] as Map<String, Object> })
        def tables = { XolveSql sql -> sql.table('sales', sales).table('items', items) }
        def plain = tables(new XolveSql())
        def want = QUERIES.collectEntries { name, q -> [name, plain.execute(q, new CpuBackend()).rows] }
        // a batch for each file, so that a run has several
        def engines = ['STREAMED', 'RESIDENT'].collectEntries { [it, tables(new XolveSql()).aggregates(new JitsqlEngine(it, Options.defaults().withBatchRows(50_000)))] }

        def all = { String when, String should ->
            engines.each { mode, sql ->
                QUERIES.each { name, q ->
                    def r = sql.execute(q, new CpuBackend())
                    def said = r.plan.describe
                    String who = said.any { it.contains('failed, so Xolve ran it: Unable to allocate') } || said.any { it.startsWith('not jitSQL: Unable to allocate') } ? 'no room' :
                            said.any { it.startsWith('not jitSQL: failed the last time: Unable to allocate') } ? 'waiting' : JitsqlEngineTest.taken(r) ? 'jitSQL' : said.toString()
                    printf('%-28s %-9s %-10s %s%n', when, mode, name, who)
                    if (r.rows != want[name]) throw new IllegalStateException("$mode, $name, $when: ${r.rows}, not ${want[name]}")
                    // RESIDENT finds no room as it prepares a query, so the reason it gives stays the same while it waits
                    if (who != should && !(mode == 'RESIDENT' && should == 'waiting' && who == 'no room')) throw new IllegalStateException("$mode, $name, $when: $who, not $should")
                }
            }
        }
        def pause = { Thread.sleep(JitsqlEngine.PAUSE_MS + 500) }

        new DeviceHolder(BUDGET - LEFT).withCloseable {
            all('no room', 'no room')
            all('at once', 'waiting')
            pause()
            all('no room, after the pause', 'no room')
        }
        all('room, but too soon', 'waiting')
        pause()
        2.times { all('room, after the pause', 'jitSQL') }
        println 'the same answers throughout'
    }
}
