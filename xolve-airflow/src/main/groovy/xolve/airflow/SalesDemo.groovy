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
package xolve.airflow

import groovy.transform.CompileStatic
import xolve.Query
import xolve.Result
import xolve.io.SalesData
import xolve.ops.ParquetScan

import java.nio.file.DirectoryNotEmptyException
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption

import static xolve.ops.HashAggregate.avg
import static xolve.ops.HashAggregate.count
import static xolve.ops.HashAggregate.sum

/**
 * The work behind the Dag's tasks, independent of Airflow, so it can be tested without a
 * scheduler. Every method takes and returns plain JSON-able values (what XCom carries): paths and
 * numbers go between tasks, batches never do, since each Airflow task runs in its own JVM.
 */
@CompileStatic
class SalesDemo {
    /**
     * Writes the sales data set unless it is already there; returns what the next task needs. The
     * files are written to a temporary directory that is then renamed into place atomically, so a
     * concurrent run, or a retry after a crash, never sees (or reuses) half-written files.
     */
    static Map<String, Object> generate(Path dir, int rowsPerFile, int files) {
        long start = System.nanoTime()
        boolean written = false
        if (!complete(dir, files)) {
            if (Files.exists(dir)) throw new IllegalStateException("$dir exists but doesn't hold $files Parquet files: remove it")
            Files.createDirectories(dir.parent)
            Path tmp = Files.createTempDirectory(dir.parent, dir.fileName.toString() + '.tmp-')
            try {
                SalesData.write(tmp, rowsPerFile, files)
                Files.move(tmp, dir, StandardCopyOption.ATOMIC_MOVE)
                written = true
            } catch (FileAlreadyExistsException | DirectoryNotEmptyException ignored) {
                // another run got there first: use its files
            } finally {
                if (Files.exists(tmp)) tmp.toFile().deleteDir()
            }
            if (!complete(dir, files)) throw new IllegalStateException("$dir is incomplete after writing")
        }
        [path: dir.toAbsolutePath().toString(), files: files, rows: (long) rowsPerFile * files,
         written: written, seconds: (System.nanoTime() - start) / 1e9d] as Map<String, Object>
    }

    private static boolean complete(Path dir, int files) {
        Files.isDirectory(dir) && ParquetScan.list(dir).size() == files
    }

    /** the demo query (XolveDemo's): filter, three computed columns, GROUP BY region */
    static Query query(Path dir) {
        Query.parquet(dir)
                .filter('price > 20 && qty != null')
                .project(region: 'region',
                        revenue: 'price * qty * (1 + tax)',
                        discounted: 'qty >= 10 ? price * qty * 0.9 : price * qty',
                        oddRatio: 'sqrt(price) / (qty - 5)')
                .aggregate(['region'], sum('revenue'), avg('discounted'), count(), count('oddRatio'))
    }

    /** runs the query; returns the groups, timing and profile (where each kernel ran) */
    static Map<String, Object> revenueByRegion(Path dir, String backend) {
        Result r = query(dir).execute(Query.backend(backend))
        def groups = r.rows.toSorted { Map a, Map b -> (a.region as Integer) <=> (b.region as Integer) }
        [backend: r.backend, millis: r.nanos / 1e6d, groups: groups, profile: r.profile] as Map<String, Object>
    }

    /** checks a summary and renders it; throws (failing the task) if it is implausible */
    static String report(Map<String, Object> summary, long rowsScanned) {
        def groups = (List<Map<String, Object>>) summary.groups
        if (!groups) throw new IllegalStateException('the query returned no groups')
        long counted = groups.sum { Map g -> ((Number) g['count']).longValue() } as long
        if (counted <= 0 || counted > rowsScanned) throw new IllegalStateException("$counted rows counted out of $rowsScanned scanned")
        def lines = groups.collect { Map g ->
            String.format('%6d | %16s | %14s | %9d', g.region, String.format('%,.2f', ((Number) g.sum_revenue).doubleValue()),
                    String.format('%,.2f', ((Number) g.avg_discounted).doubleValue()), ((Number) g['count']).longValue())
        }
        List<String> out = []
        out << "Xolve on ${summary.backend}: ${String.format('%.1f', ((Number) summary.millis).doubleValue())} ms, ${String.format('%,d', counted)} of ${String.format('%,d', rowsScanned)} rows passed the filter".toString()
        out << 'region |      sum_revenue | avg_discounted |     count'
        out.addAll(lines)
        out << 'profile:'
        out.addAll((List<String>) summary.profile)
        out.join('\n')
    }
}
