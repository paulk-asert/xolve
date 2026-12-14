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
import xolve.io.XolvePaths
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static org.junit.jupiter.api.Assertions.assertEquals

/**
 * A table's directory as other tools leave it: macOS's AppleDouble files on exFAT and network
 * volumes (._part-00000.parquet, 4 KB of resource fork, not Parquet), Spark's _SUCCESS, Hadoop's
 * .crc files. They are skipped, as Hadoop and Spark skip them.
 */
class DataFilesTest {
    @TempDir
    Path dir

    @Test
    void hiddenAndUnderscoreFilesAreNotData() {
        def files = SalesData.write(dir, 1000, 2)
        files.each { Path f -> Files.write(f.resolveSibling('._' + f.fileName), new byte[4096]) }
        Files.write(dir.resolve('_SUCCESS'), new byte[0])
        Files.write(dir.resolve('.part-00000.parquet.crc'), new byte[12])
        Files.write(dir.resolve('_temporary.parquet'), new byte[10])
        assertEquals(files.sort(), XolvePaths.dataFiles(dir, '.parquet'))
        def r = Query.parquet(dir).aggregate([], count()).execute(new CpuBackend())
        assertEquals(2000L, ((Number) r.rows[0].count).longValue())
    }
}
