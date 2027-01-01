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
package xolve.hardwood

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Field
import xolve.io.ParquetProvider
import xolve.io.TableCache
import xolve.io.WriteFormat
import xolve.io.XolvePaths
import xolve.ops.Scan

import java.nio.file.Path

/**
 * Hardwood for {@code Query.parquet}, SQL's Parquet tables, {@code Query.write} and Iceberg's writes, with no change to
 * the code that uses them (see ParquetFormat for when). What Hardwood's scan or writer here doesn't do is left to
 * Xolve's: nested, DECIMAL and vector columns, files on object stores to read, a table cache, a writer's other options.
 */
@CompileStatic
class HardwoodProvider implements ParquetProvider {
    String getName() { 'hardwood' }

    Scan scan(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize, Map<Path, List<Integer>> units) {
        // the cache keeps what Xolve's scan decoded, and serves it
        if (TableCache.shared() != null || files.any { !XolvePaths.isLocal(it) }) return null
        try {
            return new HardwoodScan(files, columns, allocator, batchSize, units)
        } catch (UnsupportedOperationException ignored) {
            return null
        }
    }

    WriteFormat.BatchWriter writer(Path file, Map<String, Field> fields, Map<String, Object> options) {
        HardwoodBatchWriter.writes(fields, options) ? new HardwoodBatchWriter(file, fields, options) : null
    }
}
