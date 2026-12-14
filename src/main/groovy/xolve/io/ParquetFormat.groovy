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
package xolve.io

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import xolve.ops.ParquetScan
import xolve.ops.Scan

import java.nio.file.Path

/** Parquet: the units are row groups. */
@CompileStatic
class ParquetFormat implements ScanFormat, WriteFormat {
    static final ParquetFormat INSTANCE = new ParquetFormat()

    String getName() { 'parquet' }

    String getExtension() { '.parquet' }

    Scan open(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize, Map<Path, List<Integer>> units) {
        new ParquetScan(files, columns, allocator, batchSize, units)
    }

    long[] unitBytes(Path file) { ParquetScan.rowGroupBytes(file) }

    WriteFormat.BatchWriter create(Path file, Map<String, org.apache.arrow.vector.types.pojo.Field> fields, Map<String, Object> options) {
        new ParquetBatchWriter(file, fields, options)
    }

    private Object readResolve() { INSTANCE }
}
