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

/**
 * Parquet: the units are row groups. Read by Xolve's own scan and written through parquet-java, unless a
 * {@link ParquetProvider} is on the class path (xolve-hardwood): adding one is asking for it, so it then reads and
 * writes what it can, and Xolve's own the rest. {@code -Dxolve.parquet=xolve} leaves it out, for a process that has it
 * only for the queries that name it; {@code -Dxolve.parquet=hardwood} says which, and fails if it isn't there.
 */
@CompileStatic
class ParquetFormat implements ScanFormat, WriteFormat {
    static final ParquetFormat INSTANCE = new ParquetFormat()

    private static List<ParquetProvider> found

    private static synchronized List<ParquetProvider> providers() {
        if (found == null) found = ServiceLoader.load(ParquetProvider, ParquetFormat.classLoader).toList()
        found
    }

    /** the provider that reads and writes in place of Xolve's own, or null */
    static ParquetProvider provider() {
        String asked = System.getProperty('xolve.parquet')
        if (asked == 'xolve') return null
        def all = providers()
        if (asked == null) return all ? all[0] : null
        def named = all.find { it.name == asked }
        if (named == null) throw new IllegalStateException("-Dxolve.parquet=$asked, but nothing of that name is on the class path (xolve-hardwood, for hardwood); ${all ? 'there is ' + all*.name.join(', ') : 'xolve is the only other value'}")
        named
    }

    String getName() { 'parquet' }

    String getExtension() { '.parquet' }

    Scan open(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize, Map<Path, List<Integer>> units) {
        provider()?.scan(files, columns, allocator, batchSize, units) ?: new ParquetScan(files, columns, allocator, batchSize, units)
    }

    long[] unitBytes(Path file) { ParquetScan.rowGroupBytes(file) }

    WriteFormat.BatchWriter create(Path file, Map<String, org.apache.arrow.vector.types.pojo.Field> fields, Map<String, Object> options) {
        provider()?.writer(file, fields, options) ?: new ParquetBatchWriter(file, fields, options)
    }

    private Object readResolve() { INSTANCE }
}
