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

import dev.hardwood.HardwoodContext
import dev.hardwood.InputFile
import dev.hardwood.reader.ParquetFileReader
import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Field
import xolve.Query
import xolve.io.ScanFormat
import xolve.io.WriteFormat
import xolve.ops.Scan

import java.nio.file.Path

/**
 * Parquet read and written by Hardwood (hardwood.dev) in place of Xolve's own scan and parquet-java's writer, for
 * one query by name: {@code HardwoodFormat.query('/data/sales')} for {@code Query.parquet}, and
 * {@code query.write(dir, format: HardwoodFormat.INSTANCE)}, which refuse what Hardwood doesn't do here. With the module
 * on the class path, plain {@code Query.parquet} and {@code write} are Hardwood's too, where it can (HardwoodProvider).
 * The units are row groups.
 */
@CompileStatic
class HardwoodFormat implements ScanFormat, WriteFormat {
    static final HardwoodFormat INSTANCE = new HardwoodFormat()

    /** Hardwood's threads, for every scan and writer of the process */
    @Lazy
    static HardwoodContext context = HardwoodContext.create()

    static Query query(Object... paths) { Query.files(INSTANCE, paths) }

    String getName() { 'hardwood' }

    String getExtension() { '.parquet' }

    Scan open(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize, Map<Path, List<Integer>> units) {
        new HardwoodScan(files, columns, allocator, batchSize, units)
    }

    long[] unitBytes(Path file) {
        ParquetFileReader.open(InputFile.of(file), context).withCloseable { ParquetFileReader r ->
            r.fileMetaData.rowGroups().collect { it.totalByteSize() } as long[]
        }
    }

    WriteFormat.BatchWriter create(Path file, Map<String, Field> fields, Map<String, Object> options) {
        new HardwoodBatchWriter(file, fields, options)
    }

    private Object readResolve() { INSTANCE }
}
