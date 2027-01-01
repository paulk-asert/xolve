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
import xolve.io.ParquetFormat
import xolve.io.ScanFormat
import xolve.ops.ParquetScan
import xolve.ops.Scan
import xolve.sql.ParquetTable

import java.nio.file.Path

/**
 * A Parquet table for Xolve SQL that Hardwood reads, whatever the rest of the process does:
 * {@code new XolveSql().table('sales', new HardwoodTable(path))}. Columns it doesn't read yet are Xolve's scan's.
 */
@CompileStatic
class HardwoodTable extends ParquetTable {
    HardwoodTable(Path path) { super(path) }

    HardwoodTable(Path path, List<Path> files) { super(path, files) }

    ScanFormat getFormat() { WhereItCan.INSTANCE }

    /** Hardwood's scan where it reads the columns asked for, else Xolve's */
    @CompileStatic
    static class WhereItCan implements ScanFormat {
        static final WhereItCan INSTANCE = new WhereItCan()

        String getName() { 'parquet' }

        String getExtension() { '.parquet' }

        Scan open(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize, Map<Path, List<Integer>> units) {
            new HardwoodProvider().scan(files, columns, allocator, batchSize, units) ?: new ParquetScan(files, columns, allocator, batchSize, units)
        }

        long[] unitBytes(Path file) { ParquetFormat.INSTANCE.unitBytes(file) }

        private Object readResolve() { INSTANCE }
    }
}
