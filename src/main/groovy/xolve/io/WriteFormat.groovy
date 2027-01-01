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
import org.apache.arrow.vector.types.pojo.Field
import xolve.memory.DeviceBatch

import java.nio.file.Path

/** A file format Xolve writes: Parquet (core), ORC (xolve-orc). */
@CompileStatic
interface WriteFormat {
    String getName()

    /** the extension of the format's files, ".parquet" */
    String getExtension()

    /**
     * a writer of one file with these columns. Options are the format's own (both take
     * {@code compression}); an option a format doesn't know is an error.
     */
    BatchWriter create(Path file, Map<String, Field> fields, Map<String, Object> options)

    /** Writes the selected rows of batches to one file. */
    @CompileStatic
    static interface BatchWriter extends AutoCloseable {
        void write(DeviceBatch batch)

        /** rows written so far */
        long getRows()

        void close()
    }

    /** A writer that also takes some of a batch's rows by their indexes: what a table's partitions share a batch out by. */
    @CompileStatic
    static interface RowWriter extends BatchWriter {
        /** the batch's rows given, the first {@code count} of {@code rows}, whether selected or not */
        void write(DeviceBatch batch, int[] rows, int count)
    }
}
