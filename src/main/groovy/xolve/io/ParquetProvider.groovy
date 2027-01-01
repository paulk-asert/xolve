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
import org.apache.arrow.vector.types.pojo.Field
import xolve.ops.Scan

import java.nio.file.Path

/**
 * Another reader and writer of Parquet than Xolve's own, found on the class path (a {@code META-INF/services} entry):
 * Hardwood's, in xolve-hardwood. {@link ParquetFormat} says when one is used. Each method answers null for what the
 * provider doesn't do (a column's type, an option, a store), and Xolve's own scan or writer does it then.
 */
@CompileStatic
interface ParquetProvider {
    /** what {@code -Dxolve.parquet=} names it by */
    String getName()

    /** as {@link ScanFormat#open}, or null */
    Scan scan(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize, Map<Path, List<Integer>> units)

    /** as {@link WriteFormat#create}, or null */
    WriteFormat.BatchWriter writer(Path file, Map<String, Field> fields, Map<String, Object> options)
}
