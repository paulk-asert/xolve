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
package xolve.orc

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import xolve.Query
import xolve.io.ScanFormat
import xolve.ops.Scan

import java.nio.file.Path

/**
 * ORC for Xolve's queries: {@code OrcFormat.query('/data/sales')} is {@code Query.parquet} for ORC
 * files, and everything built on Query (fused kernels, partitions by stripe, DataFusion tables)
 * works over it. The units are stripes. {@code query.write(dir, format: OrcFormat.INSTANCE)} writes ORC.
 */
@CompileStatic
class OrcFormat implements ScanFormat, xolve.io.WriteFormat {
    static final OrcFormat INSTANCE = new OrcFormat()

    static Query query(Object... paths) { Query.files(INSTANCE, paths) }

    String getName() { 'orc' }

    String getExtension() { '.orc' }

    Scan open(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize, Map<Path, List<Integer>> units) {
        new OrcScan(files, columns, allocator, batchSize, units)
    }

    long[] unitBytes(Path file) { OrcScan.stripeBytes(file) }

    xolve.io.WriteFormat.BatchWriter create(Path file, Map<String, org.apache.arrow.vector.types.pojo.Field> fields, Map<String, Object> options) {
        new OrcBatchWriter(file, fields, options)
    }

    private Object readResolve() { INSTANCE }
}
