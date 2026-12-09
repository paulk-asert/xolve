package org.apache.xolve.orc

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.xolve.Query
import org.apache.xolve.io.ScanFormat
import org.apache.xolve.ops.Scan

import java.nio.file.Path

/**
 * ORC for Xolve's queries: {@code OrcFormat.query('/data/sales')} is {@code Query.parquet} for ORC
 * files, and everything built on Query (fused kernels, partitions by stripe, DataFusion tables)
 * works over it. The units are stripes.
 */
@CompileStatic
class OrcFormat implements ScanFormat {
    static final OrcFormat INSTANCE = new OrcFormat()

    static Query query(Object... paths) { Query.files(INSTANCE, paths) }

    String getName() { 'orc' }

    String getExtension() { '.orc' }

    Scan open(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize, Map<Path, List<Integer>> units) {
        new OrcScan(files, columns, allocator, batchSize, units)
    }

    long[] unitBytes(Path file) { OrcScan.stripeBytes(file) }

    private Object readResolve() { INSTANCE }
}
