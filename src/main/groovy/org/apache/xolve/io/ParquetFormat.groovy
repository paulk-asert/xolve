package org.apache.xolve.io

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.xolve.ops.ParquetScan
import org.apache.xolve.ops.Scan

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
