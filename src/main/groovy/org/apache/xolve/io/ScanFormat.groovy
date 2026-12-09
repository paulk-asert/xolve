package org.apache.xolve.io

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.xolve.ops.Scan

import java.nio.file.Path

/**
 * A file format Xolve scans: Parquet (core), ORC (xolve-orc). Files split into units (Parquet's row
 * groups, ORC's stripes) that partitions share out; a scan can read some units of each file.
 */
@CompileStatic
interface ScanFormat extends Serializable {
    String getName()

    /** the extension of the format's files in a directory, ".parquet" */
    String getExtension()

    /**
     * a scan of these files: only these columns (null: all), in batches of batchSize rows, and
     * only the units listed per file (null, or a file missing from the map: all of it)
     */
    Scan open(List<Path> files, List<String> columns, BufferAllocator allocator, int batchSize, Map<Path, List<Integer>> units)

    /** the size of each unit of a file (uncompressed bytes), from its metadata */
    long[] unitBytes(Path file)
}
