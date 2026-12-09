package org.apache.xolve.io

import groovy.transform.CompileStatic
import org.apache.arrow.vector.types.pojo.Field
import org.apache.xolve.memory.DeviceBatch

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
}
