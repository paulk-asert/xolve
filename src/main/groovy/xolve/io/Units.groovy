package xolve.io

import groovy.transform.CompileStatic
import org.apache.parquet.column.ColumnReader
import org.apache.parquet.io.api.Binary

import java.nio.ByteBuffer

/** How a Parquet column that Xolve computes with as 64-bit whole numbers keeps them, when it isn't as those. */
@CompileStatic
interface Units {
    /** bytes per value in a PLAIN page; 0 when each value has a length of its own */
    int getWidth()

    /** the value at a position of a PLAIN page (a little-endian buffer) */
    long at(ByteBuffer page, int pos)

    long of(Binary b)

    /** the value a ColumnReader is at */
    long read(ColumnReader r)
}
