package xolve.ops

import groovy.transform.CompileStatic

/** A scan that can give kernels its BIGINT columns, which are otherwise read for the host alone, and say how large they get. */
@CompileStatic
interface WholeNumberScan {
    /** these BIGINT columns are computed with: they come in device memory (asked before the first batch) */
    void computeWith(Set<String> bigints)

    /** how far from 0 an INT or BIGINT column's values are at most, by the files' statistics, or null if they don't say */
    Double largest(String column)
}
