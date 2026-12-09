package org.apache.xolve.ops

import groovy.transform.CompileStatic

/** An operator that reads files: Parquet's or ORC's scan, under the same queries. */
@CompileStatic
interface Scan extends Operator {
    /**
     * [min, max] of an INT column over what the scan reads, from the file's statistics (no data
     * read), or null if they are missing: lets a GROUP BY use dense slots (the fused aggregate).
     */
    int[] intRange(String column)
}
