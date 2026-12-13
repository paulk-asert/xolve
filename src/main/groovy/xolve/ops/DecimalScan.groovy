package xolve.ops

import groovy.transform.CompileStatic

/**
 * A scan that can read DECIMAL columns as whole units of 10^-scale, BIGINTs to everything after it. Asked
 * by a query that keeps the scales (Xolve SQL's do), as the units alone are another number.
 */
@CompileStatic
interface DecimalScan {
    /** these columns in units of these scales; one whose files have another scale is refused (asked before anything else) */
    void readUnits(Map<String, Integer> scales)
}
