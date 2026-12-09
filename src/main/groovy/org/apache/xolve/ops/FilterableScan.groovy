package org.apache.xolve.ops

import groovy.transform.CompileStatic
import org.apache.xolve.expr.Expr

/**
 * A scan that can use a query's filter to skip data its file statistics rule out (ORC's stripes and
 * row groups, say). A hint only: the query still applies the filter to every row the scan returns,
 * so the scan may return more rows than match, never fewer.
 */
@CompileStatic
interface FilterableScan {
    void pushFilter(Expr filter)
}
