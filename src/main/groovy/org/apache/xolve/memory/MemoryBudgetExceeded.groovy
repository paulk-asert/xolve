package org.apache.xolve.memory

import groovy.transform.CompileStatic

/** A query asked for more memory than its budget ({@link MemoryBudget}); the message says who and where it went. */
@CompileStatic
class MemoryBudgetExceeded extends RuntimeException {
    final long budget
    /** what was asked for when it failed (0 when a join table was refused) */
    final long requested
    /** the operator (or join table) that asked */
    final String operator

    MemoryBudgetExceeded(String message, long budget, long requested, String operator, Throwable cause = null) {
        super(message, cause)
        this.budget = budget
        this.requested = requested
        this.operator = operator
    }
}
