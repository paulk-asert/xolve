package org.apache.xolve.ai

import groovy.transform.CompileStatic

/** A semantic filter would call its model more often than the query allows: refused before the call. */
@CompileStatic
class SemanticBudgetExceeded extends RuntimeException {
    SemanticBudgetExceeded(String message) { super(message) }
}
