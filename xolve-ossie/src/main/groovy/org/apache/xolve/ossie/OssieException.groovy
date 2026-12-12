package org.apache.xolve.ossie

import groovy.transform.CompileStatic

/**
 * A query Ossie's Wide Table Query Interface rejects (its section 8), or one Xolve declines
 * ({@code E_UNSUPPORTED_QUERY}, section 9): never a different answer.
 */
@CompileStatic
class OssieException extends RuntimeException {
    static final String DECLINED = 'E_UNSUPPORTED_QUERY'

    final String code

    OssieException(String code, String message, Throwable cause = null) {
        super("$code: $message".toString(), cause)
        this.code = code
    }

    static OssieException declined(String reason, Throwable cause = null) { new OssieException(DECLINED, reason, cause) }
}
