/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package xolve.memory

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
