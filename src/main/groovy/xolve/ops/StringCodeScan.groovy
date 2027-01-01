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
package xolve.ops

import groovy.transform.CompileStatic

/**
 * A scan that can give, beside a string column's strings, a scan-wide code for each distinct one (StringCodes, in the
 * batch's {@code stringCodes}): a predicate is then tested once a string, and a group-by looks up an array.
 */
@CompileStatic
interface StringCodeScan {
    /** the string columns to give codes for: added to before the first batch */
    Set<String> getCodedColumns()
}
