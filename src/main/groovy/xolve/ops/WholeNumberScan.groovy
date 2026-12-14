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

/** A scan that can give kernels its BIGINT columns, which are otherwise read for the host alone, and say how large they get. */
@CompileStatic
interface WholeNumberScan {
    /** these BIGINT columns are computed with: they come in device memory (asked before the first batch) */
    void computeWith(Set<String> bigints)

    /** how far from 0 an INT or BIGINT column's values are at most, by the files' statistics, or null if they don't say */
    Double largest(String column)
}
