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

/** An operator that reads files: Parquet's or ORC's scan, under the same queries. */
@CompileStatic
interface Scan extends Operator {
    /**
     * [min, max] of an INT column over what the scan reads, from the file's statistics (no data
     * read), or null if they are missing: lets a GROUP BY use dense slots (the fused aggregate).
     */
    int[] intRange(String column)
}
