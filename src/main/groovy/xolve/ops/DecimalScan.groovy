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
 * A scan that can read DECIMAL columns as whole units of 10^-scale, BIGINTs to everything after it. Asked
 * by a query that keeps the scales (Xolve SQL's do), as the units alone are another number.
 */
@CompileStatic
interface DecimalScan {
    /** these columns in units of these scales; one whose files have another scale is refused (asked before anything else) */
    void readUnits(Map<String, Integer> scales)
}
