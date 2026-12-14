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
import xolve.expr.Expr

/**
 * A scan that can use a query's filter to skip data its file statistics rule out (ORC's stripes and
 * row groups, say). A hint only: the query still applies the filter to every row the scan returns,
 * so the scan may return more rows than match, never fewer.
 */
@CompileStatic
interface FilterableScan {
    void pushFilter(Expr filter)
}
