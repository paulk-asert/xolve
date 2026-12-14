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
package xolve.io

import groovy.transform.CompileStatic
import org.apache.parquet.column.ColumnReader
import org.apache.parquet.io.api.Binary

import java.nio.ByteBuffer

/** How a Parquet column that Xolve computes with as 64-bit whole numbers keeps them, when it isn't as those. */
@CompileStatic
interface Units {
    /** bytes per value in a PLAIN page; 0 when each value has a length of its own */
    int getWidth()

    /** the value at a position of a PLAIN page (a little-endian buffer) */
    long at(ByteBuffer page, int pos)

    long of(Binary b)

    /** the value a ColumnReader is at */
    long read(ColumnReader r)
}
