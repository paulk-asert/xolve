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

import java.nio.ByteBuffer

/**
 * A scan-wide code for each distinct string of one column: what a group-by on the column can use
 * in place of the strings (an array lookup per row, not a hash of its bytes). Parquet's dictionary
 * pages give each row an id into its column chunk's dictionary; each chunk's dictionary is mapped
 * to these codes once ({@link #remap}: work per dictionary entry, not per row), so codes stay the
 * same across row groups and files. A page written without the dictionary (a writer falls back to
 * PLAIN when the dictionary grows too big) gets its codes a row at a time ({@link #code}).
 * <p>
 * Filled by one decoding thread at a time; {@link #codes} holds the current batch's codes by row,
 * -1 for NULL.
 */
@CompileStatic
final class StringCodes {
    final String column
    /** code -> the string's UTF-8 bytes */
    final List<byte[]> values = []
    private final Map<ByteBuffer, Integer> index = new HashMap<>()
    int[] codes

    StringCodes(String column, int capacity) {
        this.column = column
        this.codes = new int[capacity]
    }

    /** the code for these bytes, a new one if they are new */
    int code(byte[] bytes) {
        def key = ByteBuffer.wrap(bytes)
        Integer c = index.get(key)
        if (c != null) return c
        int n = values.size()
        values << bytes
        index.put(key, n)
        n
    }

    /** the code for {@code len} bytes of a buffer from {@code pos} */
    int code(ByteBuffer buf, int pos, int len) {
        byte[] b = new byte[len]
        buf.get(pos, b, 0, len)
        code(b)
    }

    /** a column chunk's dictionary, id -> code */
    int[] remap(byte[][] dictionary) {
        int[] map = new int[dictionary.length]
        for (int i = 0; i < dictionary.length; i++) map[i] = code(dictionary[i])
        map
    }

    int size() { values.size() }
}
