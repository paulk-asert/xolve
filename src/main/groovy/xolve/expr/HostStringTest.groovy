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
package xolve.expr

import groovy.transform.CompileStatic
import org.apache.arrow.vector.VarCharVector
import xolve.io.StringCodes
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn

/**
 * One string predicate's answers for a batch, written to an INT device column as 1 (TRUE), 0
 * (FALSE) or NULL, for a kernel to compare with 1: by the scan's codes where there are any (the
 * predicate is tested once per distinct string, and remembered), else row by row on the bytes.
 * Rows a selection excludes are NULL. Used by StringPredicateOperator, and by engines that stage
 * their own batches (xolve-spark).
 */
@CompileStatic
final class HostStringTest {
    final StringMatcher matcher
    /** by code: 0 unknown, 1 FALSE, 2 TRUE, 3 NULL */
    private byte[] known = new byte[64]
    long byCode, byRow

    HostStringTest(StrPred pred) { matcher = new StringMatcher(pred) }

    /** an Arrow string column, with the scan's codes for it if it has them */
    void fill(VarCharVector v, StringCodes codes, DeviceBatch.Bitmap selection, DeviceColumn out, int n) {
        if (codes != null) {
            int[] c = codes.codes
            for (int r = 0; r < n; r++) {
                if (selection != null && !selection.get(r)) { out.setNull(r); continue }
                int code = c[r]
                if (code < 0) { set(out, r, matcher.test(null)); continue }
                if (code >= known.length) known = Arrays.copyOf(known, Math.max(code + 1, known.length * 2))
                if (known[code] == 0) {
                    Boolean b = matcher.test(codes.values[code])
                    known[code] = (byte) (b == null ? 3 : b ? 2 : 1)
                }
                byte a = known[code]
                if (a == 3) out.setNull(r) else out.setInt(r, a == 2 ? 1 : 0)
            }
            byCode += n
        } else {
            for (int r = 0; r < n; r++) {
                if (selection != null && !selection.get(r)) { out.setNull(r); continue }
                set(out, r, matcher.test(v.isNull(r) ? null : v.get(r)))
            }
            byRow += n
        }
        out.valueCount = n
    }

    /** rows from elsewhere: each row's UTF-8 bytes, or null for NULL */
    void fill(java.util.function.IntFunction<byte[]> rowBytes, DeviceColumn out, int n) {
        for (int r = 0; r < n; r++) set(out, r, matcher.test(rowBytes.apply(r)))
        byRow += n
        out.valueCount = n
    }

    /**
     * Rows of a dictionary that lasts for this batch: {@code codes[r]} is a row's entry (negative for
     * NULL), and an entry is decoded and tested once, however many rows have it.
     */
    void fillCoded(int[] codes, java.util.function.IntFunction<byte[]> entry, DeviceColumn out, int n) {
        Arrays.fill(known, (byte) 0)
        Boolean ofNull = matcher.test(null)
        for (int r = 0; r < n; r++) {
            int code = codes[r]
            if (code < 0) { set(out, r, ofNull); continue }
            if (code >= known.length) known = Arrays.copyOf(known, Math.max(code + 1, known.length * 2))
            byte a = known[code]
            if (a == (byte) 0) {
                Boolean b = matcher.test(entry.apply(r))
                a = (byte) (b == null ? 3 : b ? 2 : 1)
                known[code] = a
            }
            if (a == (byte) 3) out.setNull(r) else out.setInt(r, a == (byte) 2 ? 1 : 0)
        }
        byCode += n
        out.valueCount = n
    }

    private static void set(DeviceColumn dc, int r, Boolean b) {
        if (b == null) dc.setNull(r) else dc.setInt(r, b ? 1 : 0)
    }
}
