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
import groovy.transform.TupleConstructor

import java.nio.charset.StandardCharsets

/**
 * How a whole number, a decimal or a DATE is written as a string, as SQL's CAST has it: {@code -42},
 * {@code 12.50}, {@code 2026-01-31}. A decimal comes as whole units of 10^-scale, a DATE as its day count.
 */
@CompileStatic
@TupleConstructor
class NumberText {
    boolean date
    /** the units are of 10^-scale, and this many places are written */
    int scale, places
    /** the most characters there is room for: a longer one is NULL rather than cut short, which would be another number */
    int most

    /** the text, or null if there isn't room for it */
    String of(long v) {
        String s = date ? java.time.LocalDate.ofEpochDay(v).toString() : scale == 0 && places == 0 ? Long.toString(v) : BigDecimal.valueOf(v, scale).setScale(places).toPlainString()
        s.length() > most ? null : s
    }

    byte[] bytes(long v) { of(v)?.getBytes(StandardCharsets.US_ASCII) }
}
