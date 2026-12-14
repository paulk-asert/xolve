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

import java.math.RoundingMode

/**
 * SQL's ROUND(x, d): to d decimal places (d below 0: to tens, hundreds), a value exactly halfway going
 * away from zero. It is the value as stored that counts: the DOUBLE written 2.675 is a little less, so it
 * rounds to 2.67. The result is the nearest number of the type to the exact answer.
 * <p>
 * x times 100 is itself rounded in floating point, and can land on a half that x isn't at. The error of
 * that product is worked out exactly (a fused multiply-add), so it can't decide the wrong way.
 */
@CompileStatic
class Rounding {
    static final double[] POWERS = new double[23]          // powers of ten a double holds exactly
    static {
        BigDecimal p = 1
        for (int i = 0; i < POWERS.length; i++) { POWERS[i] = p.doubleValue(); p = p * 10 }
    }
    private static final double WHOLE = 4503599627370496d          // 2^52: doubles from here on are whole numbers

    static float round(float x, float d) { (float) round((double) x, (double) d) }

    static double round(double x, double d) {
        if (Double.isNaN(x) || Double.isInfinite(x)) return x
        int places = (int) d
        double a = Math.abs(x), r
        if (places >= 0) {
            if (a >= WHOLE) return x                               // no decimals to round
            double f = places < POWERS.length ? POWERS[places] : 0d, y = a * f
            if (f == 0d || y >= WHOLE) return exactly(x, places)
            double k = Math.floor(y)
            // how far past a half: y - k is exact, and so is the error of y; the sign of their sum is right
            if (((y - k) - 0.5d) + Math.fma(a, f, -y) >= 0d) k += 1d
            r = k / f
        } else {
            double g = -places < POWERS.length ? POWERS[-places] : 0d
            if (g == 0d || a >= WHOLE) return exactly(x, places)
            double left = a % g                                    // exact
            r = left >= g / 2 ? a - left + g : a - left
        }
        x < 0d ? 0d - r : r                                        // never -0.0
    }

    /** a whole number to tens, hundreds (d below 0), a half going away from zero */
    static long round(long x, long d) {
        long g = HostMath.unit(d)
        if (g == 0L) return 0L
        long left = x % g
        x - left + (Math.abs(left) >= g - Math.abs(left) ? (x < 0L ? -g : g) : 0L)
    }

    private static double exactly(double x, int places) { new BigDecimal(x).setScale(places, RoundingMode.HALF_UP).doubleValue() + 0d }
}
