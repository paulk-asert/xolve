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
 * Functions of numbers only the JVM has, or has exactly: a kernel that calls one runs on the CPU, as with
 * {@link Rounding}. Each has a float form, worked out in double, and a double one.
 */
@CompileStatic
class HostMath {
    private static final double WHOLE = 4503599627370496d          // 2^52: doubles from here on are whole numbers
    private static final int MOST = 22                             // 10^22 is the last power of ten a double holds exactly

    static float trunc(float x, float d) {
        int places = (int) d
        double a = Math.abs((double) x)
        if (places < 0 || !(a < WHOLE)) return (float) trunc((double) x, (double) d)
        if (places > MOST || a * Rounding.POWERS[places] >= WHOLE) return signed(x, new BigDecimal(Float.toString((float) a)).setScale(places, RoundingMode.DOWN).floatValue())
        double f = Rounding.POWERS[places], k = Math.floor(a * f)
        float b = (float) a
        if ((float) ((k + 1d) / f) <= b) k += 1d else if ((float) (k / f) > b) k -= 1d
        signed(x, (float) (k / f))
    }

    /**
     * SQL's TRUNC(x, d): towards zero, to d decimal places (below 0: to tens, hundreds). It goes by the number as
     * it is written (the shortest decimal that is this float or double), unlike ROUND: 0.29 is stored as a little less,
     * and cutting that to 0.28 would lose a cent, and another each time it is truncated again. To tens and more, it is the
     * whole number that is stored.
     */
    static double trunc(double x, double d) {
        if (Double.isNaN(x) || Double.isInfinite(x)) return x
        int places = (int) d
        double a = Math.abs(x)
        if (places >= 0 && a >= WHOLE) return x
        if (Math.abs(places) > MOST || a >= WHOLE) return signed(x, decimal(a, places))
        double f = Rounding.POWERS[Math.abs(places)]
        if (places < 0) return signed(x, a - a % f)                // both exact
        if (a * f >= WHOLE) return signed(x, decimal(a, places))
        // a * f is rounded, so the place below could be the one above or below it: k / f is the double nearest that decimal
        double k = Math.floor(a * f)
        if ((k + 1d) / f <= a) k += 1d else if (k / f > a) k -= 1d
        signed(x, k / f)
    }

    private static double decimal(double a, int places) { (places < 0 ? new BigDecimal(a) : BigDecimal.valueOf(a)).setScale(places, RoundingMode.DOWN).doubleValue() }

    /** never -0.0 */
    private static double signed(double x, double r) { x < 0d ? 0d - r : r }

    private static float signed(float x, float r) { (float) (x < 0f ? 0f - r : r) }

    /** what is left of x after whole ys, with x's sign, as the SQL standard has it: exact. Of 0: NaN */
    static double mod(double x, double y) { x % y + 0d }

    static float mod(float x, float y) { (float) mod((double) x, (double) y) }

    /** of whole numbers, exactly: 0 where y is, which the caller makes NULL (WholeNumbers.mod) */
    static long mod(long x, long y) { y == 0L ? 0L : x % y }

    /** towards zero, as SQL divides integers: 0 where y is, which the caller makes NULL (WholeNumbers.quotient) */
    static long quotient(long x, long y) { y == 0L ? 0L : (long) x.intdiv(y) }

    /** to tens, hundreds (d below 0), towards zero */
    static long trunc(long x, long d) {
        long g = unit(d)
        g == 0L ? 0L : x - x % g
    }

    /** 10 to the power -d, or 0 if that is past 64 bits */
    static long unit(long d) {
        if (d < -18L) return 0L
        long g = 1L
        for (long i = d; i < 0L; i++) g *= 10L
        g
    }

    static double log10(double x) { Math.log10(x) }

    static float log10(float x) { (float) Math.log10(x) }

    /** the logarithm of x to a base; a whole one exactly, where dividing two logarithms can come out a little off (1000 to base 10 as 2.9999999999999996) */
    static double log(double base, double x) {
        double r = Math.log(x) / Math.log(base), whole = Math.rint(r)
        r != whole && Math.abs(r - whole) < 1e-9 && Math.pow(base, whole) == x ? whole : r
    }

    static float log(float base, float x) { (float) log((double) base, (double) x) }

    static double atan2(double y, double x) { Math.atan2(y, x) }

    static float atan2(float y, float x) { (float) Math.atan2(y, x) }
}
