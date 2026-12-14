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
package xolve

import org.junit.jupiter.api.Test
import xolve.expr.HostMath

import java.math.RoundingMode

/** The functions of numbers that stay on the CPU, against decimal arithmetic where there is an exact answer. */
class HostMathTest {
    static double written(double x, int d) { Double.isInfinite(x) ? x : (d < 0 ? new BigDecimal(x) : new BigDecimal(Double.toString(x))).setScale(d, RoundingMode.DOWN).doubleValue() + 0d }

    static float written(float x, int d) { Float.isInfinite(x) ? x : (float) ((d < 0 ? new BigDecimal((double) x) : new BigDecimal(Float.toString(x))).setScale(d, RoundingMode.DOWN).floatValue() + 0f) }

    @Test
    void truncatesTheNumberAsWritten() {
        assert HostMath.trunc(0.29d, 2d) == 0.29d && HostMath.trunc(-0.295d, 2d) == -0.29d && HostMath.trunc(2.675d, 2d) == 2.67d
        assert HostMath.trunc(99.99999999999999d, -1d) == 90d && HostMath.trunc(-1299d, -2d) == -1200d && HostMath.trunc(1e300d, 3d) == 1e300d
        assert Double.doubleToRawLongBits(HostMath.trunc(-0.2d, 0d)) == 0L && Double.isNaN(HostMath.trunc(Double.NaN, 1d))
        def random = new Random(23)
        300_000.times {
            int d = random.nextInt(16) - 4
            // of every size, and half of them decimals with about d places, or the next number to one
            double x = random.nextBoolean() ? random.nextGaussian() * Math.pow(10, random.nextInt(26) - 8)
                    : Math.nextAfter(new BigDecimal(BigInteger.valueOf(random.nextInt(20_000_000) - 10_000_000), Math.max(0, d + random.nextInt(2))).doubleValue(), random.nextInt(3) * 1e30d - 1e30d)
            double t = HostMath.trunc(x, (double) d)
            assert t == written(x, d), "TRUNC($x, $d)"
            if (Math.abs(x) < 1e15) assert HostMath.trunc(t, (double) d) == t, "TRUNC of TRUNC($x, $d)"
            float f = (float) x
            assert HostMath.trunc(f, (float) d) == written(f, d), "TRUNC($f, $d) of a FLOAT"
        }
    }

    @Test
    void logarithmsOfWholePowersAreWhole() {
        (2..20).each { int base -> (-12..14).each { int n ->
            double x = Math.pow(base, n)
            if (n >= 0 || base in [2, 4, 8, 16]) assert HostMath.log(base, x) == n, "$base, $n"
        } }
        assert Math.abs(HostMath.log(3d, 10d) - 2.0959032742893844d) < 1e-15 && HostMath.log(10d, 1000.0000001d) > 3d
    }

    @Test
    void whatIsLeftHasTheSignOfTheFirst() {
        def random = new Random(29)
        50_000.times {
            double x = random.nextGaussian() * 1e6, y = random.nextGaussian() * 100
            assert HostMath.mod(x, y) == new BigDecimal(x).remainder(new BigDecimal(y)).doubleValue() + 0d, "MOD($x, $y)"
        }
        assert HostMath.mod(-7d, 3d) == -1d && Double.doubleToRawLongBits(HostMath.mod(-4d, 2d)) == 0L && Double.isNaN(HostMath.mod(1d, 0d))
    }
}
