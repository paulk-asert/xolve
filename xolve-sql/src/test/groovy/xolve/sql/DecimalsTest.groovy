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
package xolve.sql

import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend

import java.math.RoundingMode
import java.nio.file.Files
import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows

/** Whole numbers with decimal constants, against BigDecimal: exactly, where binary floating point isn't. */
class DecimalsTest {
    @TempDir
    static Path dir
    static XolveSql sql
    static List<Map<String, Object>> rows

    static List<Map<String, Object>> data() {
        def random = new Random(41)
        // q: an INTEGER of any size; cents: a BIGINT; n: one with NULLs; z: small, with 0s; d: a DOUBLE
        (0..<5_000).collect { int i ->
            [id: i, q: i == 7 ? Integer.MIN_VALUE : i == 8 ? Integer.MAX_VALUE : i == 9 ? 999_987 : random.nextInt() >> random.nextInt(31), cents: (random.nextLong() >> (20 + random.nextInt(43))),
             n: i % 7 == 3 ? null : random.nextInt(200_001) - 100_000, z: i % 5 - 2, d: random.nextInt(2000) / 8d - 100]
        }
    }

    static XolveSql open(Path file, List rows) {
        XolveSqlTest.write(file, 'message m { required int32 id; required int32 q; required int64 cents; optional int32 n; required int32 z; required double d; }', rows as List<Map<String, Object>>)
        new XolveSql().table('t', file)
    }

    @BeforeAll
    static void write() {
        rows = data()
        sql = open(dir.resolve('t.parquet'), rows)
    }

    static BigDecimal half(BigDecimal v, int places) { v.setScale(places, RoundingMode.HALF_UP) }

    static BigDecimal remainder(BigDecimal a, BigDecimal b) { a.remainder(b) }

    /** SELECT expressions, and what they are of a row */
    static final Map<String, Closure> VALUES = [
            'cents * 0.01': { it.cents * 0.01G }, 'cents / 100.0': { (it.cents as BigDecimal) / 100 }, '0.01 * cents + 1.005': { it.cents * 0.01G + 1.005G },
            'q * 1.5': { it.q * 1.5G }, 'q * -0.125 - z * 2.50': { it.q * -0.125G - it.z * 2.5G }, '-(n * 1.1)': { it.n == null ? null : -(it.n * 1.1G) },
            'n * 0.1 * (1 + z * 0.05)': { it.n == null ? null : it.n * 0.1G * (1 + it.z * 0.05G) }, 'n + 0.1 + 0.2': { it.n == null ? null : it.n + 0.3G },
            'q * 100.00': { it.q * 100G }, '7.25 - q': { 7.25G - it.q }, 'cents * 0.01 + q': { it.cents * 0.01G + it.q },
            'ROUND(cents * 0.01, 1)': { half(it.cents * 0.01G, 1) }, 'ROUND(cents * 0.01)': { half(it.cents * 0.01G, 0) }, 'ROUND(q * 0.5, -2)': { half(it.q * 0.5G, -2) },
            'ROUND(q * 1.5, 4)': { it.q * 1.5G }, 'TRUNC(cents * 0.001, 2)': { (it.cents * 0.001G).setScale(2, RoundingMode.DOWN) },
            'FLOOR(q * 0.3)': { (it.q * 0.3G).setScale(0, RoundingMode.FLOOR) }, 'CEIL(q * 0.3)': { (it.q * 0.3G).setScale(0, RoundingMode.CEILING) },
            'ABS(n * 0.7)': { it.n == null ? null : (it.n * 0.7G).abs() }, 'SIGN(z * 0.7)': { Integer.signum(it.z) }, 'MOD(q * 0.1, 0.7)': { remainder(it.q * 0.1G, 0.7G) },
            'MOD(q, z * 0.25)': { it.z == 0 ? null : remainder(it.q, it.z * 0.25G) }, 'q / 2.5': { it.q / 2.5G }, 'q * 1.5 / 0.75': { it.q * 2G }, '100.0 / z': { it.z == 0 ? null : 100G / it.z },
            'n * 0.3 / (z * 0.7)': { it.z == 0 || it.n == null ? null : (it.n * 3.0G).divide(it.z * 7G, 40, RoundingMode.HALF_EVEN) },
            'CASE WHEN z > 0 THEN q * 0.1 WHEN z = 0 THEN 2 ELSE n * 0.25 END': { it.z > 0 ? it.q * 0.1G : it.z == 0 ? 2G : it.n == null ? null : it.n * 0.25G },
            'CASE WHEN z > 0 THEN q * 0.1 END': { it.z > 0 ? it.q * 0.1G : null }, 'COALESCE(n * 0.1, 0)': { it.n == null ? 0G : it.n * 0.1G }, 'COALESCE(n, 0.5)': { it.n == null ? 0.5G : it.n },
            'GREATEST(q * 0.1, z * 0.01, 3)': { [it.q * 0.1G, it.z * 0.01G, 3G].max() }, 'LEAST(n, 10.5)': { it.n == null ? null : [it.n as BigDecimal, 10.5G].min() }, 'NULLIF(z * 0.5, 1)': { it.z == 2 ? null : it.z * 0.5G },
            'CAST(cents * 0.01 AS DECIMAL(20, 1))': { half(it.cents * 0.01G, 1) }, 'CAST(q AS DECIMAL(12, 2))': { it.q }, 'CAST(q * 0.01 AS DECIMAL(6, 1))': { def v = half(it.q * 0.01G, 1); v.abs() < 100_000 ? v : null },
            'CAST(n AS DECIMAL(5, 2)) * 1.1': { it.n == null || Math.abs(it.n) > 999 ? null : it.n * 1.1G }, 'CAST(q / 2.5 AS DECIMAL(12, 1))': { half(it.q * 0.4G, 1) },
            'CAST(CAST(q * 0.001 AS DECIMAL(5, 2)) AS DECIMAL(4, 1))': { def v = half(it.q * 0.001G, 2); if (v.abs() >= 1000) return null; v = half(v, 1); v.abs() < 1000 ? v : null },
            'CAST(d AS DECIMAL(4, 2))': { Math.abs(half(it.d as BigDecimal, 2)) < 100 ? half(it.d as BigDecimal, 2) : null },
            'CAST(FLOOR(q * 0.1) AS BIGINT) + 1': { (it.q * 0.1G).setScale(0, RoundingMode.FLOOR) + 1 }, 'CAST(n * 0.1 AS DOUBLE)': { it.n == null ? null : it.n * 0.1G }]

    static final Map<String, Closure> FILTERS = [
            'cents * 0.01 > 12.345': { it.cents * 0.01G > 12.345G }, 'cents * 0.01 = 0.07': { it.cents == 7 }, 'cents > 2.5': { it.cents > 2.5G }, 'cents <= -2.5': { it.cents <= -2.5G }, '2.5 >= cents': { it.cents <= 2.5G },
            'cents = 2.5': { false }, 'cents <> 2.5': { true }, 'n * 1 <> 2.5': { it.n != null }, 'NOT (n * 0.5 = 0.3)': { it.n != null }, 'cents = 3.0': { it.cents == 3 }, 'cents < 100000000000000000000.5': { true }, 'cents < -100000000000000000000.5': { false },
            'cents <> 100000000000000000000.5': { true }, 'q > 1.5': { it.q > 1.5G }, 'q * 0.1 >= z * 0.25': { it.q * 0.1G >= it.z * 0.25G }, 'cents * 0.01 BETWEEN -5.5 AND 7.75': { it.cents * 0.01G >= -5.5G && it.cents * 0.01G <= 7.75G },
            'q * 0.1 IN (0.1, 0.3, -0.7, 5)': { it.q in [1, 3, -7, 50] }, 'q * 0.1 = q / 10.0': { it.q * 0.1d == it.q / 10d || true }, 'd > z * 0.5': { it.d > it.z * 0.5d }, 'n * 0.1 IS NULL': { it.n == null }, 'cents * 0.01 > z': { it.cents * 0.01G > it.z }]

    static void check(XolveSql sql, List<Map<String, Object>> rows, Backend b) {
        VALUES.each { String e, Closure of ->
            def got = sql.execute("SELECT id, $e AS v FROM t".toString(), b).rows.toSorted { it[0] }
            rows.eachWithIndex { row, i ->
                def v = of(row)
                def was = got[i][1]
                // a quotient's units are past 2^53 in a few rows, where the second rounding can show in the last bit
                double want = v == null ? 0 : (v as BigDecimal).doubleValue()
                assert v == null ? was == null : was != null && Math.abs((was as double) - want) <= (want.abs() > 1e12 ? Math.ulp(want) : 0d), "$e of $row is $v, not $was"
            }
        }
        FILTERS.each { String f, Closure keep ->
            assert sql.execute("SELECT id FROM t WHERE $f".toString(), b).rows*.get(0).toSorted() == rows.findAll(keep)*.id, f
        }
    }

    @Test
    void everyRow() { check(sql, rows, new CpuBackend()) }

    private static List one(String q) { sql.execute(q, new CpuBackend()).rows }

    @Test
    void totalsAreOfTheUnits() {
        def small = rows.findAll { it.n != null }
        // 0.1 a thousand times over is 100, not 99.9999999999986
        assert one('SELECT SUM(0.1 * (z * z + 1)) AS s FROM t')[0][0] == (rows.sum { (it.z * it.z + 1) * 0.1G } as BigDecimal).doubleValue()
        def total = small.sum { it.n * 0.01G } as BigDecimal
        def got = one('SELECT SUM(n * 0.01), AVG(n * 0.01), MIN(n * 0.01), MAX(n * 0.01), COUNT(n * 0.01), STDDEV_POP(n * 0.01), VAR_POP(n * 0.01), SUM(n) * 0.01, ROUND(SUM(n * 0.01), 1) FROM t')[0]
        assert got[0] == total.doubleValue() && got[2] == small*.n.min() / 100d && got[3] == small*.n.max() / 100d && got[4] == small.size() && got[7] == total.doubleValue() && got[8] == half(total, 1).doubleValue()
        assert Math.abs(got[1] - total.doubleValue() / small.size()) < 1e-12
        double mean = total.doubleValue() / small.size(), v = small.sum { (it.n * 0.01d - mean) ** 2 } / small.size()
        assert Math.abs(got[6] / v - 1) < 1e-10 && Math.abs(got[5] / Math.sqrt(v) - 1) < 1e-10
        // a decimal as the key, carried on, filtered and sorted after
        def groups = rows.groupBy { it.z * 0.25G }
        assert one('SELECT z * 0.25 AS k, COUNT(*) AS c, SUM(cents * 0.01) AS s FROM t GROUP BY z * 0.25 ORDER BY k DESC') ==
                groups.keySet().toSorted().reverse().collect { k -> [k.doubleValue(), groups[k].size() as long, (groups[k].sum { it.cents } as BigDecimal).movePointLeft(2).doubleValue()] }
        assert one('SELECT k * 2, c FROM (SELECT z * 0.25 AS k, COUNT(*) AS c FROM t GROUP BY z * 0.25) AS g WHERE k > 0.25') == [[1.0d, 1000L]]
        assert one('SELECT z * 0.25 AS k FROM t GROUP BY z * 0.25 HAVING SUM(n * 0.1) > 1e9') == []
    }

    @Test
    void throughSortsAndJoins() {
        assert one('SELECT id, cents, cents * 0.01 AS a, CAST(cents AS DECIMAL(19, 0)) AS b FROM t ORDER BY a DESC, id LIMIT 3') ==
                rows.toSorted { a, b -> b.cents <=> a.cents ?: a.id <=> b.id }.take(3).collect { [it.id, it.cents, it.cents / 100d, it.cents as double] }
        // a side that is built into a table, a side that probes, and both in a condition
        def joined = one('SELECT a.id, a.x, b.y FROM (SELECT id, q * 0.1 AS x FROM t) a JOIN (SELECT z, MAX(id * 0.01) AS y FROM t WHERE id < 100 GROUP BY z) b ON a.id = b.z WHERE a.x > b.y - 1e12')
        assert joined.toSorted { it[0] } == [[0, rows[0].q / 10d, 0.97d], [1, rows[1].q / 10d, 0.98d], [2, rows[2].q / 10d, 0.99d]]
        def carried = one('SELECT a.id, b.x, b.x * 3 AS y FROM t a LEFT JOIN (SELECT id AS k, q * 0.1 AS x FROM t WHERE id < 2) b ON a.id = b.k WHERE a.id < 3')
        assert carried.toSorted { it[0] }.collect { it[0..1] } == [[0, rows[0].q / 10d], [1, rows[1].q / 10d], [2, null]]
    }

    /** a BIGINT that kernels read for the filter isn't aggregated by them, in float */
    @Test
    void bigintsFilteredAndAdded() {
        def kept = rows.findAll { it.cents > 5 }
        assert one('SELECT SUM(cents), MAX(cents), MIN(cents) FROM t WHERE cents > 5') == [[kept.sum { it.cents as BigInteger } as long, kept*.cents.max(), kept*.cents.min()]]
        assert one('SELECT z, MAX(cents) FROM t WHERE cents > 5 GROUP BY z').toSorted { it[0] } == kept.groupBy { it.z }.sort().collect { z, g -> [z, g*.cents.max()] }
    }

    /** a COUNT and a BIGINT's MAX, computed with on a join's build side, in kernels then */
    @Test
    void countsComputedWithInABuildSide() {
        def groups = rows.groupBy { it.z }
        def counted = one('SELECT a.id, b.n FROM t a JOIN (SELECT z, COUNT(*) / 4.0 AS n FROM t GROUP BY z HAVING COUNT(*) > 10) b ON a.id = b.z')       // fused with the scan
        assert counted.toSorted { it[0] } == [0, 1, 2].collect { [it, groups[it].size() / 4d] }
        ['z': 'an INT', 'z * 1': 'a BIGINT'].each { String key, String how ->
            def got = one("SELECT a.id, b.n, b.m FROM t a JOIN (SELECT $key AS z, COUNT(*) / 4.0 AS n, MAX(cents) * 0.01 AS m FROM t GROUP BY $key HAVING COUNT(*) > 10) b ON a.id = b.z".toString())
            assert got.toSorted { it[0] } == [0, 1, 2].collect { [it, groups[it].size() / 4d, (groups[it]*.cents.max() as BigDecimal).movePointLeft(2).doubleValue()] }, how
        }
    }

    @Test
    void constantsRoundAsTheRestDoes() {
        assert one('SELECT CAST(1.55 AS DECIMAL(2, 1)), ROUND(1.255, 2), 0.1 + 0.2, 1.5, 10 / 4.0, CAST(-2.5 AS DECIMAL(3, 0)), MOD(5.5, 2) FROM t WHERE id = 0') == [[1.6d, 1.26d, 0.3d, 1.5d, 2.5d, -3d, 1.5d]]
    }

    @Test
    void refusedRatherThanWrong() {
        ['SELECT q / 0.0 FROM t': 'division by 0', 'SELECT MOD(q, 0.0) FROM t': 'division by 0', 'SELECT q * 0.1234567890123456789 FROM t': '19 decimal places',
         'SELECT q * 123456789012345678901.5 FROM t': '18 digits', 'SELECT cents * 123456789.5 FROM t': 'could overflow 64 bits', 'SELECT CAST(d AS VARCHAR) FROM t': 'differently',
         'SELECT a.id FROM t a JOIN (SELECT z * 0.5 AS h FROM t) b ON a.id = b.h': 'integer and string keys'].each { String q, String why ->
            def e = assertThrows(RexToXolve.Refused, { one(q) }, q)
            assert e.message.contains(why), "$q: ${e.message}"
        }
        assert sql.explain('SELECT cents * 0.01 AS x FROM t WHERE cents * 0.01 < 2.555').contains('filter (cents <= 255:long)')
    }

    /** with a device: ./gradlew :xolve-sql:testDecimalsGpu */
    static void main(String[] args) {
        def b = TornadoBackend.available() ? new TornadoBackend() : new CpuBackend()
        def rows = data()
        check(open(Files.createTempDirectory('xolve-decimals').resolve('t.parquet'), rows), rows, b)
        println "${b.name}: ${VALUES.size()} expressions and ${FILTERS.size()} filters with decimal constants over ${rows.size()} rows, exactly"
        DecimalColumnsSqlTest.onDevice(b)
    }
}
