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
import xolve.exec.CpuBackend

import java.math.RoundingMode
import java.nio.file.Path
import java.time.LocalDate

import static org.junit.jupiter.api.Assertions.assertThrows

/** Casts to whole numbers and to strings, against BigDecimal and java.time. */
class CastsTest {
    @TempDir
    static Path dir
    static XolveSql sql
    static List<Map<String, Object>> rows

    @BeforeAll
    static void write() {
        def random = new Random(47)
        def odd = [0.5d, -0.5d, 1.5d, 2.5d, -2.5d, 0.49999999999999994d, 2147483647.4d, 2147483647.5d, -2147483648.4d, -2147483648.5d, Double.NaN, Double.POSITIVE_INFINITY, -1e300d, 9.2233720368547758E18d, -9.2233720368547758E18d, 32767.5d, -0.0d]
        rows = (0..<3_000).collect { int i ->
            [id: i, n: i % 7 == 3 ? null : random.nextInt() >> random.nextInt(31), big: i == 1 ? Long.MIN_VALUE : i == 2 ? Long.MAX_VALUE : random.nextLong() >> random.nextInt(63),
             small: random.nextInt(20_000_001) - 10_000_000, d: i < odd.size() ? odd[i] : (random.nextInt() >> random.nextInt(31)) / 8d, f: (float) ((random.nextInt(2_000_000) - 1_000_000) / 4f), dy: random.nextInt(40_000) - 10_000,
             g: i % 5, s: i % 9 == 4 ? null : ['a', 'b-c', ''][i % 3]]
        }
        XolveSqlTest.write(dir.resolve('c.parquet'), 'message c { required int32 id; optional int32 n; required int64 big; required int32 small; required double d; required float f; required int32 dy (DATE); required int32 g; optional binary s (UTF8); }', rows)
        sql = new XolveSql().table('c', dir.resolve('c.parquet'))
    }

    private static List one(String q) { sql.execute(q, new CpuBackend()).rows }

    private static void same(Map<String, Closure> of) {
        of.each { String e, Closure f ->
            def got = one("SELECT id, $e AS v FROM c".toString()).toSorted { it[0] }
            rows.eachWithIndex { row, i -> def v = f(row); assert got[i][1] == v, "$e of $row is $v, not ${got[i][1]}" }
        }
    }

    /** rounded, a half away from zero, or null out of a range */
    static BigInteger nearest(Number v, BigInteger most) {
        if (v == null || v instanceof Double && (((Double) v).isNaN() || ((Double) v).isInfinite())) return null
        def b = (v instanceof BigDecimal ? v : v instanceof Double || v instanceof Float ? new BigDecimal(v.doubleValue()) : new BigDecimal(v.toString())).setScale(0, RoundingMode.HALF_UP).toBigInteger()
        b <= most && b >= -most - 1 ? b : null
    }

    static Integer asInt(Number v) { nearest(v, 2147483647G)?.intValue() }

    static Long asLong(Number v) { nearest(v, BigInteger.valueOf(Long.MAX_VALUE))?.longValue() }

    @Test
    void toWholeNumbers() {
        same(['CAST(d AS INTEGER)': { asInt(it.d) }, 'CAST(d AS BIGINT)': { asLong(it.d) }, 'CAST(f AS INTEGER)': { asInt(it.f) }, 'CAST(d AS SMALLINT)': { nearest(it.d, 32767G)?.intValue() }, 'CAST(n AS TINYINT)': { nearest(it.n, 127G)?.intValue() },
              'CAST(n AS SMALLINT)': { nearest(it.n, 32767G)?.intValue() }, 'CAST(big AS INTEGER)': { asInt(it.big) }, 'CAST(n AS BIGINT)': { it.n as Long }, 'CAST(small * 0.01 AS INTEGER)': { asInt(it.small * 0.01G) }, 'CAST(n * 12.5 AS INTEGER)': { it.n == null ? null : asInt(it.n * 12.5G) },
              'CAST(small * 0.125 AS BIGINT)': { asLong(it.small * 0.125G) }, 'CAST(small / 4.0 AS INTEGER)': { asInt(it.small / 4G) }, 'CAST(f AS INTEGER) * 2 + 1': { asInt(it.f) * 2 + 1 }, 'MOD(CAST(d AS INTEGER), 10)': { asInt(it.d) == null ? null : asInt(it.d) % 10 }])
        assert one('SELECT SUM(CAST(f AS INTEGER)) FROM c') == [[rows.sum { asInt(it.f) as long }]]
        assert one('SELECT COUNT(*) FROM c WHERE CAST(f AS INTEGER) = 12 OR CAST(f AS INTEGER) BETWEEN 100 AND 5000') == [[rows.count { asInt(it.f) == 12 || asInt(it.f) in 100..5000 } as long]]
        assert one('SELECT CAST(2.5 AS INTEGER), CAST(-2.5 AS INTEGER), CAST(CAST(1.5 AS DOUBLE) AS BIGINT) FROM c WHERE id = 0') == [[3, -3, 2L]]
        assert one('SELECT CAST(f / 1000 AS INTEGER) AS k, COUNT(*) AS n FROM c GROUP BY CAST(f / 1000 AS INTEGER)').collectEntries { it } == rows.groupBy { asInt((float) (it.f / 1000f)) }.collectEntries { k, v -> [k, v.size() as long] }
    }

    @Test
    void toStrings() {
        def plain = { BigDecimal v, int places -> v?.setScale(places)?.toPlainString() }
        same(['CAST(n AS VARCHAR)': { it.n?.toString() }, 'CAST(big AS VARCHAR(20))': { it.big.toString() }, 'CAST(dy AS VARCHAR)': { LocalDate.ofEpochDay(it.dy).toString() }, 'CAST(EXTRACT(YEAR FROM dy) AS VARCHAR(4))': { LocalDate.ofEpochDay(it.dy).year.toString() },
              'CAST(small * 0.01 AS VARCHAR)': { plain(it.small * 0.01G, 2) }, 'CAST(small * 1.50 AS VARCHAR)': { plain(it.small * 1.5G, 2) }, 'CAST(CAST(f AS DECIMAL(10, 1)) AS VARCHAR)': { plain(new BigDecimal(it.f).setScale(1, RoundingMode.HALF_UP), 1) },
              'CAST(n AS VARCHAR(3))': { it.n == null || it.n.toString().length() > 3 ? null : it.n.toString() }, 'CAST(CAST(d AS INTEGER) AS VARCHAR)': { asInt(it.d)?.toString() }, 'CAST(CAST(g AS DECIMAL(4, 2)) AS VARCHAR)': { "${it.g}.00".toString() },
              "'#' || CAST(id + 1 AS VARCHAR) || '/' || s": { it.s == null ? null : "#${it.id + 1}/${it.s}".toString() }, "LENGTH(CAST(n AS VARCHAR))": { it.n?.toString()?.length() }, "CAST(LENGTH(s) AS VARCHAR) || s": { it.s == null ? null : it.s.length() + it.s },
              "CASE WHEN CAST(n AS VARCHAR) LIKE '%7' THEN 1 ELSE 0 END": { it.n?.toString()?.endsWith('7') ? 1 : 0 }, "CAST(DATE '2026-01-31' AS VARCHAR) || s": { it.s == null ? null : '2026-01-31' + it.s }, 'CAST(1.50 AS VARCHAR) || s': { it.s == null ? null : '1.50' + it.s }])
        assert one("SELECT id FROM c WHERE CAST(dy AS VARCHAR) LIKE '1999-12-%'")*.get(0).toSorted() == rows.findAll { LocalDate.ofEpochDay(it.dy).toString().startsWith('1999-12-') }*.id
        assert one('SELECT CAST(EXTRACT(YEAR FROM dy) AS VARCHAR) AS y, COUNT(*) AS n FROM c GROUP BY CAST(EXTRACT(YEAR FROM dy) AS VARCHAR)').collectEntries { it } == rows.groupBy { LocalDate.ofEpochDay(it.dy).year.toString() }.collectEntries { k, v -> [k, v.size() as long] }
    }

    /** over the groups, where the rows are on the host */
    @Test
    void afterAGroupBy() {
        def groups = rows.groupBy { it.g }
        assert one("SELECT 'g' || CAST(g AS VARCHAR) AS k, CAST(COUNT(*) AS VARCHAR) AS n, CAST(SUM(small * 0.01) AS DECIMAL(12, 1)) AS t, CAST(CAST(AVG(d) AS DECIMAL(12, 2)) AS VARCHAR) AS a FROM c WHERE id > 20 GROUP BY g ORDER BY g DESC") ==
                [4, 3, 2, 1, 0].collect { g ->
                    def of = groups[g].findAll { it.id > 20 }
                    ["g$g".toString(), of.size().toString(), (of.sum { it.small } as BigDecimal).movePointLeft(2).setScale(1, RoundingMode.HALF_UP).doubleValue(), ((of.sum { new BigDecimal(it.d) } as BigDecimal) / of.size()).setScale(2, RoundingMode.HALF_UP).toPlainString()]
                }
        assert one("SELECT s, UPPER(s) || '!' AS u, CAST(MAX(dy) AS VARCHAR) AS d, POSITION('-' IN s) AS p FROM c GROUP BY s HAVING UPPER(s) LIKE 'B%' AND CAST(COUNT(*) AS VARCHAR) <> '1'") == [['b-c', 'B-C!', LocalDate.ofEpochDay(rows.findAll { it.s == 'b-c' }*.dy.max()).toString(), 2]]
        assert one('SELECT s, REPLACE(s, \'-\', \'+\') AS r FROM c GROUP BY s ORDER BY r').size() == 4
        assert one("SELECT a.id, b.k FROM c a JOIN (SELECT g, CAST(COUNT(*) AS VARCHAR) AS k FROM c GROUP BY g) b ON a.id = b.g").toSorted { it[0] } == (0..4).collect { [it, '600'] }
    }

    @Test
    void refusedWithTheReason() {
        ['CAST(d AS VARCHAR)': 'a DOUBLE differently', 'CAST(f AS VARCHAR)': 'a REAL differently', 'CAST(ROUND(small * 0.01, 1) AS VARCHAR)': 'zeros it ends in', 'CAST(n AS CHAR(5))': 'padded with spaces', 'CAST(CAST(dy AS TIMESTAMP) AS VARCHAR)': 'zeros after the seconds',
         'CAST(s AS INTEGER)': 'CAST to an integer from string', 'CAST(d > 1 AS VARCHAR)': 'BOOLEAN', 'CAST(CAST(d AS DECIMAL(20, 2)) AS VARCHAR)': 'more digits than a DOUBLE'].each { String e, String why ->
            def refused = assertThrows(RexToXolve.Refused, { sql.plan("SELECT $e AS v FROM c".toString()) }, e)
            assert refused.message.contains(why), "$e: ${refused.message}"
        }
    }
}
