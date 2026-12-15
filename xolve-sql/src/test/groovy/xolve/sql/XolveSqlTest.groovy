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

import org.apache.calcite.sql.type.SqlTypeName

import org.apache.calcite.jdbc.CalciteConnection
import xolve.exec.CpuBackend
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.sql.DriverManager

/**
 * Every query run twice, by Xolve (through this front end) and by Calcite's own row-at-a-time
 * Enumerable engine over the same Parquet table, and the results compared: integers, strings and
 * booleans exactly, floating point within a small relative error (sums are accumulated in
 * different orders and precisions).
 */
class XolveSqlTest {
    @TempDir
    static Path dir
    static XolveSql engine

    static final List<String> QUERIES = [
        // filters: NULLs, three-valued logic, BETWEEN and IN (Calcite's SEARCH), NOT, IS NULL
        'SELECT id, price, qty FROM sales WHERE qty IS NULL AND price < 5',
        'SELECT id, price FROM sales WHERE NOT (price > 10 OR qty IS NULL) AND region IN (1, 3, 5) AND price BETWEEN 2 AND 3',
        'SELECT id, review, category FROM sales WHERE tax > 0.1 AND price < 2',
        // projections: CASE, functions, casts, IEEE division by zero, DOUBLE from DECIMAL literals, booleans
        'SELECT id, CASE WHEN qty >= 10 THEN price * qty ELSE price END AS v, ABS(tax - 0.1) AS a, FLOOR(price) AS f, CEIL(price / 3) AS c FROM sales WHERE id < 2000',
        'SELECT id, SQRT(price) AS s, POWER(price, 2) AS p, EXP(tax) AS e, LN(price) AS l, price * 1.1 AS m FROM sales WHERE id < 2000',
        'SELECT id, price / (qty - 5) AS r, CAST(region AS DOUBLE) / 3 AS d, qty > price AS b FROM sales WHERE id < 3000',
        // aggregates: fused, unfused, global, NULL-skipping COUNT/AVG/MIN/MAX
        'SELECT region, SUM(price * qty * (1 + tax)) AS s, AVG(price) AS a, COUNT(*) AS n, COUNT(qty) AS nq, MIN(qty) AS lo, MAX(price) AS hi FROM sales WHERE price > 20 GROUP BY region',
        'SELECT COUNT(*) AS n, SUM(qty) AS s, AVG(price * 1.1) AS a FROM sales',
        'SELECT COUNT(*) AS n, SUM(price * qty) AS s, MIN(tax) AS lo, MAX(price) AS hi, AVG(qty) AS a FROM sales WHERE price > 20',
        'SELECT COUNT(*) AS n, COUNT(qty) AS nq, SUM(price) AS s, MAX(qty) AS hi FROM sales WHERE price > 1000000',
        'SELECT region, AVG(region) AS ai FROM sales GROUP BY region',
        // after the aggregate: HAVING, expressions over aggregates, ORDER BY, LIMIT
        'SELECT region, SUM(price * qty) / COUNT(*) AS avg_sale FROM sales GROUP BY region HAVING COUNT(*) > 100 ORDER BY avg_sale DESC LIMIT 3',
        'SELECT id, category, price * qty AS revenue FROM sales WHERE qty > 15 ORDER BY revenue DESC, id LIMIT 7',
        // joins: a dimension (regions 0..6, one with a NULL weight; sales also have region 7), fused into the aggregate
        'SELECT s.region, SUM(s.price * r.weight) AS w, COUNT(*) AS n FROM sales s JOIN regions r ON s.region = r.region WHERE r.weight > 0.5 AND s.qty > 3 GROUP BY s.region',
        'SELECT r.name, COUNT(*) AS n, MAX(s.price) AS hi FROM sales s JOIN regions r ON s.region = r.region GROUP BY r.name',
        'SELECT s.id, s.price, r.name, r.weight, r.region FROM sales s LEFT JOIN regions r ON s.region = r.region WHERE s.id < 3000',
        // the small side named first: sales still probe
        'SELECT r.name, s.id FROM regions r JOIN sales s ON r.region = s.region WHERE s.id < 500',
        // a condition besides the key, across both sides
        'SELECT COUNT(*) AS n, SUM(s.price) AS p FROM sales s JOIN regions r ON s.region = r.region AND s.price > r.weight * 40',
        // one-to-many: several targets per region
        'SELECT t.quarter, SUM(s.price) AS p, COUNT(*) AS n FROM sales s JOIN targets t ON s.region = t.region WHERE s.qty > 5 AND t.goal > 100 GROUP BY t.quarter',
        // a right join keeps every region, each with its few sales (or none)
        'SELECT r.region, r.name, s.id, s.price FROM sales s RIGHT JOIN regions r ON s.region = r.region AND s.id < 40',
        // the build side an aggregate
        'SELECT s.id, s.price, m.top FROM sales s JOIN (SELECT region, MAX(price) AS top FROM sales GROUP BY region) m ON s.region = m.region WHERE s.price >= m.top * 0.999',
        // keys beyond one INT: two columns (one a string), a string, a BIGINT against an INT
        'SELECT s.region, COUNT(*) AS n, SUM(s.price * p.discount) AS v FROM sales s JOIN promos p ON s.region = p.region AND s.category = p.category GROUP BY s.region',
        'SELECT s.id, s.region, s.category, p.discount FROM sales s LEFT JOIN promos p ON s.region = p.region AND s.category = p.category WHERE s.id < 2000',
        'SELECT c.shelf, COUNT(*) AS n FROM sales s JOIN cats c ON s.category = c.name GROUP BY c.shelf',
        'SELECT COUNT(*) AS n, SUM(s.price) AS p FROM sales s JOIN ids64 b ON s.id = b.id WHERE b.flag = 1',
        'SELECT b.id, b.flag FROM ids64 b WHERE b.id IN (SELECT id FROM sales WHERE price > 100)',
        // spatial: points of two DOUBLE columns against constant geometries, Calcite (JTS) computing the same
        "SELECT id FROM places WHERE ST_Contains(ST_GeomFromText('POLYGON ((0 0, 10 0, 10 10, 5 6, 0 10, 0 0), (2 2, 4 2, 4 4, 2 4, 2 2))'), ST_Point(x, y))",
        "SELECT id FROM places WHERE ST_Touches(ST_Point(x, y), ST_GeomFromText('POLYGON ((1 1, 9 2.5, 3.25 8.75, 1 1))'))",
        'SELECT COUNT(*) AS n FROM places WHERE ST_Intersects(ST_Point(x, y), ST_MakeEnvelope(2, 1, 8, 7))',
        "SELECT id, ST_Within(ST_Point(x, y), ST_GeomFromText('MULTIPOLYGON (((0 0, 3 0, 3 3, 0 3, 0 0)), ((5 5, 9 5, 7 9, 5 5), (6 6, 8 6, 7 7.5, 6 6)))')) AS w FROM places WHERE id < 600",
        'SELECT id, ST_Distance(ST_Point(x, y), ST_Point(5, 5)) AS d, ST_X(ST_Point(x, y)) AS px FROM places WHERE ST_DWithin(ST_Point(x, y), ST_Point(5, 5), 3)',
        "SELECT COUNT(*) AS n FROM places WHERE ST_Disjoint(ST_Point(x, y), ST_GeomFromText('POLYGON ((1 1, 9 2.5, 3.25 8.75, 1 1))')) AND x > 2",
        "SELECT COUNT(*) AS n FROM places WHERE ST_Equals(ST_Point(x, y), ST_Point(4, 2)) OR ST_Crosses(ST_Point(x, y), ST_MakeEnvelope(0, 0, 1, 1))",
        // IN and EXISTS
        'SELECT COUNT(*) AS n FROM sales WHERE region IN (SELECT region FROM regions WHERE weight > 1)',
        'SELECT COUNT(*) AS n, SUM(price) AS p FROM sales s WHERE EXISTS (SELECT 1 FROM targets t WHERE t.region = s.region AND t.goal > 200)',
        'SELECT COUNT(*) AS n FROM sales s WHERE NOT EXISTS (SELECT 1 FROM regions r WHERE r.region = s.region)',
        // strings: compared with constants, IN, LIKE, NULLs, in a CASE, after a GROUP BY (the host's), with numbers
        "SELECT id, category FROM sales WHERE category = 'books' AND price > 150",
        "SELECT region, COUNT(*) AS n, SUM(price) AS p FROM sales WHERE category IN ('books', 'garden', 'toys') GROUP BY region",
        "SELECT id FROM sales WHERE category LIKE 'g%' AND qty IS NOT NULL AND id < 5000",
        "SELECT id FROM sales WHERE category NOT LIKE '%o%' AND id < 5000",
        "SELECT id, review FROM sales WHERE review IS NOT NULL AND review <> 'Broke after a week'",
        "SELECT COUNT(*) AS n FROM sales WHERE review IS NULL OR category = 'music'",
        "SELECT id FROM sales WHERE category > 'kitchen' AND id < 3000",
        "SELECT id, CASE WHEN category = 'toys' THEN price ELSE 0 END AS t FROM sales WHERE id < 2000",
        "SELECT category, COUNT(*) AS n FROM sales GROUP BY category HAVING category <> 'music'",
        "SELECT COUNT(*) AS n FROM sales WHERE 'garden' = category OR (category = 'books' AND price < 10)",
        // dates: a day count to the kernels, a date out
        "SELECT id, sold_on FROM orders WHERE sold_on >= DATE '2026-02-01' AND sold_on < DATE '2026-03-01'",
        "SELECT sold_on, SUM(amount) AS s, COUNT(*) AS n FROM orders WHERE sold_on BETWEEN DATE '2026-01-10' AND DATE '2026-01-20' GROUP BY sold_on",
        'SELECT COUNT(*) AS n FROM orders WHERE sold_on IS NULL',
        // parts of dates, and dates truncated: in SELECT, WHERE, GROUP BY, CASE, aggregated, and after a GROUP BY
        'SELECT id, EXTRACT(YEAR FROM sold_on) AS y, EXTRACT(QUARTER FROM sold_on) AS q, MONTH(sold_on) AS m, EXTRACT(DAY FROM sold_on) AS d, EXTRACT(DOY FROM sold_on) AS n, EXTRACT(ISODOW FROM sold_on) AS w FROM orders',
        'SELECT id, EXTRACT(WEEK FROM sold_on) AS w, EXTRACT(ISOYEAR FROM sold_on) AS y FROM orders WHERE WEEK(sold_on) < 10',
        'SELECT EXTRACT(ISOYEAR FROM sold_on) AS y, EXTRACT(WEEK FROM sold_on) AS w, COUNT(*) AS n FROM orders GROUP BY EXTRACT(ISOYEAR FROM sold_on), EXTRACT(WEEK FROM sold_on)',
        'SELECT EXTRACT(MONTH FROM sold_on) AS m, SUM(amount) AS s, COUNT(*) AS n FROM orders GROUP BY EXTRACT(MONTH FROM sold_on)',
        'SELECT FLOOR(sold_on TO MONTH) AS m, COUNT(*) AS n FROM orders WHERE YEAR(sold_on) = 2026 AND MONTH(sold_on) IN (1, 3) GROUP BY FLOOR(sold_on TO MONTH) ORDER BY m DESC',
        'SELECT id, FLOOR(sold_on TO YEAR) AS y, FLOOR(sold_on TO QUARTER) AS q FROM orders WHERE id < 400',
        'SELECT SUM(CASE WHEN EXTRACT(ISODOW FROM sold_on) > 5 THEN amount ELSE 0 END) AS weekend, MIN(sold_on) AS lo, MAX(sold_on) AS hi FROM orders',
        'SELECT id, sold_on, amount FROM orders ORDER BY amount DESC, id LIMIT 5',
        'SELECT sold_on, EXTRACT(DAY FROM sold_on) AS d, COUNT(*) AS n FROM orders GROUP BY sold_on HAVING EXTRACT(MONTH FROM sold_on) = 2',
        // strings in another case: filtered, grouped, returned, in a join's other side
        "SELECT id, UPPER(category) AS u FROM sales WHERE LOWER(category) = 'books' AND id < 5000",
        "SELECT LOWER(review) AS r, COUNT(*) AS n FROM sales GROUP BY LOWER(review)",
        "SELECT COUNT(*) AS n FROM sales WHERE LOWER(review) LIKE '%late%' OR UPPER(category) IN ('TOYS', 'MUSIC') AND price > 100",
        "SELECT UPPER(r.name) AS u, COUNT(*) AS n FROM sales s JOIN regions r ON s.region = r.region WHERE LOWER(r.name) <> 'region 3' GROUP BY UPPER(r.name)",
        "SELECT id, LOWER(word) AS l, UPPER(word) AS u FROM words",
        "SELECT id FROM words WHERE LOWER(word) = 'straße' OR UPPER(word) = 'ÇA'",
        // strings joined, and cut by a CAST
        "SELECT id, word || '!' AS a, '<' || word || '>' AS b, word || word AS c, UPPER(word) || ' ' || LOWER(word) AS d FROM words",
        "SELECT category || '/' || review AS k, COUNT(*) AS n FROM sales WHERE price > 60 GROUP BY category || '/' || review",
        "SELECT COUNT(*) AS n FROM sales WHERE category || ' ' || review LIKE 'books %late%' OR review || 'x' = 'x'",
        "SELECT s.id, r.name || ': ' || s.category AS t FROM sales s JOIN regions r ON s.region = r.region WHERE s.id < 2000",
        "SELECT id FROM words WHERE word LIKE 'S' || '%' OR word = 'pl' || 'ain'",
        "SELECT id, CAST(word AS VARCHAR(3)) AS a, CHAR_LENGTH(CAST(word AS VARCHAR(2)) || 'abc') AS n FROM words WHERE CAST(word AS VARCHAR(2)) <> 'ST'",
        "SELECT CAST(category AS VARCHAR(1)) AS c, COUNT(*) AS n FROM sales GROUP BY CAST(category AS VARCHAR(1))",
        "SELECT id FROM words WHERE CAST(word AS VARCHAR(2)) LIKE '%n' OR word = CAST('plainer' AS VARCHAR(5))",
        // ROUND of what binary holds exactly, where Calcite's, which goes by the decimal text, agrees
        'SELECT id, ROUND(amount / 8, 1) AS a, ROUND(amount / 8, 0) AS b, ROUND(0 - amount / 8, 1) AS c, ROUND(amount * 10, -2) AS d, ROUND(CAST(amount AS DOUBLE) / 16, 3) AS e, ROUND(id, 2) AS i FROM orders',
        'SELECT sold_on, ROUND(SUM(amount) / 8, 2) AS s, ROUND(AVG(CAST(amount AS DOUBLE)), 1) AS a, ROUND(COUNT(*), 1) AS n FROM orders GROUP BY sold_on HAVING ROUND(SUM(amount) / 8, 0) > 20',
        // whole-number arithmetic, in kernels, over a GROUP BY, as a key, in a CASE, and with a BIGINT column
        'SELECT id, id * 2 AS a, 7 - id AS b, -id AS c, id / 7 AS d, (id - 1000) / 7 AS e, MOD(id - 1000, 7) AS f, ABS(id - 1000) * 3 AS g, id * id + region AS h FROM sales WHERE id < 3000',
        'SELECT region * 10 + MOD(id, 3) AS k, COUNT(*) AS n, SUM(id - region) AS s, MAX(id * 2) AS hi FROM sales WHERE id - 100 > region * 5 GROUP BY region * 10 + MOD(id, 3)',
        'SELECT region, COUNT(*) * 2 - 1 AS a, SUM(id) / COUNT(*) AS b, MOD(SUM(id), 1000) AS c, CASE WHEN COUNT(*) > 10 THEN COUNT(*) ELSE 0 END AS d FROM sales GROUP BY region HAVING SUM(id) - COUNT(*) > 5',
        'SELECT id, flag, id + 1 AS a, id * flag AS b, -id / 2 AS c, CASE WHEN flag = 1 THEN id ELSE -1 END AS d FROM ids64 WHERE id > 100 AND id * 2 < 50000 AND id <> 700',
        'SELECT flag, SUM(id * 2) AS s, MIN(id - 5) AS lo, COUNT(*) AS n FROM ids64 WHERE id BETWEEN 1000 AND 40000 GROUP BY flag',
        'SELECT s.id, s.id - i.flag AS d FROM sales s JOIN ids64 i ON s.id = i.id WHERE i.id > 500 AND s.id + 1 < 4000',
        'SELECT EXTRACT(YEAR FROM sold_on) * 100 + EXTRACT(MONTH FROM sold_on) AS ym, COUNT(*) AS n FROM orders GROUP BY EXTRACT(YEAR FROM sold_on) * 100 + EXTRACT(MONTH FROM sold_on)',
        // functions of numbers, whole ones too
        'SELECT id, MOD(id, 7) AS a, MOD(SIGN(id), 2) AS b, ABS(MOD(id, 5)) AS c, SIGN(MOD(id, 3)) AS d, FLOOR(id) AS e, CEIL(id) AS f, TRUNCATE(id, -2) AS g, ROUND(id, -1) AS h FROM orders',
        'SELECT MOD(id, 4) AS k, COUNT(*) AS n, SUM(MOD(id, 10)) AS s FROM orders WHERE MOD(id, 3) = 1 GROUP BY MOD(id, 4)',
        'SELECT id, TRUNCATE(CAST(amount AS DOUBLE) / 100, 1) AS a, TRUNCATE(0 - CAST(amount AS DOUBLE) / 8, 2) AS b, LOG10(amount + 1) AS c, ATAN2(amount, 7) AS d, RADIANS(amount) AS e, DEGREES(amount) AS f, PI AS g FROM orders',
        'SELECT id, SIGN(amount - 20) AS a, POWER(amount, 2) AS b, EXP(amount / 10) AS c, LN(amount + 1) AS d, SIN(amount) AS e FROM orders',
        'SELECT sold_on, ABS(COUNT(*)) AS a, MOD(SUM(id), 1000) AS b FROM orders GROUP BY sold_on',
        // spreads (as DOUBLE, whatever they are of: Calcite's have the argument's type)
        'SELECT region, STDDEV(CAST(price AS DOUBLE)) AS a, STDDEV_POP(CAST(qty AS DOUBLE)) AS b, VAR_SAMP(CAST(price * qty AS DOUBLE)) AS c, VAR_POP(CAST(id AS DOUBLE)) AS d, COUNT(*) AS n FROM sales WHERE price > 20 GROUP BY region',
        'SELECT category, VARIANCE(CAST(price AS DOUBLE)) / AVG(CAST(price AS DOUBLE)) AS r FROM sales GROUP BY category HAVING STDDEV_SAMP(CAST(price AS DOUBLE)) > 1',
        // parts of strings, and their lengths
        'SELECT id, SUBSTRING(word FROM 2 FOR 3) AS a, SUBSTRING(word FROM 4) AS b, SUBSTRING(word FROM 1 FOR 0) AS c, SUBSTRING(word FROM 100) AS d FROM words',
        'SELECT id, SUBSTRING(word FROM 0 FOR 3) AS a, SUBSTRING(word FROM -2 FOR 4) AS b, SUBSTRING(word FROM -5 FOR 2) AS c, SUBSTRING(word, 2, 2147483647) AS d FROM words',
        "SELECT id, TRIM(word) AS a, TRIM(LEADING FROM word) AS b, TRIM(TRAILING ' ' FROM word) AS c, TRIM(BOTH 'x' FROM word) AS d, TRIM(TRAILING 'ß' FROM word) AS e FROM words",
        'SELECT id, CHAR_LENGTH(word) AS n, CHARACTER_LENGTH(TRIM(word)) AS t FROM words',
        "SELECT id, UPPER(SUBSTRING(TRIM(word) FROM 1 FOR 1)) AS a FROM words WHERE CHAR_LENGTH(word) BETWEEN 2 AND 7",
        "SELECT SUBSTRING(category FROM 1 FOR 1) AS c, COUNT(*) AS n, SUM(price) AS s, MAX(CHAR_LENGTH(category)) AS l FROM sales GROUP BY SUBSTRING(category FROM 1 FOR 1)",
        "SELECT CHAR_LENGTH(review) AS l, COUNT(*) AS n FROM sales WHERE SUBSTRING(category FROM 2 FOR 2) IN ('oo', 'ar') AND price > 50 GROUP BY CHAR_LENGTH(review)",
        "SELECT id, price * CHAR_LENGTH(category) AS p, CASE WHEN CHAR_LENGTH(review) > 10 THEN 1 ELSE 0 END AS f FROM sales WHERE id < 3000",
        "SELECT s.id, r.name FROM sales s JOIN regions r ON s.region = r.region WHERE SUBSTRING(r.name FROM 8) = '3' AND CHAR_LENGTH(s.category) = 5 AND s.id < 4000",
    ]

    @BeforeAll
    static void data() {
        SalesData.write(dir.resolve('sales'), 50_000, 2)
        write(dir.resolve('regions.parquet'), 'message regions { required int32 region; required binary name (UTF8); optional float weight; }',
                (0..6).collect { int r -> [region: r, name: "region $r".toString(), weight: r == 4 ? null : (Object) (float) (r * 0.4f)] })
        write(dir.resolve('targets.parquet'), 'message targets { required int32 region; required int32 quarter; required float goal; }',
                (0..7).collectMany { int r -> (1..4).findAll { (r + it) % 5 != 0 }.collect { int q -> [region: r, quarter: q, goal: (Object) (float) (r * 30 + q * 10)] } })
        write(dir.resolve('promos.parquet'), 'message promos { required int32 region; required binary category (UTF8); required float discount; }',
                [(0..7), SalesData.CATEGORIES].combinations().findAll { r, c -> ((int) r + ((String) c).size()) % 3 != 0 }
                        .collect { r, c -> [region: r, category: c, discount: (Object) (float) (0.5f + (int) r * 0.05f)] })
        write(dir.resolve('cats.parquet'), 'message cats { required binary name (UTF8); required int32 shelf; }',
                SalesData.CATEGORIES.withIndex().findAll { c, i -> i != 2 }.collect { c, i -> [name: c, shelf: (Object) (i % 3)] })
        write(dir.resolve('ids64.parquet'), 'message ids64 { required int64 id; required int32 flag; }',
                (0..<60_000).findAll { it % 7 == 0 }.collect { [id: (Object) ((long) it), flag: (Object) (it % 2)] })
        def rnd = new Random(5)
        List<Map<String, Object>> places = []
        int pid = 0
        for (double x = -1; x <= 11; x += 0.25) for (double y = -1; y <= 11; y += 0.25) places << [id: pid++, x: (Object) x, y: (Object) y]
        2000.times { places << [id: pid++, x: (Object) (rnd.nextDouble() * 12 - 1), y: (Object) (rnd.nextDouble() * 12 - 1)] }
        write(dir.resolve('places.parquet'), 'message places { required int32 id; required double x; required double y; }', places)
        def start = java.time.LocalDate.of(2026, 1, 1)
        write(dir.resolve('orders.parquet'), 'message orders { required int32 id; optional int32 sold_on (DATE); required float amount; }',
                (0..<2000).collect { int i -> [id: i, sold_on: i % 13 == 0 ? null : (Object) (int) start.plusDays(i % 75).toEpochDay(), amount: (Object) (float) (i % 40)] })
        // cases that differ from a byte at a time: ß has no one-letter capital, İ lowers to two characters, Σ depends on where it is
        write(dir.resolve('words.parquet'), 'message words { required int32 id; optional binary word (UTF8); }',
                ['Straße', 'STRASSE', 'straße', 'ça', 'ÇA', 'İstanbul', 'ΣΊΣΥΦΟΣ', 'plain', 'MiXeD 42', '', null, 'ǅ', '日本', '  both  ', ' ', 'xxaxbxx', 'x'].withIndex().collect { w, int i -> [id: i, word: w] })
        engine = tables(new XolveSql())
    }

    static XolveSql tables(XolveSql sql) {
        sql.table('sales', dir.resolve('sales')).table('regions', dir.resolve('regions.parquet')).table('targets', dir.resolve('targets.parquet'))
                .table('promos', dir.resolve('promos.parquet')).table('cats', dir.resolve('cats.parquet')).table('ids64', dir.resolve('ids64.parquet'))
                .table('places', dir.resolve('places.parquet')).table('orders', dir.resolve('orders.parquet')).table('words', dir.resolve('words.parquet'))
    }

    @Test
    void nothingOfAnyType() {
        assert engine.execute('SELECT MIN(sold_on) AS lo, COUNT(*) AS n FROM orders WHERE FALSE', new CpuBackend()).rows == [[null, 0L]]
        assert engine.execute('SELECT sold_on, COUNT(*) AS n FROM orders WHERE FALSE GROUP BY sold_on', new CpuBackend()).rows == []
        assert engine.execute('SELECT SUM(id) AS s, MAX(id) AS hi FROM ids64 WHERE FALSE', new CpuBackend()).rows == [[null, null]]
        assert engine.execute("SELECT DATE '2026-02-01' AS d", new CpuBackend()).rows == [[java.time.LocalDate.of(2026, 2, 1)]]
    }

    @Test
    void xolvesOwnDateFunctions() {
        def days = (0..<2000).findAll { it % 13 != 0 }.collect { java.time.LocalDate.of(2026, 1, 1).plusDays(it % 75) }
        def one = { String e -> engine.execute("SELECT $e AS v, COUNT(*) AS n FROM orders WHERE sold_on IS NOT NULL GROUP BY $e", new CpuBackend()).rows.collectEntries { [it[0], it[1]] } }
        def by = { Closure c -> days.groupBy(c).collectEntries { k, v -> [k, v.size() as long] } }
        assert one("XOLVE_DATE_TRUNC('week', sold_on)") == by { it.with(java.time.DayOfWeek.MONDAY) }
        assert one("XOLVE_DATE_TRUNC('MONTH', sold_on)") == by { it.withDayOfMonth(1) }
        assert one("XOLVE_DATEADD('month', 1, sold_on)") == by { it.plusMonths(1) }
        assert one("XOLVE_DATEADD('week', -2, sold_on)") == by { it.minusWeeks(2) }
        // boundaries, not whole months elapsed
        assert one("XOLVE_DATEDIFF('month', DATE '2025-12-31', sold_on)") == by { it.monthValue }
        assert engine.execute("SELECT XOLVE_DATEDIFF('year', DATE '2015-12-31', DATE '2016-01-01') AS v FROM orders LIMIT 1", new CpuBackend()).rows == [[1]]
        def refused = { String e -> org.junit.jupiter.api.Assertions.assertThrows(RexToXolve.Refused) { engine.execute("SELECT $e AS v FROM orders", new CpuBackend()) }.message }
        assert refused("XOLVE_DATE_TRUNC('hour', sold_on)").contains('truncated to hour')
        assert refused("XOLVE_DATEADD('day', id, sold_on)").contains("isn't a constant")
        assert refused('EXTRACT(CENTURY FROM sold_on)').contains('EXTRACT(CENTURY FROM a DATE)')
        assert refused('FLOOR(sold_on TO WEEK)').contains("XOLVE_DATE_TRUNC('week', d)")
    }

    @Test
    void currentDateIsTheSessionsDayOncePerStatement() {
        // 20:00 on 31 January in UTC, already 1 February in Brisbane
        def at = java.time.Clock.fixed(java.time.Instant.parse('2026-01-31T20:00:00Z'), java.time.ZoneOffset.UTC)
        def sql = tables(new XolveSql()).clock(at)
        def run = { String q -> sql.execute(q, new CpuBackend()).rows }
        def days = (0..<2000).findAll { it % 13 != 0 }.collect { java.time.LocalDate.of(2026, 1, 1).plusDays(it % 75) }
        def check = { java.time.LocalDate today ->
            assert run('SELECT CURRENT_DATE AS d FROM orders LIMIT 1') == [[today]]
            assert run('SELECT COUNT(*) AS n FROM orders WHERE sold_on = CURRENT_DATE') == [[days.count { it == today } as long]]
            assert run("SELECT COUNT(*) AS n FROM orders WHERE sold_on > XOLVE_DATEADD('day', -7, CURRENT_DATE) AND sold_on <= CURRENT_DATE") ==
                    [[days.count { it > today.minusDays(7) && it <= today } as long]]
            assert run("SELECT MAX(XOLVE_DATEDIFF('day', sold_on, CURRENT_DATE)) AS v FROM orders") == [[days.collect { java.time.temporal.ChronoUnit.DAYS.between(it, today) as int }.max()]]
            assert run('SELECT COUNT(*) AS n FROM orders WHERE EXTRACT(MONTH FROM sold_on) = EXTRACT(MONTH FROM CURRENT_DATE)') == [[days.count { it.monthValue == today.monthValue } as long]]
            // in a subquery, and after a GROUP BY
            assert run('SELECT COUNT(*) AS n FROM orders WHERE id IN (SELECT id FROM orders WHERE sold_on = CURRENT_DATE)') == [[days.count { it == today } as long]]
            assert run('SELECT sold_on FROM orders GROUP BY sold_on HAVING sold_on >= CURRENT_DATE').size() == days.findAll { it >= today }.unique().size()
        }
        check(java.time.LocalDate.of(2026, 1, 31))
        sql.timeZone('Australia/Brisbane')
        check(java.time.LocalDate.of(2026, 2, 1))
        // a constant, so it rules out row groups by their statistics
        sql.clock(java.time.Clock.fixed(java.time.Instant.parse('2030-01-01T00:00:00Z'), java.time.ZoneOffset.UTC))
        def none = sql.execute('SELECT id FROM orders WHERE sold_on = CURRENT_DATE', new CpuBackend())
        assert none.rows == [] && none.profile.any { it.contains('pruned') }, none.profile
    }

    @Test
    void aStatementOfSeveralQueriesHasOneDate() {
        def now = [java.time.Instant.parse('2026-01-31T23:59:59Z')]
        def ticking = new java.time.Clock() {
            java.time.ZoneId getZone() { java.time.ZoneOffset.UTC }
            java.time.Clock withZone(java.time.ZoneId z) { this }
            java.time.Instant instant() { now[0] }
        }
        def sql = tables(new XolveSql()).clock(ticking)
        def today = { sql.execute('SELECT CURRENT_DATE AS d FROM orders LIMIT 1', new CpuBackend()).rows[0][0] }
        sql.statement {
            assert today() == java.time.LocalDate.of(2026, 1, 31)
            now[0] = now[0].plusSeconds(2)
            assert today() == java.time.LocalDate.of(2026, 1, 31)
        }
        assert today() == java.time.LocalDate.of(2026, 2, 1)
    }

    @Test
    void aSumOfIntegersIsABigintAndNeverClamped() {
        write(dir.resolve('big.parquet'), 'message big { required int32 i; required int64 l; }',
                (0..<10).collect { int n -> [i: 2_000_000_000 + n, l: (Object) (1L << 50) + n] })
        def sql = new XolveSql().table('big', dir.resolve('big.parquet'))
        def r = sql.execute('SELECT SUM(i) AS s, COUNT(*) AS n FROM big', new CpuBackend())
        assert r.rows == [[20_000_000_045L, 10L]] && r.plan.types[0] == SqlTypeName.BIGINT
        // a total past 2^53, which a double may not hold
        def e = org.junit.jupiter.api.Assertions.assertThrows(RexToXolve.Refused) { sql.execute('SELECT SUM(l) AS s FROM big', new CpuBackend()) }
        assert e.message.contains('past what Xolve computes exactly')
    }

    @Test
    void integersPastAFloatsPrecisionAggregateExactly() {
        List<Map<String, Object>> rows = (0..<5000).collect { int n -> [g: n % 3, i: n % 11 == 0 ? null : (Object) (2_000_000_000 - 7 * n), small: n % 5, mid: 16_000_000 + n] }
        write(dir.resolve('ints.parquet'), 'message ints { required int32 g; optional int32 i; required int32 small; required int32 mid; }', rows)
        def sql = new XolveSql().table('ints', dir.resolve('ints.parquet'))
        ['i', 'small', 'mid'].each { String c ->
            ['1 = 1': { true }, 'g <> 1': { it.g != 1 }].each { String where, Closure<Boolean> keep ->
                def r = sql.execute("SELECT g, SUM($c) AS s, MIN($c) AS lo, MAX($c) AS hi, SUM(CASE WHEN small > 2 THEN $c END) AS part, COUNT(*) AS n FROM ints WHERE $where GROUP BY g ORDER BY g", new CpuBackend())
                def expected = rows.findAll(keep).groupBy { it.g }.sort { it.key }.collect { g, rs ->
                    def v = rs*.get(c).findAll { it != null }
                    [g, v.sum { it as long }, v.min(), v.max(), rs.findAll { it.small > 2 && it[c] != null }.sum { it[c] as long }, rs.size() as long]
                }
                assert r.rows == expected
            }
        }
        assert sql.execute("SELECT CASE WHEN g = 1 THEN i ELSE mid END AS v FROM ints WHERE mid < 16000006", new CpuBackend()).rows ==
                rows.take(6).collect { [it.g == 1 ? it.i : it.mid] }
        // small ones still go through the fused kernel
        def fused = { String c -> sql.execute("SELECT g, SUM($c) AS s, MAX($c) AS hi FROM ints GROUP BY g", new CpuBackend()).profile.any { it.contains('FusedAggregate') } }
        assert fused('small') && !fused('mid') && !fused('i')
    }

    static void write(Path path, String schema, List<Map<String, Object>> rows) {
        def type = org.apache.parquet.schema.MessageTypeParser.parseMessageType(schema)
        def factory = new org.apache.parquet.example.data.simple.SimpleGroupFactory(type)
        def writer = org.apache.parquet.hadoop.example.ExampleParquetWriter.builder(new org.apache.parquet.io.LocalOutputFile(path))
                .withConf(new org.apache.parquet.conf.PlainParquetConfiguration()).withType(type).build()
        rows.each { Map<String, Object> r ->
            def g = factory.newGroup()
            r.each { String k, Object v ->
                if (v instanceof Integer) g.append(k, (int) v)
                else if (v instanceof Long) g.append(k, (long) v)
                else if (v instanceof Double) g.append(k, (double) v)
                else if (v instanceof Float) g.append(k, (float) v)
                else if (v instanceof Boolean) g.append(k, (boolean) v)
                else if (v != null) g.append(k, v.toString())
            }
            writer.write(g)
        }
        writer.close()
    }

    /** a column of a type Xolve can't take isn't in the table, so nothing reads it, SELECT * included */
    @Test
    void everyColumnIsEveryColumnOfTheTable() {
        def path = dir.resolve('leaves-out.parquet')
        write(path, 'message m { required int32 id; required fixed_len_byte_array(3) price; required float v; required boolean at; }',
                (0..<20).collect { [id: it, price: 'abc', v: (float) it, at: true] as Map<String, Object> })
        def sql = new XolveSql().table('t', path)
        assert sql.execute('SELECT * FROM t', new CpuBackend()).rows == (0..<20).collect { [it, (float) it] }
        assert sql.execute('SELECT * FROM t WHERE id < 3', new CpuBackend()).rows == (0..2).collect { [it, (float) it] }
    }

    @Test
    void xolveAgreesWithCalcitesOwnExecution() {
        def props = new Properties()
        props.setProperty('lex', 'JAVA')
        props.setProperty('quoting', 'DOUBLE_QUOTE')
        props.setProperty('caseSensitive', 'false')
        props.setProperty('fun', 'standard,spatial')
        DriverManager.getConnection('jdbc:calcite:', props).withCloseable { conn ->
            def calcite = conn.unwrap(CalciteConnection)
            ['sales', 'regions', 'targets', 'promos', 'cats', 'ids64', 'places', 'orders', 'words'].each { calcite.rootSchema.add(it, engine.tables[it]) }
            QUERIES.each { String sql ->
                List<List<Object>> expected = []
                calcite.createStatement().withCloseable { st ->
                    def rs = st.executeQuery(sql)
                    int n = rs.metaData.columnCount
                    while (rs.next()) expected << (1..n).collect { rs.getObject(it) }
                }
                def actual = engine.execute(sql, new CpuBackend()).rows
                boolean ordered = sql.contains('ORDER BY')
                compare(sql, ordered ? expected : sort(expected), ordered ? actual : sort(actual))
            }
        }
    }

    static List<List<Object>> sort(List<List<Object>> rows) {
        rows.toSorted { a, b -> a.toString() <=> b.toString() }
    }

    static void compare(String sql, List<List<Object>> expected, List<List<Object>> actual) {
        assert actual.size() == expected.size(), "$sql: ${actual.size()} rows, Calcite ${expected.size()}"
        assert actual.size() > 0, "$sql: no rows to compare"
        for (int r = 0; r < expected.size(); r++) {
            for (int c = 0; c < expected[r].size(); c++) {
                def e = expected[r][c], a = actual[r][c]
                String where = "$sql\n  row $r col $c: Xolve $a (${a?.class?.simpleName}), Calcite $e (${e?.class?.simpleName})"
                if (e instanceof Float || e instanceof Double) {
                    double x = ((Number) e).doubleValue(), y = ((Number) a).doubleValue()
                    if (Double.isNaN(x) || Double.isInfinite(x)) assert Double.compare(x, y) == 0, where
                    else assert Math.abs(x - y) <= 1e-5 * Math.max(1d, Math.abs(x)), where
                } else if (e instanceof java.sql.Date) {
                    assert a == ((java.sql.Date) e).toLocalDate(), where
                } else if (e instanceof java.sql.Timestamp) {
                    assert a == ((java.sql.Timestamp) e).toLocalDateTime(), where
                } else if (e instanceof Number) {
                    assert a instanceof Number && ((Number) a).longValue() == ((Number) e).longValue(), where
                } else {
                    assert a == e, where
                }
            }
        }
    }

    @Test
    void aQueryOverItsMemoryBudgetIsRefused() {
        def small = tables(new XolveSql()).memory('64k')
        try {
            small.execute('SELECT s.region, COUNT(*) AS n FROM sales s JOIN regions r ON s.region = r.region GROUP BY s.region', new CpuBackend())
            assert false, 'not refused'
        } catch (xolve.memory.MemoryBudgetExceeded e) {
            assert e.message.startsWith('query memory budget of 64.0 KB exceeded'), e.message
        }
        assert tables(new XolveSql()).memory('1g').execute('SELECT COUNT(*) AS n FROM sales', new CpuBackend()).rows == [[100_000L]]
    }

    @Test
    void constantRowsWithoutATable() {
        def sql = new XolveSql()                                 // no tables: the health check JDBC pools send
        assert sql.execute('SELECT 1', new CpuBackend()).rows == [[1]]
        def rows = sql.execute("SELECT * FROM (VALUES (1, 2.5, 'a'), (2, 3.5, 'b')) AS t(n, x, s)", new CpuBackend()).rows
        assert rows == [[1, 2.5d, 'a'], [2, 3.5d, 'b']]
    }

    @Test
    void parametersAreTypedAndBound() {
        def sql = tables(new XolveSql())
        String q = "SELECT region, COUNT(*) AS n FROM sales WHERE price > ? AND region IN (?, ?) GROUP BY region"
        assert sql.parameterTypes(q) == [SqlTypeName.REAL, SqlTypeName.INTEGER, SqlTypeName.INTEGER]
        String bound = XolveSql.bind(q, [20.5f, 2, 5])
        assert bound == "SELECT region, COUNT(*) AS n FROM sales WHERE price > 20.5 AND region IN (2, 5) GROUP BY region"
        assert sql.execute(bound, new CpuBackend()).rows*.get(0).sort() == [2, 5]
        // a ? in a string, a quoted name or a comment isn't a parameter; quotes in a value are doubled
        assert XolveSql.bind("SELECT 'a?' AS \"b?\", ? -- what?\n", ["it's"]) == "SELECT 'a?' AS \"b?\", 'it''s' -- what?\n"
        try { XolveSql.bind('SELECT ?', []); assert false } catch (RexToXolve.Refused e) { assert e.message.contains('no value') }
        // null-safe equality with a value (GINQ's ==) is plain equality: no IS NULL left in the plan
        String nullSafe = 'SELECT id FROM sales WHERE region IS NOT DISTINCT FROM 2 AND price > 100'
        assert !sql.plan(nullSafe).describe.join('\n').toLowerCase().contains('null')
        assert sql.execute(nullSafe, new CpuBackend()).rows*.get(0).sort() ==
                sql.execute('SELECT id FROM sales WHERE region = 2 AND price > 100', new CpuBackend()).rows*.get(0).sort()
    }

    /** characters are code points: Calcite's own runtime counts an emoji as two, and can cut one in half */
    @Test
    void charactersAreWhole() {
        write(dir.resolve('faces.parquet'), 'message f { required int32 id; optional binary s (UTF8); }', ['a😀b', '😀😀', '日本語', null, '\tx '].withIndex().collect { w, int i -> [id: i, s: w] })
        def sql = new XolveSql().table('faces', dir.resolve('faces.parquet'))
        def one = { String e -> sql.execute("SELECT $e FROM faces".toString(), new CpuBackend()).rows*.get(0) }
        assert one('CHAR_LENGTH(s)') == [3, 2, 3, null, 3] && one('LENGTH(s)') == one('CHAR_LENGTH(s)')
        assert one('SUBSTRING(s FROM 2 FOR 1)') == ['😀', '😀', '本', null, 'x']
        assert new String(xolve.ops.StringFn.trim(true, false, '😀').apply('😀😀b😀'.getBytes('UTF-8')), 'UTF-8') == 'b😀'
        assert one('RTRIM(s)') == ['a😀b', '😀😀', '日本語', null, '\tx'] && one('LTRIM(s)') == ['a😀b', '😀😀', '日本語', null, '\tx ']     // spaces only
        assert one('LEFT(s, 2)') == ['a😀', '😀😀', '日本', null, '\tx'] && one('LEFT(s, -1)') == ['', '', '', null, '']
        def said = sql.explain("SELECT SUBSTRING(s FROM 2) AS a, COUNT(*) AS n FROM faces WHERE LENGTH(s) > 2 GROUP BY SUBSTRING(s FROM 2)")
        assert said.contains('SUBSTRING(s FROM 2) AS') && said.contains('CHAR_LENGTH(s) AS')
    }

    @Test
    void spreadsAreDoublesAndExactFarFromZero() {
        // whole numbers near two billion, where a sum of squares keeps none of the digits that matter
        def values = (0..<5_000).collect { int i -> 2_000_000_000 + (i * 7919) % 11 }
        write(dir.resolve('far.parquet'), 'message f { required int32 k; optional int32 v; optional double x; }',
                values.withIndex().collect { int v, int i -> [k: i == 4_999 ? 99 : i % 3, v: i % 10 == 4 ? null : (Object) v, x: i % 10 == 4 ? null : (Object) (v + 0.25d)] })
        def sql = new XolveSql().table('far', dir.resolve('far.parquet'))
        def r = sql.execute('SELECT k, VAR_POP(v) AS a, VARIANCE(v) AS b, STDDEV(v) AS c, STDDEV_POP(x) AS d, COUNT(v) AS n, STDDEV(v) * 2 AS e FROM far GROUP BY k ORDER BY k', new CpuBackend())
        assert r.rows.size() == 4
        r.rows.each { List row ->
            def of = values.withIndex().findAll { v, i -> (i == 4_999 ? 99 : i % 3) == row[0] && i % 10 != 4 }.collect { v, i -> v as BigDecimal }
            assert row[5] == of.size()
            def n = of.size(), total = of.sum() as BigDecimal
            double exact = of.sum { (it * n - total) ** 2 }.divide((n as BigDecimal) ** 3, java.math.MathContext.DECIMAL64).doubleValue()
            def close = { double a, double b -> Math.abs(a - b) <= 1e-9 * Math.max(b, 1e-30d) }
            assert close(row[1], exact) && close(row[4], Math.sqrt(exact)), "$row, $exact"
            if (n == 1) { assert row[0] == 99 && row[2] == null && row[3] == null && row[6] == null && row[1] == 0d; return }
            assert close(row[2], exact * n / (n - 1)) && close(row[3], Math.sqrt(exact * n / (n - 1))) && close(row[6], 2 * Math.sqrt(exact * n / (n - 1)))
        }
        assert sql.execute('SELECT STDDEV(v) AS a, VAR_POP(v) AS b FROM far WHERE k = 7', new CpuBackend()).rows == [[null, null]]
        assert sql.plan('SELECT stddev(v) AS a FROM far').types*.name() == ['DOUBLE']
        try { sql.execute('SELECT STDDEV(DISTINCT v) FROM far', new CpuBackend()); assert false } catch (RexToXolve.Refused e) { assert e.message.contains('DISTINCT') }
    }

    /** in 64 bits, exactly, and refused where 64 bits might not hold it: by the types, or by what the file says is in the columns */
    @Test
    void wholeNumbersAreExactOrRefused() {
        long big = 9_007_199_254_740_993L                  // 2^53 + 1: no double holds it
        def rows = [[id: 1, v: 2_000_000_000, b: big, z: 0, s: 3L], [id: 2, v: -2_147_483_648, b: -big, z: 3, s: -4L], [id: 3, v: null, b: null, z: -2, s: 5L], [id: 4, v: 7, b: 5L, z: 2, s: null]]
        write(dir.resolve('whole.parquet'), 'message f { required int32 id; optional int32 v; optional int64 b; required int32 z; optional int64 s; }', rows)
        def sql = new XolveSql().table('whole', dir.resolve('whole.parquet'))
        def one = { String q -> sql.execute(q.toString(), new CpuBackend()).rows*.get(0) }
        assert one('SELECT b + 1 FROM whole') == [big + 1, 1 - big, null, 6L] && one('SELECT b FROM whole WHERE b = 9007199254740993') == [big]
        assert one('SELECT id FROM whole WHERE b > 9007199254740992') == [1] && one('SELECT id FROM whole WHERE b - 9007199254740993 = 0') == [1]
        assert one('SELECT MOD(b, 10) FROM whole') == [3L, -3L, null, 5L] && one('SELECT b / 2 FROM whole') == [big.intdiv(2), -big.intdiv(2), null, 2L]
        assert one('SELECT ROUND(b, -3) FROM whole') == [9_007_199_254_741_000L, -9_007_199_254_741_000L, null, 0L] && one('SELECT TRUNC(b, -3) FROM whole')[0] == 9_007_199_254_740_000L
        assert one('SELECT ABS(b) FROM whole') == [big, big, null, 5L] && one('SELECT SIGN(b) FROM whole') == [1L, -1L, null, 1L]
        assert one('SELECT v FROM whole') == rows*.v && one('SELECT -(v + 1) FROM whole') == [-2_000_000_001, 2_147_483_647, null, -8]
        // a 0 among the rows gives NULL, so WHERE z <> 0 is safe; a constant one is refused
        assert one('SELECT 10 / z FROM whole') == [null, 3, -5, 5] && one('SELECT MOD(10, z) FROM whole') == [null, 1, 0, 0] && one('SELECT id FROM whole WHERE z <> 0 AND 10 / z > 3') == [4]
        // the INTEGER it is typed as can't hold it: an error, as in other engines
        def refused = { String q -> try { one(q); assert false, q } catch (RexToXolve.Refused e) { e.message } }
        assert refused('SELECT v * 2 FROM whole').contains('CAST a column to BIGINT') && one('SELECT CAST(v AS BIGINT) * 2 FROM whole') == [4_000_000_000L, -4_294_967_296L, null, 14L]
        // what might pass 64 bits isn't run: b * b would, b * 1000 doesn't by the file's statistics, s * s * s neither
        assert refused('SELECT b * b FROM whole').contains('could overflow 64 bits') && refused('SELECT COUNT(*) FROM whole WHERE b * 2000 > 0').contains('could overflow')
        assert one('SELECT b * 1000 FROM whole')[0] == big * 1000 && one('SELECT s * s * s FROM whole') == [27L, -64L, 125L, null] && one('SELECT id * id * id * z FROM whole') == [0, 24, -54, 128]
        assert one('SELECT MAX(b) FROM whole') == [big] && one('SELECT MIN(b) * 3 FROM whole') == [-big * 3]
        assert refused('SELECT SUM(ABS(b)) * 3 FROM whole').contains('past what a sum in double') && refused('SELECT SUM(ABS(b)) FROM whole').contains('past what Xolve computes exactly')
        assert refused('SELECT id / 0 FROM whole').contains('division by 0')
        // an answer is refused, not a plan: whether it fits is in the files
        assert sql.explain('SELECT b * b FROM whole').contains('(b * b)')
    }

    /** a square root rounded once, to the bit, rather than the POWER(x, 0.5) Calcite makes of it */
    @Test
    void squareRoots() {
        def r = new Random(7)
        def rows = [[id: 0, d: -0d, f: 4f, b: 2L], [id: 1, d: Double.NEGATIVE_INFINITY, f: 0f, b: 49L], [id: 2, d: -1d, f: null, b: 0L]] + (3..<20_000).collect { [id: it, d: r.nextDouble() * 1e6, f: r.nextInt(7) ? (float) (r.nextFloat() * 100f) : null, b: r.nextLong() >>> 12] }
        write(dir.resolve('roots.parquet'), 'message f { required int32 id; required double d; optional float f; required int64 b; }', rows as List<Map<String, Object>>)
        def sql = new XolveSql().table('roots', dir.resolve('roots.parquet'))
        def got = sql.execute('SELECT id, SQRT(d), SQRT(f), SQRT(b), SQRT(id), SQRT(id * 0.25) FROM roots', new CpuBackend()).rows.toSorted { it[0] }
        rows.eachWithIndex { row, i ->
            def want = [Math.sqrt(row.d), row.f == null ? null : Math.sqrt((double) row.f), Math.sqrt((double) row.b), Math.sqrt(i), Math.sqrt(i / 4d)]
            want.eachWithIndex { v, k -> assert v == null ? got[i][k + 1] == null : Double.doubleToLongBits((double) got[i][k + 1]) == Double.doubleToLongBits((double) v), "$row: ${got[i]}, not $want" }
        }
        // over a constant, in a filter, over a GROUP BY's results, and in a subquery that is joined
        def one = { String q -> sql.execute(q, new CpuBackend()).rows }
        assert one('SELECT COUNT(*) FROM roots WHERE SQRT(d) > SQRT(250000.0)')[0][0] == rows.count { Math.sqrt(it.d) > 500d }
        assert one('SELECT SQRT(COUNT(*)) FROM roots WHERE id < 144') == [[12d]] && one('SELECT SQRT(2) FROM roots WHERE id = 5') == [[Math.sqrt(2d)]]
        assert one('SELECT a.id, b.s FROM roots a JOIN (SELECT id, SQRT(b) AS s FROM roots WHERE id < 2) b ON a.id = b.id').toSorted { it[0] } == [[0, Math.sqrt(2d)], [1, 7d]]
    }

    @Test
    void mathsCalcitesStandardHasNot() {
        write(dir.resolve('maths.parquet'), 'message f { required int32 id; optional float x; required double d; optional int32 sold (DATE); required int64 ts (TIMESTAMP(MICROS,false)); }',
                [[id: 5, x: 0.29f, d: 1000d, sold: 20_000, ts: 7_000_000L], [id: -7, x: null, d: 8d, sold: 20_500, ts: 9_000_000_001L], [id: 0, x: -7.5f, d: 0.29d, sold: null, ts: 8_000_000L]])
        def sql = new XolveSql().table('maths', dir.resolve('maths.parquet'))
        def one = { String e -> sql.execute("SELECT $e AS v FROM maths".toString(), new CpuBackend()).rows*.get(0) }
        assert one('GREATEST(id, 1)') == [5, 1, 1] && one('LEAST(id, 1, -3)') == [-3, -7, -3] && one('GREATEST(x, 0)') == [0.29f, null, 0f]       // NULL if one is
        assert one('GREATEST(x, d, 2)') == [1000d, null, 2d]
        assert one("GREATEST(sold, DATE '2025-01-01')") == [java.time.LocalDate.of(2025, 1, 1), java.time.LocalDate.ofEpochDay(20_500), null]
        def at = { long micros -> java.time.LocalDateTime.of(1970, 1, 1, 0, 0).plusNanos(micros * 1000) }
        assert one("GREATEST(ts, TIMESTAMP '1970-01-01 00:00:08')") == [at(8_000_000), at(9_000_000_001L), at(8_000_000)]
        assert one("LEAST(ts, TIMESTAMP '1970-01-01 00:00:08', TIMESTAMP '1970-01-01 00:00:07.5')") == [at(7_000_000), at(7_500_000), at(7_500_000)]
        // TRUNC goes by the number as written, though 0.29 is stored as a little less
        assert one('TRUNC(x, 2)') == [0.29f, null, -7.5f] && one('TRUNC(d, 2)') == [1000d, 8d, 0.29d] && one('TRUNC(x)') == [0f, null, -7f]
        assert one('MOD(x, 2)') == [0.29f, null, -1.5f] && one('MOD(id, 3)') == [2, -1, 0]                  // the sign of the first
        assert one('XOLVE_LOG(10, d)').take(1) == [3d] && one('XOLVE_LOG(2, d)')[1] == 3d
        assert sql.execute('SELECT SUM(d) / GREATEST(COUNT(*), 1) AS v FROM maths WHERE id > 100', new CpuBackend()).rows == [[null]]
        assert sql.execute('SELECT GREATEST(COUNT(*), 5) AS v, TRUNC(SUM(d), 1) AS t FROM maths', new CpuBackend()).rows == [[5L, 1008.2d]]
        assert one('MOD(5, id)') == [0, 5, null]
    }

    @Test
    void roundAndConcatWhereCalciteSaysNothingOrOtherwise() {
        write(dir.resolve('cents.parquet'), 'message f { required int32 k; required float x; optional binary a (UTF8); optional binary b (UTF8); }',
                [[k: 1, x: 1.005f, a: 'x', b: null], [k: 1, x: 12_345_678f, a: 'y', b: 'z'], [k: 1, x: 12_345_678f, a: null, b: 'w'], [k: 2, x: 0.375f, a: '日', b: '本']])
        def sql = new XolveSql().table('cents', dir.resolve('cents.parquet'))
        def one = { String q -> sql.execute(q.toString(), new CpuBackend()).rows }
        // the value as stored: 1.005 is a little under
        assert one('SELECT ROUND(x, 2) FROM cents')*.get(0) == [1.0f, 12_345_678f, 12_345_678f, 0.38f]
        assert one('SELECT ROUND(CAST(x AS DOUBLE), 2) FROM cents WHERE k = 2') == [[0.38d]]
        // a large total keeps its cents
        def total = one('SELECT k, SUM(x) AS s, ROUND(SUM(x), 2) AS r, ROUND(SUM(CAST(x AS DOUBLE)), 1) AS d FROM cents GROUP BY k ORDER BY k')
        assert total[0][2] == new BigDecimal(total[0][1] as double).setScale(2, java.math.RoundingMode.HALF_UP).doubleValue() && total[0][3] == 24_691_357.0d
        // CONCAT is ||: NULL where a part is
        assert one("SELECT CONCAT(a, b), CONCAT(a, '-', b), a || b, CONCAT('<', a, '>') FROM cents") == [[null, null, null, '<x>'], ['yz', 'y-z', 'yz', '<y>'], [null, null, null, null], ['日本', '日-本', '日本', '<日>']]
        def said = sql.explain("SELECT a || ', ' || b || '!' || '?' AS t FROM cents")
        assert said.contains("a || ', ' || b || '!?' AS")                        // one step, its constants together
    }

    /** constants in any script: Calcite's own default is ISO-8859-1, so plain Groovy says what's right */
    @Test
    void constantsInAnyScript() {
        def words = ['日本', '日本語', 'Ελλάδα', 'ça', 'Œuvre', '😀', 'plain', null, "it's 日本", 'Straße', '日', 'ÿ', 'Ā']
        write(dir.resolve('scripts.parquet'), 'message f { required int32 id; optional binary s (UTF8); }', words.withIndex().collect { w, int i -> [id: i, s: w] })
        def sql = new XolveSql().table('scripts', dir.resolve('scripts.parquet'))
        def ids = { String where -> sql.execute("SELECT id FROM scripts WHERE $where".toString(), new CpuBackend()).rows*.get(0) }
        def utf8 = { String s -> s.getBytes('UTF-8').collect { it & 0xff } }
        def below = { String a, String b -> def x = utf8(a), y = utf8(b); int i = 0; while (i < x.size() && i < y.size() && x[i] == y[i]) i++; i < x.size() && i < y.size() ? x[i] < y[i] : x.size() < y.size() }
        Map<String, Closure> cases = ["s = '日本'": { it == '日本' }, "'日本' = s": { it == '日本' }, "s <> '日本'": { it != '日本' }, "s IN ('Ελλάδα', '😀', 'ça', 'x')": { it in ['Ελλάδα', '😀', 'ça'] },
                 "s LIKE '日本%'": { it.startsWith('日本') }, "s NOT LIKE '%語'": { !it.endsWith('語') }, "s LIKE '日_'": { it == '日本' }, "s = 'it''s 日本'": { it == "it's 日本" },
                 "s = _UTF8'日本'": { it == '日本' }, "s = U&'\\65E5\\672C'": { it == '日本' }, "s = 'plain' AND s <> '日'": { it == 'plain' }, "s = '日本' AND s = '日本語'": { false },
                 "s < 'Ā'": { below(it, 'Ā') }, "s >= '日'": { !below(it, '日') }, "s BETWEEN 'ÿ' AND '日本'": { !below(it, 'ÿ') && !below('日本', it) },
                 "LOWER(s) = 'œuvre'": { it == 'Œuvre' }, "SUBSTRING(s FROM 1 FOR 1) = '日'": { it.startsWith('日') }, "TRIM(TRAILING '語' FROM s) = '日本'": { it in ['日本', '日本語'] },
                 "CASE WHEN s = '日本' THEN 1 ELSE 0 END = 1": { it == '日本' }, "'日本' = '日本'": { true }, "s = CAST('日本' AS VARCHAR(10))": { it == '日本' }]
        cases.each { String where, Closure keep ->
            assert ids(where) == words.findIndexValues { w -> w == null ? where == "'日本' = '日本'" : keep(w) }.collect { it as int }, where
        }
        assert sql.execute('SELECT s, COUNT(*) AS n FROM scripts GROUP BY s HAVING s = \'日本\'', new CpuBackend()).rows == [['日本', 1L]]
        assert sql.execute(XolveSql.bind('SELECT id FROM scripts WHERE s = ?', ['Ελλάδα']), new CpuBackend()).rows == [[2]]
        assert sql.execute("SELECT a.id, b.id FROM scripts a JOIN scripts b ON a.s = b.s WHERE b.s = '日本語'", new CpuBackend()).rows == [[1, 1]]
        // and what is said about a plan is as it was
        def said = sql.explain("SELECT s, CASE WHEN s = 'it''s _U' THEN 1 END AS c FROM scripts WHERE s = '日本' OR s LIKE 'ça%'")
        assert said.contains(", '日本')") && said.contains("'it''s _U'") && !said.contains('CHARACTER SET') && !said.contains('UTF')
    }

    @Test
    void refusalsSayWhy() {
        // strings beyond a column against constants: two string columns, a function of a string
        ['SELECT COUNT(*) FROM sales WHERE category = review': 'string comparison',
         "SELECT COUNT(*) FROM sales WHERE INITCAP(category) = 'Books'": 'INITCAP',
         'SELECT ROUND(price, region) FROM sales': 'constant whole number',
         'SELECT TRUNC(price, region) FROM sales': 'constant whole number',
         "SELECT category FROM sales GROUP BY category HAVING LOWER(category) = category": 'string comparison',
         'SELECT CAST(category AS CHAR(3)) FROM sales': 'padded with spaces',
         'SELECT id / 0 FROM sales': 'division by 0',
         'SELECT SUBSTRING(category FROM region) FROM sales': 'constant whole numbers',
         'SELECT SUBSTRING(category FROM 1 FOR -1) FROM sales': 'a length of -1',
         "SELECT TRIM(BOTH 'ab' FROM category) FROM sales": "one character, not 'ab'",
         'SELECT TRIM(BOTH review FROM category) FROM sales': 'has to be a constant',
         'SELECT a.id FROM sales a FULL JOIN regions b ON a.region = b.region': 'FULL join',
         'SELECT a.id FROM sales a JOIN regions b ON a.price = b.weight': 'integer and string keys',
         'SELECT a.id FROM sales a JOIN regions b ON a.price > b.weight': 'without an equality',
         // a scalar subquery compared with <, which Calcite makes a join with its one row: what to do instead
         'SELECT COUNT(*) FROM sales WHERE price > (SELECT AVG(price) FROM sales)': 'run the subquery on its own',
         "SELECT id FROM places WHERE ST_Contains(ST_GeomFromText('LINESTRING (0 0, 1 1)'), ST_Point(x, y))": 'POINT, POLYGON',
         'SELECT id FROM places WHERE ST_Contains(ST_Point(x, y), ST_Point(y, x))': 'constant geometry'].each { String sql, String why ->
            try {
                engine.execute(sql, new CpuBackend())
                assert false, "not refused: $sql"
            } catch (RexToXolve.Refused e) {
                assert e.message.contains(why), "$sql: ${e.message}"
            }
        }
    }
}
