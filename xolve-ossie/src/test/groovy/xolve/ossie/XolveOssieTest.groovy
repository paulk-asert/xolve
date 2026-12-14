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
package xolve.ossie

import xolve.Query
import xolve.io.ParquetFiles
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows

/** What Ossie's suite doesn't reach: more rows, computed fields, a chain of datasets, composite keys, data that breaks the model's claims. */
class XolveOssieTest {
    static final String MODEL = '''
version: 0.3.0.dev0
name: shop
datasets:
  - name: sales
    source: raw.sales
    primary_key: [id]
    fields:
      - {name: id, expression: {sql: s_id}}
      - {name: shop, expression: {sql: s_shop}}
      - {name: line, expression: {sql: s_line}}
      - {name: size, expression: {sql: s_size}}
      - {name: price, expression: {sql: s_price}}
      - {name: net, expression: {sql: s_price * 0.5}}
      - {name: cents, expression: {sql: s_cents}}
      - {name: day, expression: {sql: s_day}}
      - {name: month, expression: {sql: "DATE_TRUNC('month', s_day)"}}
      - {name: week, expression: {sql: "DATE_TRUNC('week', s_day)"}}
      - {name: year, expression: {sql: YEAR(s_day)}}
      - {name: weekday, expression: {sql: EXTRACT(DAYOFWEEK FROM s_day)}}
      - {name: due, expression: {sql: 'DATEADD(month, 1, s_day)'}}
      - {name: age, expression: {sql: "DATEDIFF(month, s_day, CAST('2026-02-01' AS DATE))"}}
      - {name: since, expression: {sql: 'DATEDIFF(day, s_day, CURRENT_DATE())'}}
      - {name: kind, expression: {sql: LOWER(s_kind)}}
      - {name: at, expression: {sql: s_at}}
      - {name: tag, expression: {sql: "CONCAT(LOWER(s_kind), '-', LEFT(s_kind, 1))"}}
      - {name: shout, expression: {sql: "UPPER(s_kind) || '!'"}}
      - {name: dollars, expression: {sql: 'ROUND(s_price, 0)'}}
      - {name: at_hour, expression: {sql: "DATE_TRUNC('hour', s_at)"}}
      - {name: at_day, expression: {sql: CAST(s_at AS DATE)}}
      - {name: at_month, expression: {sql: "DATE_TRUNC('month', s_at)"}}
      - {name: later, expression: {sql: 'DATEADD(minute, 90, s_at)'}}
      - {name: hour, expression: {sql: HOUR(s_at)}}
      - {name: seconds_in, expression: {sql: "DATEDIFF(second, TIMESTAMP '2023-10-05 00:00:00', s_at)"}}
      - {name: hours_ago, expression: {sql: 'DATEDIFF(hour, s_at, CURRENT_TIMESTAMP)'}}
      - {name: elsewhere, expression: {nonportable_dialects: [{dialect: SNOWFLAKE, sql: s_id}]}}
    metrics:
      - {name: revenue, expression: {sql: SUM(price)}}
      - {name: net_revenue, expression: {sql: SUM(net)}}
      - {name: all_cents, expression: {sql: SUM(cents)}}
      - {name: n, expression: {sql: COUNT(*)}}
      - {name: priced, expression: {sql: COUNT(price)}}
      - {name: mean_cents, expression: {sql: AVG(cents)}}
      - {name: cents_each, expression: {sql: SUM(cents) / COUNT(*)}}
      - {name: raw_price, expression: {sql: SUM(source.s_price)}}
      - {name: dear, expression: {sql: 'SUM(CASE WHEN price > 50 THEN price END)'}}
      - {name: shops, expression: {sql: COUNT(DISTINCT shop)}}
      - {name: sizes, expression: {sql: SUM(DISTINCT size)}}
      - {name: dear_shops, expression: {sql: COUNT(DISTINCT shop) FILTER (WHERE price > 99)}}
      - {name: dear_filtered, expression: {sql: SUM(price) FILTER (WHERE price > 99.5)}}
      - {name: dear_n, expression: {sql: COUNT(*) FILTER (WHERE price > 99.5)}}
      - {name: dear_shop_n, expression: {sql: COUNT(shop) FILTER (WHERE price > 99.5)}}
      - {name: dear_mean, expression: {sql: AVG(cents) FILTER (WHERE price > 99.5)}}
      - {name: middle, expression: {sql: MEDIAN(price)}}
      - {name: middle_dear, expression: {sql: MEDIAN(price) FILTER (WHERE price > 90)}}
      - {name: upper_quarter, expression: {sql: PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY cents)}}
      - {name: tenth_day, expression: {sql: PERCENTILE_DISC(0.1) WITHIN GROUP (ORDER BY day DESC)}}
      - {name: middle_of_middles, expression: {sql: (MEDIAN(price) + PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY price)) / 2}}
      - {name: middle_day, expression: {sql: MEDIAN(day)}}
      - {name: this_year, expression: {sql: COUNT(*) FILTER (WHERE YEAR(day) = YEAR(CURRENT_DATE))}}
      - {name: freshness, expression: {sql: 'DATEDIFF(day, MAX(day), CURRENT_DATE)'}}
      - {name: rounded, expression: {sql: 'ROUND(SUM(price), 1)'}}
      - {name: rounded_mean, expression: {sql: 'ROUND(AVG(cents) / 100, 2)'}}
      - {name: sum_of_rounded, expression: {sql: 'SUM(ROUND(price, 0))'}}
      - {name: over, expression: {sql: 'SUM(cents - 900000) - COUNT(*)'}}
      - {name: per_sale, expression: {sql: 'SUM(price) / GREATEST(COUNT(*), 1)'}}
      - {name: odd_cents, expression: {sql: 'SUM(cents % 2)'}}
      - {name: size_of, expression: {sql: 'TRUNC(LOG(10, SUM(cents)), 0)'}}
      - {name: growth, expression: {sql: 'POWER(EXP(LN(SUM(price))), 0.5) * SIGN(MIN(price) - 1000)'}}
      - {name: last_sale, expression: {sql: MAX(at)}}
      - {name: last_or_none, expression: {sql: "COALESCE(MAX(at), TIMESTAMP_NTZ '2000-01-01 00:00:00.5')"}}
      - {name: idle_minutes, expression: {sql: 'DATEDIFF(minute, MAX(at), CURRENT_TIMESTAMP())'}}
      - {name: as_of, expression: {sql: 'CASE WHEN COUNT(*) > 0 THEN CURRENT_TIMESTAMP END'}}
      - {name: last_second, expression: {sql: "DATE_PART('second', MAX(at))"}}
      - {name: days_open, expression: {sql: 'DATEDIFF(second, MIN(at), MAX(at)) / 86400.0'}}
      - {name: night, expression: {sql: COUNT(*) FILTER (WHERE EXTRACT(HOUR FROM at) < 6)}}
      - {name: first_tenth, expression: {sql: PERCENTILE_DISC(0.1) WITHIN GROUP (ORDER BY at)}}
      - {name: moments, expression: {sql: COUNT(DISTINCT at)}}
      - {name: spread, expression: {sql: STDDEV(price)}}
      - {name: cents_pop, expression: {sql: VAR_POP(cents)}}
      - {name: dear_spread, expression: {sql: STDDEV_POP(cents) FILTER (WHERE price > 90)}}
      - {name: relative_spread, expression: {sql: STDDEV_SAMP(price) / AVG(price)}}
      - {name: weekend, expression: {sql: COUNT(*) FILTER (WHERE EXTRACT(DAYOFWEEK FROM day) > 5)}}
      - {name: pairs, expression: {sql: 'COUNT(DISTINCT shop, line)'}}
      - {name: foreign, expression: {nonportable_dialects: [{dialect: SNOWFLAKE, sql: SUM(x)}]}}
  - name: shops
    source: raw.shops
    primary_key: [id]
    fields:
      - {name: id, expression: {sql: h_id}}
      - {name: city, expression: {sql: h_city}}
      - {name: name, expression: {sql: h_name}}
      - {name: rank, expression: {sql: 'COALESCE(h_rank, 7.5)'}}
  - name: cities
    source: raw.cities
    fields:
      - {name: id, expression: {sql: c_id}}
      - {name: country, expression: {sql: c_country}}
  - name: products
    source: raw.products
    fields:
      - {name: line, expression: {sql: p_line}}
      - {name: size, expression: {sql: p_size}}
      - {name: label, expression: {sql: p_label}}
  - name: refunds
    source: raw.refunds
    fields:
      - {name: shop, expression: {sql: r_shop}}
      - {name: line, expression: {sql: r_line}}
      - {name: amount, expression: {sql: r_amount}}
      - {name: cents, expression: {sql: r_cents}}
      - {name: reason, expression: {sql: r_reason}}
    metrics:
      - {name: total, expression: {sql: SUM(amount)}}
      - {name: n, expression: {sql: COUNT(*)}}
      - {name: reasons, expression: {sql: COUNT(DISTINCT reason)}}
      - {name: amounts, expression: {sql: COUNT(DISTINCT amount)}}
      - {name: cents_or_none, expression: {sql: 'COALESCE(SUM(cents), 0)'}}
relationships:
  - {name: refund_shop, from: refunds, to: shops, from_columns: [shop], to_columns: [id]}
  - {name: sales_shop, from: sales, to: shops, from_columns: [shop], to_columns: [id]}
  - {name: shop_city, from: shops, to: cities, from_columns: [city], to_columns: [id]}
  - {name: sales_product, from: sales, to: products, from_columns: [line, size], to_columns: [line, size]}
metrics:
  - {name: revenue_per_sale, expression: {sql: AGG(sales.revenue) / COUNT(sales.id)}}
  - {name: refund_rate, expression: {sql: 'COALESCE(AGG(refunds.total), 0) / AGG(sales.revenue)'}}
  - {name: rows, expression: {sql: 'CASE WHEN COUNT(refunds.shop) > 100 THEN COUNT(refunds.shop) ELSE AGG(refunds.n) END'}}
  - {name: shops_per_reason, expression: {sql: COUNT(DISTINCT sales.shop) / COUNT(DISTINCT refunds.reason)}}
'''
    static final int ROWS = 20_000
    static final java.time.LocalDateTime FIRST = java.time.LocalDateTime.of(2023, 10, 5, 21, 17, 3, 250_001_000)
    static List<Map<String, Object>> sales, shops, cities, products, refunds
    static Map<String, Path> tables = [:]
    @TempDir static Path dir

    @BeforeAll
    static void data() {
        def r = new Random(7)
        cities = (0..<5).collect { [c_id: it, c_country: "country${it % 3}".toString()] }
        // shop 9 has no city, shop 8's isn't in cities; shop 10 and 11 are sold from but unknown
        shops = (0..<10).collect { [h_id: it, h_city: it == 9 ? null : it == 8 ? 99 : it % 5, h_name: "shop$it".toString(), h_rank: it % 4 == 0 ? null : it as double] }
        products = [(0..<4), (0..<3)].combinations().collect { int l, int z -> [p_line: l, p_size: z, p_label: "p$l-$z".toString()] }
        sales = (0..<ROWS).collect {
            [s_day: r.nextInt(30) == 0 ? null : (int) java.time.LocalDate.of(2023, 10, 5).plusDays(r.nextInt(900)).toEpochDay(), s_kind: r.nextInt(25) == 0 ? null : ['Web', 'WEB', 'web', 'Store', 'straße', 'STRASSE'][r.nextInt(6)],
             s_id: it, s_shop: r.nextInt(50) == 0 ? null : r.nextInt(12), s_line: r.nextInt(5), s_size: r.nextInt(3),
             s_at: it % 29 == 3 ? null : xolve.expr.TimeFn.micros(FIRST.plus(it * 3_877_123_457L, java.time.temporal.ChronoUnit.MICROS)),
             s_price: r.nextInt(20) == 0 ? null : (r.nextInt(10000) / 100f) as float, s_cents: 900_000 + r.nextInt(200_000)]
        }
        // shops 5 to 12: 0 to 4 have none, 12 isn't sold from; amounts of 0.0 and -0.0
        refunds = (0..<3000).collect {
            [r_shop: r.nextInt(40) == 0 ? null : 5 + r.nextInt(8), r_line: r.nextInt(5), r_amount: it % 50 == 0 ? (it % 100 == 0 ? 0d : -0d) : r.nextInt(400) / 4d,
             r_cents: 2_000_000_000 - it, r_reason: r.nextInt(9) == 0 ? null : "reason${r.nextInt(6)}".toString()]
        }
        save('raw.refunds', 'optional int32 r_shop; required int32 r_line; required double r_amount; required int32 r_cents; optional binary r_reason (UTF8);', refunds)
        save('raw.cities', 'required int32 c_id; required binary c_country (UTF8);', cities)
        save('raw.shops', 'required int32 h_id; optional int32 h_city; required binary h_name (UTF8); optional double h_rank;', shops)
        save('raw.products', 'required int32 p_line; required int32 p_size; required binary p_label (UTF8);', products)
        save('raw.sales', 'required int32 s_id; optional int32 s_shop; required int32 s_line; required int32 s_size; optional float s_price; required int32 s_cents; optional int32 s_day (DATE); optional binary s_kind (UTF8); optional int64 s_at (TIMESTAMP(MICROS,false));', sales)
    }

    static Path save(String name, String columns, List<Map<String, Object>> rows, String file = name) {
        tables[file] = ParquetFiles.write(dir.resolve("${file}.parquet"), ParquetFiles.schema("message t { $columns }"), rows.iterator())
    }

    static XolveOssie shop(Map<String, String> instead = [:]) {
        def ossie = new XolveOssie(OssieModel.parse(MODEL))
        ossie.backend = Query.backend('cpu')
        ['raw.sales', 'raw.shops', 'raw.cities', 'raw.products', 'raw.refunds'].each { ossie.table(it, tables[instead[it] ?: it]) }
        ossie
    }

    /** the same question of plain Groovy maps */
    static void check(Map q, Closure<Boolean> filter = { true }, Closure<List> key, List<Closure> metrics) {
        def a = shop().query(q)
        def groups = sales.collect { s ->
            def h = shops.find { it.h_id == s.s_shop }
            [s: s, h: h, c: h == null ? null : cities.find { it.c_id == h.h_city }, p: products.find { it.p_line == s.s_line && it.p_size == s.s_size }]
        }.findAll(filter).groupBy(key)
        assert a.rows.size() == groups.size()
        int k = a.columns.size() - metrics.size()
        a.rows.each { row ->
            def g = groups[row.take(k).collect { it instanceof Long ? it.intValue() : it }]          // EXTRACT is a BIGINT
            assert g != null: "no group ${row.take(k)}"
            metrics.eachWithIndex { Closure m, int i ->
                def want = m(g*.s), got = row[k + i]
                assert (want == null && got == null) || Math.abs((want as double) - (got as double)) <= 1e-9 * Math.abs(want as double): "$row, not $want"
            }
        }
    }

    /** not `as double`, which takes a float through its decimal text */
    static Double sum(List values) { def v = values.findAll { it != null }; v ? v.sum { (double) it } : null }

    @Test
    void groupsAndSumsOverMoreRows() {
        check([dimensions: ['shops.name'], metrics: ['sales.revenue', 'sales.n', 'sales.priced', 'sales.net_revenue', 'sales.raw_price', 'sales.dear', 'revenue_per_sale']],
                { [it.h?.h_name] },
                [{ sum(it*.s_price) }, { it.size() }, { it.count { it.s_price != null } }, { sum(it*.s_price) / 2 }, { sum(it*.s_price) },
                 { sum(it*.s_price.findAll { it != null && it > 50 }) }, { sum(it*.s_price) / it.size() }])
    }

    /** the JSON result binding's names, for a model and queries that spell them in several ways */
    @Test
    void namesInTheJsonForm(@TempDir Path other) {
        def model = OssieModel.parse('''
version: 0.3.0.dev0
name: lines
datasets:
  - name: '"Order Lines"'
    source: lines
    fields:
      - {name: '"day sent"', expression: {sql: d}}
      - {name: '"KIND"', expression: {sql: k}}
    metrics:
      - {name: total, expression: {sql: SUM(source.n)}}
''')
        def file = ParquetFiles.write(other.resolve('lines.parquet'), ParquetFiles.schema('message t { required int32 d (DATE); required binary k (UTF8); required int32 n; }'),
                [[d: 20_000, k: 'a', n: 1], [d: 20_000, k: 'a', n: 2]].iterator())
        def ossie = new XolveOssie(model).table('lines', file)
        ossie.backend = Query.backend('cpu')
        // quotes only where a name needs them, the model's spelling whatever the query's, and a date as text
        assert ossie.json([dimensions: ['"Order Lines"."day sent"', '"Order Lines".kind'], metrics: ['"Order Lines".TOTAL', [metric: '"Order Lines".total', alias: 'Sum']]]) == [
                columns: [[name: '"Order Lines"."day sent"', expression: '"Order Lines"."day sent"', sql_name: 'day sent'], [name: '"Order Lines".KIND', expression: '"Order Lines".KIND', sql_name: 'KIND'],
                          [name: '"Order Lines".total', expression: '"Order Lines".total', sql_name: 'total'], [name: 'Sum', expression: '"Order Lines".total', sql_name: 'Sum']],
                rows   : [['"Order Lines"."day sent"': '2024-10-04', '"Order Lines".KIND': 'a', '"Order Lines".total': 3, 'Sum': 3]]]
        // the same as identifiers, though not as written; and the same as written, though not as identifiers
        [['Amount', 'amount'], ['x', '"X"'], ['x', '"x"']].each { List<String> two ->
            def e = assertThrows(OssieException) { ossie.json([metrics: two.collect { [metric: '"Order Lines".total', alias: it] }]) }
            assert e.code == 'E_NAME_COLLISION' && e.message.contains('columns 1 and 2') : two
        }
        def quoted = assertThrows(OssieException) { ossie.json([dimensions: ['"Order Lines".kind'], metrics: ['"Order Lines".total', [metric: '"Order Lines".total', alias: '"""Order Lines"".total"']]]) }
        assert quoted.code == 'E_NAME_COLLISION' && quoted.message.contains('columns 2 and 3')
    }

    @Test
    void throughAChainOfDatasetsAndACompositeKey() {
        check([dimensions: ['cities.country', 'products.label'], metrics: ['sales.n', 'sales.revenue']],
                { [it.c?.c_country, it.p?.p_label] }, [{ it.size() }, { sum(it*.s_price) }])
    }

    @Test
    void aFilterOnAnotherDatasetDropsRowsWithoutAMatch() {
        check([dimensions: ['shops.name'], metrics: ['sales.n'], filters: ["cities.country <> 'country1'"]],
                { it.c != null && it.c.c_country != 'country1' }, { [it.h?.h_name] }, [{ it.size() }])
        check([dimensions: ['shops.name'], metrics: ['sales.n'], filters: ['cities.id IS DISTINCT FROM 1']],
                { it.c?.c_id != 1 }, { [it.h?.h_name] }, [{ it.size() }])
        check([dimensions: ['shops.name'], metrics: ['sales.n'], filters: ['NOT (cities.id IS NOT DISTINCT FROM 1)']],
                { it.c?.c_id != 1 }, { [it.h?.h_name] }, [{ it.size() }])
    }

    @Test
    void aComputedFieldOfARowWithNoMatchIsNull() {
        // COALESCE(h_rank, 7.5) is 7.5 for a shop with no rank, but NULL for a sale with no shop
        check([metrics: ['sales.n'], filters: ['shops.rank = 7.5']], { it.h != null && it.h.h_rank == null }, { [] }, [{ it.size() }])
        check([metrics: ['sales.n'], filters: ['shops.rank IS NULL']], { it.h == null }, { [] }, [{ it.size() }])
    }

    @Test
    void integersAddAndDivideAsOssieSays() {
        assert sales.sum { it.s_cents as long } > Integer.MAX_VALUE
        // past an INTEGER, and a quotient and a mean that keep their fractions
        check([metrics: ['sales.all_cents', 'sales.cents_each', 'sales.mean_cents']], { [] },
                [{ it.sum { it.s_cents as long } }, { (it.sum { it.s_cents as long } as double) / it.size() }, { (it.sum { it.s_cents as long } as double) / it.size() }])
    }

    @Test
    void filterLeavesRowsOutOfAnAggregateButKeepsTheGroup() {
        def dear = { List<Map> rows -> rows.findAll { it.s_price != null && it.s_price > 99.5 } }
        // by product and shop some groups have nothing so dear: they stay, with NULL, 0, 0 and NULL
        check([dimensions: ['products.label', 'shops.name'], metrics: ['sales.dear_filtered', 'sales.dear_n', 'sales.dear_shop_n', 'sales.dear_mean']],
                { [it.p?.p_label, it.h?.h_name] }, [{ sum(dear(it)*.s_price) }, { dear(it).size() }, { dear(it).count { it.s_shop != null } },
                 { def d = dear(it); d ? (d.sum { it.s_cents as long } as double) / d.size() : null }])
        def groups = sales.groupBy { [it.s_shop, it.s_line, it.s_size] }
        assert groups.values().any { !dear(it) } && groups.values().any { dear(it) }
    }

    static java.time.LocalDate day(Map s) { s.s_day == null ? null : java.time.LocalDate.ofEpochDay((int) s.s_day) }

    @Test
    void datesAsOssieHasThem() {
        def n = [{ it.size() }]
        check([dimensions: ['sales.month', 'sales.year'], metrics: ['sales.n', 'sales.weekend']], { [day(it.s)?.withDayOfMonth(1), day(it.s)?.year] },
                [{ it.size() }, { it.count { day(it)?.dayOfWeek?.value > 5 } }])
        check([dimensions: ['sales.week', 'sales.weekday'], metrics: ['sales.n']], { [day(it.s)?.with(java.time.DayOfWeek.MONDAY), day(it.s)?.dayOfWeek?.value] }, n)
        check([dimensions: ['sales.due'], metrics: ['sales.n']], { [day(it.s)?.plusMonths(1)] }, n)            // 31 January's is the last of February
        check([dimensions: ['sales.age'], metrics: ['sales.n']], { def d = day(it.s); [d == null ? null : (2026 - d.year) * 12 + 2 - d.monthValue] }, n)
        check([metrics: ['sales.n'], filters: ["sales.day >= DATE '2024-02-29' AND sales.day < DATEADD(year, 1, DATE '2024-02-29') AND MONTH(sales.day) = 2"]],
                { def d = day(it.s); d != null && d >= java.time.LocalDate.of(2024, 2, 29) && d < java.time.LocalDate.of(2025, 2, 28) && d.monthValue == 2 }, { [] }, n)
    }

    static java.time.LocalDateTime at(Map s) { s.s_at == null ? null : xolve.expr.TimeFn.dateTime((long) s.s_at) }

    @Test
    void timestampsAsOssieHasThem() {
        def n = [{ it.size() }], hours = java.time.temporal.ChronoUnit.HOURS, days = java.time.temporal.ChronoUnit.DAYS, seconds = java.time.temporal.ChronoUnit.SECONDS
        def few = ["sales.at < TIMESTAMP '2023-12-01 00:00:00'"], isFew = { at(it.s) != null && at(it.s) < java.time.LocalDateTime.of(2023, 12, 1, 0, 0) }
        check([dimensions: ['sales.at', 'sales.later'], metrics: ['sales.n'], filters: few], isFew, { [at(it.s), at(it.s)?.plusMinutes(90)] }, n)
        check([dimensions: ['sales.at_hour', 'sales.hour'], metrics: ['sales.n'], filters: few], isFew, { [at(it.s)?.truncatedTo(hours), at(it.s)?.hour] }, n)
        check([dimensions: ['sales.at_month', 'sales.hour'], metrics: ['sales.n', 'sales.night']], { [at(it.s)?.withDayOfMonth(1)?.truncatedTo(days), at(it.s)?.hour] }, [{ it.size() }, { it.count { at(it) != null && at(it).hour < 6 } }])
        check([dimensions: ['sales.at_day'], metrics: ['sales.n']], { [at(it.s)?.toLocalDate()] }, n)
        check([metrics: ['sales.n'], filters: ['sales.seconds_in BETWEEN 100000 AND 9000000']],
                { def t = at(it.s); t != null && seconds.between(java.time.LocalDateTime.of(2023, 10, 5, 0, 0), t.truncatedTo(seconds)).intValue() in 100_000..9_000_000 }, { [] }, n)
        // the ways to write one; TIMESTAMP and TIMESTAMP_NTZ are the same
        def cut = java.time.LocalDateTime.of(2024, 1, 15, 10, 30), after = sales.count { at(it) != null && at(it) >= cut } as long
        ["TIMESTAMP '2024-01-15 10:30:00'", "TIMESTAMP_NTZ '2024-01-15 10:30:00'", "TIMESTAMP_NTZ '2024-01-15T10:30'", "CAST('2024-01-15 10:30:00' AS TIMESTAMP_NTZ)", "CAST('2024-01-15 10:30:00.000' AS timestamp)",
         "TO_TIMESTAMP('2024-01-15 10:30:00')", "DATEADD(hour, 10, DATEADD(minute, 30, CAST(DATE '2024-01-15' AS TIMESTAMP)))", "DATEADD(minute, 630, TO_TIMESTAMP('2024-01-15'))"].each { String t ->
            assert shop().query(metrics: ['sales.n'], filters: ["sales.at >= $t".toString()]).rows == [[after]], t
        }
        def exact = at(sales[1000])
        assert exact.nano % 1_000_000 != 0 && shop().query(metrics: ['sales.n'], filters: ["sales.at = TIMESTAMP '${exact.toString().replace('T', ' ')}'".toString()]).rows == [[1L]]

        def all = sales.collect { at(it) }.findAll { it != null }.sort()
        def row = shop().query(metrics: ['sales.last_sale', 'sales.last_or_none', 'sales.first_tenth', 'sales.moments', 'sales.last_second', 'sales.days_open']).rows[0]        // from several queries
        double open = seconds.between(all[0].truncatedTo(seconds), all[-1].truncatedTo(seconds)) / 86400d
        assert row.take(5) == [all[-1], all[-1], all[(int) Math.ceil(all.size() / 10) - 1], all.size() as long, all[-1].second as long] && Math.abs(row[5] - open) < 1e-9
        assert shop().query(metrics: ['sales.last_sale', 'sales.last_or_none', 'sales.last_second']).rows == [[all[-1], all[-1], all[-1].second as long]]                        // and from one
        [['sales.last_sale', 'sales.last_or_none'], ['sales.last_sale', 'sales.last_or_none', 'sales.moments']].each { List<String> m ->
            assert shop().query(metrics: m, filters: ['FALSE']).rows[0].take(2) == [null, java.time.LocalDateTime.of(2000, 1, 1, 0, 0, 0, 500_000_000)]
        }
    }

    @Test
    void nowHasItsMicroseconds() {
        def ossie = shop(), now = java.time.Instant.parse('2025-03-10T13:59:59.123456789Z')
        ossie.sql.clock(java.time.Clock.fixed(now, java.time.ZoneId.of('Australia/Brisbane')))
        def local = java.time.LocalDateTime.of(2025, 3, 10, 23, 59, 59, 123_456_000)           // in the session's time zone
        assert ossie.query(metrics: ['sales.as_of']).rows == [[local]] && ossie.query(metrics: ['sales.as_of', 'sales.shops']).rows[0][0] == local
    }

    @Test
    void whatIsntClearAboutTimesIsDeclined() {
        ["TIMESTAMP '2024-01-15 10:30:00Z' > sales.at", "CAST('2024-01-15 10:30:00+02:00' AS TIMESTAMP) > sales.at", "TIMESTAMP '15/01/2024' > sales.at", "TIMESTAMP '2024-01-15 10:30:00.1234567' > sales.at",
         'EXTRACT(MILLISECOND FROM sales.at) > 5', 'EXTRACT(WEEK FROM sales.at) = 5', 'CURRENT_TIME IS NOT NULL', "TIME '10:30:00' IS NOT NULL", "TIME '2024-01-15' < sales.at", 'HOUR(sales.day) = 5', "DATE_TRUNC('hour', sales.day) = DATE '2024-01-15'",
         'DATEADD(hour, 1, sales.day) > sales.at', "TRY_CAST('2024-01-15 10:30:00' AS TIMESTAMP) > sales.at", "TO_TIMESTAMP('2024', 'YYYY') > sales.at", 'CAST(sales.kind AS TIMESTAMP) > sales.at'].each { String f ->
            assert assertThrows(OssieException, { shop().query(metrics: ['sales.n'], filters: [f]) }, f).code == OssieException.DECLINED, f
        }
    }

    @Test
    void currentDateIsOneDayForAQuestion() {
        def ossie = shop()
        // two seconds on at each reading, from just before midnight
        def today = java.time.LocalDate.of(2025, 3, 10)
        def now = [java.time.Instant.parse('2025-03-10T23:59:59Z')]
        def ticking = new java.time.Clock() {
            java.time.ZoneId getZone() { java.time.ZoneOffset.UTC }
            java.time.Clock withZone(java.time.ZoneId z) { this }
            java.time.Instant instant() { def t = now[0]; now[0] = t.plusSeconds(2); t }
        }
        def ask = { Map q -> now[0] = java.time.Instant.parse('2025-03-10T23:59:59Z'); ossie.sql.clock(ticking); ossie.query(q).rows }
        def days = sales.collect { day(it) }.findAll { it != null }
        def since = { java.time.temporal.ChronoUnit.DAYS.between(it, today) as int }
        assert ask(metrics: ['sales.n'], filters: ['sales.since >= 0 AND sales.since < 30']) == [[days.count { since(it) in 0..<30 } as long]]
        assert ask(metrics: ['sales.this_year', 'sales.freshness']) == [[days.count { it.year == 2025 } as long, since(days.max())]]
        // the time to the microsecond, once for a question, whether one query answers it or several
        def moment = java.time.LocalDateTime.of(2025, 3, 10, 23, 59, 59), times = sales.collect { at(it) }.findAll { it != null }
        def idle = { java.time.temporal.ChronoUnit.MINUTES.between(times.max().truncatedTo(java.time.temporal.ChronoUnit.MINUTES), moment.truncatedTo(java.time.temporal.ChronoUnit.MINUTES)) as int }
        assert ask(metrics: ['sales.n'], filters: ['sales.hours_ago BETWEEN 0 AND 47']) == [[times.count { def h = java.time.temporal.ChronoUnit.HOURS; h.between(it.truncatedTo(h), moment.truncatedTo(h)).intValue() in 0..47 } as long]]
        assert ask(metrics: ['sales.n'], filters: ['sales.at <= CURRENT_TIMESTAMP']) == [[times.count { it <= moment } as long]]
        assert ask(metrics: ['sales.idle_minutes'])[0][0] == idle() && ask(metrics: ['sales.idle_minutes', 'sales.shops'])[0][0] == idle()
        // with a COUNT(DISTINCT ...) the metrics come from two SQL queries, then are put together here
        assert ask(metrics: ['sales.this_year', 'sales.freshness', 'sales.shops']) == [[days.count { it.year == 2025 } as long, since(days.max()), sales*.s_shop.findAll { it != null }.unique().size() as long]]
    }

    @Test
    void aStringInLowerCase() {
        check([dimensions: ['sales.kind'], metrics: ['sales.n']], { [it.s.s_kind?.toLowerCase(Locale.ROOT)] }, [{ it.size() }])
        check([metrics: ['sales.n'], filters: ["sales.kind = 'web' OR UPPER(sales.kind) = 'STRASSE'"]], { it.s.s_kind?.toLowerCase(Locale.ROOT) in ['web', 'straße', 'strasse'] }, { [] }, [{ it.size() }])
    }

    @Test
    void standardDeviationsAndVariances() {
        def variance = { List v, int less -> def x = v.findAll { it != null }.collect { (double) it }; if (x.size() <= less) return null; double m = x.sum() / x.size(); x.sum { (it - m) * (it - m) } / (x.size() - less) }
        def root = { Double v -> v == null ? null : Math.sqrt(v) }
        def spread = { root(variance(it*.s_price, 1)) }, pop = { variance(it*.s_cents, 0) }, dear = { root(variance(it.findAll { r -> r.s_price != null && r.s_price > 90f }*.s_cents, 0)) }
        def relative = { def p = it*.s_price.findAll { x -> x != null }; def s = spread(it); s == null ? null : s / (sum(p) / p.size()) }
        check([dimensions: ['shops.name'], metrics: ['sales.spread', 'sales.cents_pop', 'sales.dear_spread', 'sales.relative_spread']], { [it.h?.h_name] }, [spread, pop, dear, relative])
        // with a DISTINCT beside it the metrics come from two queries
        check([metrics: ['sales.spread', 'sales.shops']], { [] }, [spread, { it*.s_shop.findAll { x -> x != null }.unique().size() }])
        def none = shop().query(metrics: ['sales.spread', 'sales.cents_pop'], filters: ['sales.id = 5']).rows
        assert none[0][0] == null && none[0][1] == 0d             // one sale: no spread to estimate, and none in it
    }

    @Test
    void roundingAndJoinedStrings() {
        def round = { Double v, int d -> v == null ? null : new BigDecimal(v).setScale(d, java.math.RoundingMode.HALF_UP).doubleValue() }
        def metrics = [{ round(sum(it*.s_price), 1) }, { round((double) it.sum { r -> (double) r.s_cents } / it.size() / 100d, 2) }, { sum(it.collect { r -> r.s_price == null ? null : round((double) r.s_price, 0) }) }]
        check([dimensions: ['shops.name'], metrics: ['sales.rounded', 'sales.rounded_mean', 'sales.sum_of_rounded']], { [it.h?.h_name] }, metrics)
        check([dimensions: ['shops.name'], metrics: ['sales.rounded', 'sales.rounded_mean', 'sales.sum_of_rounded', 'sales.moments']], { [it.h?.h_name] }, metrics + [{ it*.s_at.findAll { x -> x != null }.unique().size() }])   // two queries
        def n = [{ it.size() }]
        check([dimensions: ['sales.tag', 'sales.shout'], metrics: ['sales.n']], { def k = it.s.s_kind; k == null ? [null, null] : [k.toLowerCase(Locale.ROOT) + '-' + k.take(1), k.toUpperCase(Locale.ROOT) + '!'] }, n)
        check([metrics: ['sales.n'], filters: ["shops.name || '!' = 'shop3!'"]], { it.h?.h_name == 'shop3' }, { [] }, n)
        check([metrics: ['sales.n'], filters: ['sales.dollars BETWEEN 50 AND 60']], { it.s.s_price != null && round((double) it.s.s_price, 0) >= 50d && round((double) it.s.s_price, 0) <= 60d }, { [] }, n)
        ["ROUND(sales.price, sales.shop) = 5", "CONCAT(sales.kind, sales.price) = 'x'", "sales.price || 'x' = 'x'"].each { String f ->
            assert assertThrows(OssieException, { shop().query(metrics: ['sales.n'], filters: [f]) }, f).code == OssieException.DECLINED, f
        }
    }

    @Test
    void mathsAsOssieHasIt() {
        def metrics = [{ sum(it*.s_price) / it.size() }, { it.sum { r -> r.s_cents % 2 } }, { Math.floor(Math.log10(it.sum { r -> (double) r.s_cents })) }, { 0 - Math.sqrt(sum(it*.s_price)) }]
        check([dimensions: ['shops.name'], metrics: ['sales.over']], { [it.h?.h_name] }, [{ it.sum { r -> r.s_cents - 900_000 } - it.size() }])
        def names = ['sales.per_sale', 'sales.odd_cents', 'sales.size_of', 'sales.growth']
        check([dimensions: ['shops.name'], metrics: names], { [it.h?.h_name] }, metrics)
        check([dimensions: ['shops.name'], metrics: names + 'sales.moments'], { [it.h?.h_name] }, metrics + [{ it*.s_at.findAll { x -> x != null }.unique().size() }])   // two queries
        def price = { it.s.s_price == null ? null : (double) it.s.s_price }
        Map<String, Closure> filters = ['MOD(sales.id, 10) = 3': { it.s.s_id % 10 == 3 }, 'sales.id % 10 = 3': { it.s.s_id % 10 == 3 }, 'TRUNC(sales.price, -1) = 40': { price(it) != null && (int) (price(it) / 10) == 4 },
                'TRUNCATE(sales.price / 10) = 4': { price(it) != null && (int) (price(it) / 10) == 4 }, 'SIGN(sales.price - 50) < 0': { price(it) != null && price(it) < 50 }, 'ABS(sales.id) < 100 AND SIGN(sales.id) = 1': { it.s.s_id in 1..99 }, 'sales.id - 100 < sales.cents - 900000': { it.s.s_id - 100 < it.s.s_cents - 900_000 },
                'sales.id * 2 + 1 > 30000': { it.s.s_id * 2 + 1 > 30_000 }, 'sales.cents / 100 < 9500': { it.s.s_cents < 950_000 }, 'CAST(sales.cents * 0.01 AS DECIMAL(10, 1)) >= 9500.5': { it.s.s_cents >= 950_045 }, 'CAST(sales.price AS NUMERIC(5, 0)) = 50': { price(it) != null && price(it) >= 49.5 && price(it) < 50.5 },
                'sales.cents * 0.01 <= 9500.005': { it.s.s_cents <= 950_000 }, 'CAST(sales.price AS INTEGER) = 50': { price(it) != null && price(it) >= 49.5 && price(it) < 50.5 }, "CAST(sales.id AS VARCHAR) LIKE '%77'": { it.s.s_id % 100 == 77 }, "CAST(sales.id AS STRING) || '!' = '77!'": { it.s.s_id == 77 },
                'LOG10(sales.price) > 1.5': { price(it) != null && Math.log10(price(it)) > 1.5 },
                'LEAST(sales.price, 50, sales.id) = 50': { price(it) != null && price(it) >= 50 && it.s.s_id >= 50 }, 'SIN(RADIANS(sales.price)) > 0.5': { price(it) != null && Math.sin(Math.toRadians(price(it))) > 0.5 },
                'DEGREES(ATAN2(sales.price, 50)) > 45': { price(it) != null && price(it) > 50 }, 'sales.price > PI() * 10': { price(it) != null && price(it) > Math.PI * 10 }, 'LOG(2, sales.cents) < 19.8': { Math.log(it.s.s_cents) / Math.log(2) < 19.8 }]
        filters.each { String f, Closure keep -> check([metrics: ['sales.n'], filters: [f]], keep, { [] }, [{ it.size() }]) }
        // strings by their bytes, as everywhere: 'web' is after 'straße', and both after 'store'
        check([metrics: ['sales.n'], filters: ["LEAST(sales.kind, 'strasse') = 'strasse'"]], { it.s.s_kind != null && !(it.s.s_kind.toLowerCase(Locale.ROOT) in ['store']) }, { [] }, [{ it.size() }])
        assert assertThrows(OssieException) { shop().query(metrics: ['sales.n'], filters: ['TRUNC(sales.price, sales.shop) = 5']) }.code == OssieException.DECLINED
    }

    @Test
    void partsOfStrings() {
        ['LEFT(sales.kind, 2)': { it.take(2) }, 'SUBSTRING(sales.kind, 2, 2)': { it.length() < 2 ? '' : it.substring(1, Math.min(3, it.length())) }, 'SUBSTRING(sales.kind, 3)': { it.length() < 3 ? '' : it.substring(2) },
         'TRIM(sales.kind)': { it.trim() }, 'LTRIM(sales.kind)': { it.stripLeading() }, 'RTRIM(sales.kind)': { it.stripTrailing() },
         'RIGHT(sales.kind, 2)': { it.drop(Math.max(0, it.length() - 2)) }, "REPLACE(sales.kind, 'e', 'E-')": { it.replace('e', 'E-') }, "SPLIT_PART(sales.kind, 'e', 1)": { it.split('e', -1)[0] }, "SPLIT_PART(sales.kind, 'e', 2)": { def p = it.split('e', -1); p.size() > 1 ? p[1] : '' }].each { String e, Closure f ->
            check([metrics: ['sales.n'], filters: ["$e = '${f('web')}'".toString()]], { it.s.s_kind != null && f(it.s.s_kind.toLowerCase(Locale.ROOT)) == f('web') }, { [] }, [{ it.size() }])
        }
        check([metrics: ['sales.n'], filters: ['LENGTH(sales.kind) > 3']], { it.s.s_kind != null && it.s.s_kind.toLowerCase(Locale.ROOT).length() > 3 }, { [] }, [{ it.size() }])
        Map<String, Closure> tests = ["POSITION('e' IN sales.kind) = 2": { it.indexOf('e') == 1 }, "CHARINDEX('r', sales.kind) > 2": { it.indexOf('r') >= 2 }, "CONTAINS(sales.kind, 'tr')": { it.contains('tr') }, "NOT CONTAINS(sales.kind, 'e')": { !it.contains('e') },
                "CONTAINS(sales.kind, '%')": { false }, "STARTSWITH(sales.kind, 'st')": { it.startsWith('st') }, "ENDSWITH(sales.kind, 'e')": { it.endsWith('e') }, "sales.kind ILIKE 'ST%E'": { it.startsWith('st') && it.endsWith('e') }, "sales.kind NOT ILIKE '%E%'": { !it.contains('e') },
                "REGEXP_LIKE(sales.kind, 't[or]')": { it.contains('to') || it.contains('tr') }, "REGEXP_LIKE(sales.kind, '^(w|s).{2}\$')": { it.length() == 3 && it[0] in ['w', 's'] }]
        tests.each { String f, Closure keep -> check([dimensions: ['shops.name'], metrics: ['sales.n'], filters: [f]], { it.s.s_kind != null && keep(it.s.s_kind.toLowerCase(Locale.ROOT)) }, { [it.h?.h_name] }, [{ it.size() }]) }
        ["REGEXP_LIKE(sales.kind, '\\bweb')", "REGEXP_LIKE(sales.kind, sales.kind)", 'CONTAINS(sales.kind, sales.kind)', "CAST(sales.price AS VARCHAR) = '1'", 'CAST(sales.id AS BOOLEAN)', 'POSITION(sales.kind IN sales.kind) = 1'].each { String f ->
            assert assertThrows(OssieException, { shop().query(metrics: ['sales.n'], filters: [f]) }, f).code == OssieException.DECLINED, f
        }
        // what a position before the first means differs between engines
        ['SUBSTRING(sales.kind, 0, 2)', 'SUBSTRING(sales.kind, -2)', 'SUBSTRING(sales.kind, 1 + 1)', 'RIGHT(sales.kind, -1)', "REPLACE(sales.kind, 'e', sales.kind)", "SPLIT_PART(sales.kind, 'e', 0)", "SPLIT_PART(sales.kind, 'e', -1)"].each { String e ->
            assert assertThrows(OssieException) { shop().query(metrics: ['sales.n'], filters: ["$e = 'we'".toString()]) }.code in [OssieException.DECLINED, 'E_INVALID_QUERY'], e
        }
    }

    @Test
    void mediansAndPercentiles() {
        def sorted = { List<Map> rows, String c -> rows*.get(c).findAll { it != null }.sort() }
        def median = { List v -> !v ? null : v.size() % 2 ? (double) v[v.size().intdiv(2)] : ((double) v[v.size().intdiv(2) - 1] + (double) v[v.size().intdiv(2)]) / 2 }
        check([dimensions: ['products.label', 'shops.name'], metrics: ['sales.middle', 'sales.middle_dear', 'sales.upper_quarter', 'sales.middle_of_middles', 'sales.n']], { [it.p?.p_label, it.h?.h_name] },
                [{ median(sorted(it, 's_price')) }, { median(sorted(it, 's_price').findAll { it > 90 }) },
                 { def v = sorted(it, 's_cents'); def at = 3 * (v.size() - 1); int lo = at.intdiv(4); v[lo] + (lo + 1 < v.size() ? (at % 4) / 4 * (v[lo + 1] - v[lo]) : 0) },
                 { def v = sorted(it, 's_price'); v ? (median(v) + (double) v[(v.size() + 1).intdiv(2) - 1]) / 2 : null }, { it.size() }])
        // an actual value, of any type: a date, counting back from the latest
        def days = sales*.s_day.findAll { it != null }.sort().reverse()
        assert shop().query(metrics: ['sales.tenth_day']).rows == [[java.time.LocalDate.ofEpochDay((int) days[(int) Math.ceil(days.size() / 10) - 1])]]
        assert shop().query(metrics: ['sales.middle', 'sales.tenth_day'], filters: ['FALSE']).rows == [[null, null]]
        // 0.7 of 10 values is 7 of them, though 0.7 * 10 is more in binary
        def model = OssieModel.parse(MODEL.replace('MEDIAN(price)}', 'PERCENTILE_DISC(0.7) WITHIN GROUP (ORDER BY id)}'))
        def ossie = new XolveOssie(model).table('raw.sales', tables['raw.sales'])
        assert ossie.query(metrics: ['sales.middle'], filters: ['sales.id < 10']).rows == [[6]]
    }

    @Test
    void distinctCountsAndSums() {
        check([dimensions: ['products.label'], metrics: ['sales.shops', 'sales.n', 'sales.dear_shops', 'sales.sizes']], { [it.p?.p_label] },
                [{ it*.s_shop.findAll { it != null }.toSet().size() }, { it.size() },
                 { it.findAll { it.s_price != null && it.s_price > 99 && it.s_shop != null }*.s_shop.toSet().size() }, { it*.s_size.toSet().sum() }])
        // grouped by what is counted, and over nothing
        check([dimensions: ['sales.shop'], metrics: ['sales.shops']], { [it.s.s_shop] }, [{ it[0].s_shop == null ? 0 : 1 }])
        assert shop().query(metrics: ['sales.shops', 'sales.sizes'], filters: ['FALSE']).rows == [[0L, null]]
        // 0.0 and -0.0 are one value
        assert refunds*.r_amount.collect { 1 / (double) it }.containsAll([Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY])
        assert shop().query(metrics: ['refunds.amounts', 'refunds.reasons']).rows == [[refunds*.r_amount.collect { it + 0d }.toSet().size() as long, 6L]]
    }

    @Test
    void metricsOfTwoDatasetsMeetOnTheDimensions() {
        def name = { id -> shops.find { it.h_id == id }?.h_name }
        def sold = sales.groupBy { name(it.s_shop) }, back = refunds.groupBy { name(it.r_shop) }
        def a = shop().query(dimensions: ['shops.name'], metrics: ['sales.revenue', 'refunds.total', 'refunds.n', 'refunds.reasons', 'refund_rate', 'rows', 'shops_per_reason', 'refunds.cents_or_none', 'sales.n'])
        assert a.rows*.get(0).toSet() == sold.keySet() + back.keySet() && a.rows.size() == (sold.keySet() + back.keySet()).size()
        assert a.rows.any { it[3] == 0L } && a.rows.any { it[0] == null }
        a.rows.each { row ->
            def s = sold[row[0]] ?: [], b = back[row[0]] ?: []
            def revenue = sum(s*.s_price), total = sum(b*.r_amount), reasons = b*.r_reason.findAll { it != null }.toSet().size()
            def expected = [revenue, total, b.size(), reasons, (total ?: 0d) / revenue,
                            b.count { it.r_shop != null } > 100 ? b.count { it.r_shop != null } : b.size(), null, b ? b.sum { it.r_cents as long } : 0, s.size()]
            expected.eachWithIndex { e, int i ->
                if (i == 6) return                  // below: a division by 0 where there is no reason
                assert (e == null && row[i + 1] == null) || Math.abs((e as double) - (row[i + 1] as double)) <= 1e-9 * Math.abs(e as double): "$row, not $expected"
            }
            if (reasons) assert row[7] == (double) s*.s_shop.findAll { it != null }.toSet().size() / reasons
            assert row[8] instanceof Long && row[6] instanceof Long
        }
    }

    @Test
    void withNoDimensionsAndAFilterOnWhatBothReach() {
        def kept = { id -> def h = shops.find { it.h_id == id }; h != null && h.h_id > 6 }
        def s = sales.findAll { kept(it.s_shop) }, b = refunds.findAll { kept(it.r_shop) }
        def r = shop().query(metrics: ['sales.n', 'refunds.n', 'refunds.cents_or_none'], filters: ['shops.id > 6']).rows
        assert r == [[s.size() as long, b.size() as long, b.sum { it.r_cents as long }]]
    }

    @Test
    void aKeyThatIsThereTwiceIsDeclinedNotCountedTwice() {
        save('raw.shops', 'required int32 h_id; optional int32 h_city; required binary h_name (UTF8); optional double h_rank;', shops + [[h_id: 3, h_city: 1, h_name: 'again', h_rank: 1d]], 'shops2')
        def e = assertThrows(OssieException) { shop(['raw.shops': 'shops2']).query(dimensions: ['shops.name'], metrics: ['sales.revenue']) }
        assert e.code == OssieException.DECLINED && e.message.contains('SHOPS has 1 key(s) more than once')
        assert shop(['raw.shops': 'shops2']).query(metrics: ['sales.n']).rows == [[ROWS as long]]      // not joined to, so no matter
    }

    @Test
    void declinesWithTheReason() {
        [pairs: 'COUNT(DISTINCT shop, line)', middle_day: 'other than numbers', foreign: 'no portable expression'].each { String m, String why ->
            def e = assertThrows(OssieException) { shop().query(metrics: ["sales.$m"]) }
            assert e.code == OssieException.DECLINED && e.message.contains(why)
        }
        def e = assertThrows(OssieException) { shop().query(metrics: ['sales.n'], filters: ["cities.country IS DISTINCT FROM 'country1'"]) }
        assert e.code == OssieException.DECLINED && e.message.contains('a string predicate over a computed value')
        e = assertThrows(OssieException) { shop().query(dimensions: ['sales.elsewhere'], metrics: ['sales.n']) }
        assert e.code == OssieException.DECLINED
        e = assertThrows(OssieException) { new XolveOssie(OssieModel.parse(MODEL)).query(metrics: ['sales.n']) }
        assert e.code == OssieException.DECLINED && e.message.contains('no table registered for raw.sales')
    }

    @Test
    void namesAreAsOssieNormalizesThem() {
        def a = shop().query('{"dimensions": ["SHOPS.Name"], "metrics": [{"metric": "Sales.\\"N\\"", "alias": "how_many"}]}')
        assert a.columns == ['Name', 'how_many'] && a.rows.sum { it[1] } == ROWS
        assert assertThrows(OssieException) { shop().query(metrics: ['sales."n"']) }.code == 'E_NAME_NOT_FOUND'
    }

    @Test
    void malformedQueriesAreInvalid() {
        [[metrics: 'sales.n'], [metrics: [null]], [metrics: ['sales.n + 1']], [metrics: [[metric: 'sales.n', as: 'x']]], [metrics: [[metric: 'sales.n', alias: null]]],
         [metrics: ['sales.n'], filters: ['sales.price >']], [metrics: ['sales.n'], filters: ['sales.price + 1']], [metrics: ['sales.n'], filters: [1]]].each { Map q ->
            assert assertThrows(OssieException) { shop().query(q) }.code == 'E_INVALID_QUERY': q
        }
        assert assertThrows(OssieException) { shop().query('{"metrics": [') }.code == 'E_INVALID_QUERY'
    }

    @Test
    void aModelThatDoesNotHoldTogetherIsRejected() {
        ['0.3.0.dev0': '0.2.0.dev0', 'SUM(price)}': 'SUM(prices)}', 'to: cities, from_columns: [city]': 'to: cities, from_columns: [town]',
         'AGG(sales.revenue)': 'AGG(sales.price)', 'SUM(net)': 'SUM(net', 's_price * 0.5': 'SUM(s_price)'].each { String a, String b ->
            assert MODEL.contains(a)
            assertThrows(IllegalArgumentException) { OssieModel.parse(MODEL.replace(a, b)) }
        }
    }

    @Test
    void theExpressionLanguageAsOssieTestsIt() {
        def lines = { String f -> XolveOssieTest.getResource("/ossie/expressions/$f").readLines().findAll { it && !it.startsWith('#') } }
        lines('valid.txt').each { new Expression(it) }
        lines('invalid.txt').each { String x -> assertThrows(IllegalArgumentException, { new Expression(x) }, x) }
        assert lines('valid.txt').size() > 60 && lines('invalid.txt').size() > 20
    }
}
