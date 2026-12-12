package org.apache.xolve.ossie

import org.apache.xolve.Query
import org.apache.xolve.io.ParquetFiles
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
      - {name: dear_filtered, expression: {sql: SUM(price) FILTER (WHERE price > 50)}}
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
relationships:
  - {name: sales_shop, from: sales, to: shops, from_columns: [shop], to_columns: [id]}
  - {name: shop_city, from: shops, to: cities, from_columns: [city], to_columns: [id]}
  - {name: sales_product, from: sales, to: products, from_columns: [line, size], to_columns: [line, size]}
metrics:
  - {name: revenue_per_sale, expression: {sql: AGG(sales.revenue) / COUNT(sales.id)}}
'''
    static final int ROWS = 20_000
    static List<Map<String, Object>> sales, shops, cities, products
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
            [s_id: it, s_shop: r.nextInt(50) == 0 ? null : r.nextInt(12), s_line: r.nextInt(5), s_size: r.nextInt(3),
             s_price: r.nextInt(20) == 0 ? null : (r.nextInt(10000) / 100f) as float, s_cents: 900_000 + r.nextInt(200_000)]
        }
        save('raw.cities', 'required int32 c_id; required binary c_country (UTF8);', cities)
        save('raw.shops', 'required int32 h_id; optional int32 h_city; required binary h_name (UTF8); optional double h_rank;', shops)
        save('raw.products', 'required int32 p_line; required int32 p_size; required binary p_label (UTF8);', products)
        save('raw.sales', 'required int32 s_id; optional int32 s_shop; required int32 s_line; required int32 s_size; optional float s_price; required int32 s_cents;', sales)
    }

    static Path save(String name, String columns, List<Map<String, Object>> rows, String file = name) {
        tables[file] = ParquetFiles.write(dir.resolve("${file}.parquet"), ParquetFiles.schema("message t { $columns }"), rows.iterator())
    }

    static XolveOssie shop(Map<String, String> instead = [:]) {
        def ossie = new XolveOssie(OssieModel.parse(MODEL))
        ossie.backend = Query.backend('cpu')
        ['raw.sales', 'raw.shops', 'raw.cities', 'raw.products'].each { ossie.table(it, tables[instead[it] ?: it]) }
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
            def g = groups[row.take(k)]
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
    void aKeyThatIsThereTwiceIsDeclinedNotCountedTwice() {
        save('raw.shops', 'required int32 h_id; optional int32 h_city; required binary h_name (UTF8); optional double h_rank;', shops + [[h_id: 3, h_city: 1, h_name: 'again', h_rank: 1d]], 'shops2')
        def e = assertThrows(OssieException) { shop(['raw.shops': 'shops2']).query(dimensions: ['shops.name'], metrics: ['sales.revenue']) }
        assert e.code == OssieException.DECLINED && e.message.contains('SHOPS has 1 key(s) more than once')
        assert shop(['raw.shops': 'shops2']).query(metrics: ['sales.n']).rows == [[ROWS as long]]      // not joined to, so no matter
    }

    @Test
    void declinesWithTheReason() {
        [shops: 'COUNT(DISTINCT', dear_filtered: 'FILTER', foreign: 'no portable expression'].each { String m, String why ->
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
