package org.apache.xolve.sql

import org.apache.calcite.jdbc.CalciteConnection
import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.io.SalesData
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
    static XolveSql xolve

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
        // IN and EXISTS
        'SELECT COUNT(*) AS n FROM sales WHERE region IN (SELECT region FROM regions WHERE weight > 1)',
        'SELECT COUNT(*) AS n, SUM(price) AS p FROM sales s WHERE EXISTS (SELECT 1 FROM targets t WHERE t.region = s.region AND t.goal > 200)',
        'SELECT COUNT(*) AS n FROM sales s WHERE NOT EXISTS (SELECT 1 FROM regions r WHERE r.region = s.region)',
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
        xolve = tables(new XolveSql())
    }

    static XolveSql tables(XolveSql sql) {
        sql.table('sales', dir.resolve('sales')).table('regions', dir.resolve('regions.parquet')).table('targets', dir.resolve('targets.parquet'))
                .table('promos', dir.resolve('promos.parquet')).table('cats', dir.resolve('cats.parquet')).table('ids64', dir.resolve('ids64.parquet'))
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
                else if (v instanceof Float) g.append(k, (float) v)
                else if (v != null) g.append(k, v.toString())
            }
            writer.write(g)
        }
        writer.close()
    }

    @Test
    void xolveAgreesWithCalcitesOwnExecution() {
        def props = new Properties()
        props.setProperty('lex', 'JAVA')
        props.setProperty('quoting', 'DOUBLE_QUOTE')
        props.setProperty('caseSensitive', 'false')
        DriverManager.getConnection('jdbc:calcite:', props).withCloseable { conn ->
            def calcite = conn.unwrap(CalciteConnection)
            ['sales', 'regions', 'targets', 'promos', 'cats', 'ids64'].each { calcite.rootSchema.add(it, xolve.tables[it]) }
            QUERIES.each { String sql ->
                List<List<Object>> expected = []
                calcite.createStatement().withCloseable { st ->
                    def rs = st.executeQuery(sql)
                    int n = rs.metaData.columnCount
                    while (rs.next()) expected << (1..n).collect { rs.getObject(it) }
                }
                def actual = xolve.execute(sql, new CpuBackend()).rows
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
        } catch (org.apache.xolve.memory.MemoryBudgetExceeded e) {
            assert e.message.startsWith('query memory budget of 64.0 KB exceeded'), e.message
        }
        assert tables(new XolveSql()).memory('1g').execute('SELECT COUNT(*) AS n FROM sales', new CpuBackend()).rows == [[100_000L]]
    }

    @Test
    void refusalsSayWhy() {
        ['SELECT COUNT(*) FROM sales WHERE category = \'books\'': 'VARCHAR',
         'SELECT id * 2 FROM sales': 'integer arithmetic',
         'SELECT id FROM sales WHERE review IS NOT NULL': 'string column',
         'SELECT a.id FROM sales a FULL JOIN regions b ON a.region = b.region': 'FULL join',
         'SELECT a.id FROM sales a JOIN regions b ON a.price = b.weight': 'integer and string keys',
         'SELECT a.id FROM sales a JOIN regions b ON a.price > b.weight': 'without an equality'].each { String sql, String why ->
            try {
                xolve.execute(sql, new CpuBackend())
                assert false, "not refused: $sql"
            } catch (RexToXolve.Refused e) {
                assert e.message.contains(why), "$sql: ${e.message}"
            }
        }
    }
}
