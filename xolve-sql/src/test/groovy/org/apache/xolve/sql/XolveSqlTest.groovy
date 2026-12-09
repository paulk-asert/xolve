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
    ]

    @BeforeAll
    static void data() {
        SalesData.write(dir.resolve('sales'), 50_000, 2)
        xolve = new XolveSql().table('sales', dir.resolve('sales'))
    }

    @Test
    void xolveAgreesWithCalcitesOwnExecution() {
        def props = new Properties()
        props.setProperty('lex', 'JAVA')
        props.setProperty('quoting', 'DOUBLE_QUOTE')
        props.setProperty('caseSensitive', 'false')
        DriverManager.getConnection('jdbc:calcite:', props).withCloseable { conn ->
            def calcite = conn.unwrap(CalciteConnection)
            calcite.rootSchema.add('sales', new ParquetTable(dir.resolve('sales')))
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
    void refusalsSayWhy() {
        ['SELECT COUNT(*) FROM sales WHERE category = \'books\'': 'VARCHAR',
         'SELECT id * 2 FROM sales': 'integer arithmetic',
         'SELECT id FROM sales WHERE review IS NOT NULL': 'string column',
         'SELECT a.id FROM sales a JOIN sales b ON a.id = b.id': 'not supported'].each { String sql, String why ->
            try {
                xolve.execute(sql, new CpuBackend())
                assert false, "not refused: $sql"
            } catch (RexToXolve.Refused e) {
                assert e.message.contains(why), "$sql: ${e.message}"
            }
        }
    }
}
