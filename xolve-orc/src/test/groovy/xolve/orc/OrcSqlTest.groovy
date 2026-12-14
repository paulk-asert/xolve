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
package xolve.orc

import org.apache.calcite.jdbc.CalciteConnection
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import xolve.exec.CpuBackend
import xolve.io.SalesData
import xolve.sql.FileTable
import xolve.sql.ParquetTable
import xolve.sql.XolveSql
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path
import java.sql.DriverManager

/**
 * SQL over ORC tables: Xolve's SQL front end against Calcite's own execution over the same ORC
 * table, and against Xolve SQL over the same rows as Parquet.
 */
class OrcSqlTest {
    @TempDir
    static Path dir
    static Path salesOrc, salesParquet, txOrc

    static final List<String> QUERIES = [
        'SELECT id, price, qty FROM sales WHERE qty IS NULL AND price < 5',
        'SELECT id, price FROM sales WHERE NOT (price > 10 OR qty IS NULL) AND region IN (1, 3, 5) AND price BETWEEN 2 AND 3',
        'SELECT id, review, category FROM sales WHERE tax > 0.1 AND price < 2',
        'SELECT id, CASE WHEN qty >= 10 THEN price * qty ELSE price END AS v, ABS(tax - 0.1) AS a, FLOOR(price) AS f FROM sales WHERE id < 2000',
        'SELECT id, SQRT(price) AS s, EXP(tax) AS e, LN(price) AS l, price * 1.1 AS m FROM sales WHERE id < 2000',
        'SELECT region, SUM(price * qty * (1 + tax)) AS s, AVG(price) AS a, COUNT(*) AS n, COUNT(qty) AS nq, MIN(qty) AS lo, MAX(price) AS hi FROM sales WHERE price > 20 GROUP BY region',
        'SELECT COUNT(*) AS n, SUM(qty) AS s, AVG(price * 1.1) AS a FROM sales',
        'SELECT COUNT(*) AS n, COUNT(qty) AS nq, SUM(price) AS s, MAX(qty) AS hi FROM sales WHERE price > 1000000',
        'SELECT region, SUM(price * qty) / COUNT(*) AS avg_sale FROM sales GROUP BY region HAVING COUNT(*) > 100 ORDER BY avg_sale DESC LIMIT 3',
        'SELECT id, category, price * qty AS revenue FROM sales WHERE qty > 15 ORDER BY revenue DESC, id LIMIT 7',
    ]

    @BeforeAll
    static void data() {
        salesOrc = dir.resolve('sales-orc'); salesParquet = dir.resolve('sales-parquet'); txOrc = dir.resolve('tx-orc')
        OrcData.sales(salesOrc, 25_000, 2)
        SalesData.write(salesParquet, 25_000, 2)
        OrcData.transactions(txOrc, 20_000, 2)
    }

    static List<List<Object>> calcite(String table, FileTable t, String sql) {
        def props = new Properties()
        props.setProperty('lex', 'JAVA')
        props.setProperty('fun', 'standard,oracle')   // TANH, for the fraud model
        DriverManager.getConnection('jdbc:calcite:', props).withCloseable { conn ->
            conn.unwrap(CalciteConnection).rootSchema.add(table, t)
            List<List<Object>> rows = []
            conn.createStatement().withCloseable { st ->
                def rs = st.executeQuery(sql)
                int n = rs.metaData.columnCount
                while (rs.next()) rows << (1..n).collect { rs.getObject(it) }
            }
            rows
        }
    }

    static List<List<Object>> sorted(List<List<Object>> rows) { rows.toSorted { a, b -> a.toString() <=> b.toString() } }

    /** row by row: numbers within 1e-5 relative (float sums in different orders), the rest exactly */
    static void compare(String what, List<List<Object>> expected, List<List<Object>> actual) {
        assert actual.size() == expected.size(), "$what: ${actual.size()} rows, expected ${expected.size()}"
        assert actual.size() > 0, "$what: no rows"
        for (int r = 0; r < expected.size(); r++) {
            for (int c = 0; c < expected[r].size(); c++) {
                def e = expected[r][c], a = actual[r][c]
                if (e instanceof Float || e instanceof Double) {
                    double x = ((Number) e).doubleValue(), y = ((Number) a).doubleValue()
                    assert Math.abs(x - y) <= 1e-5 * Math.max(1d, Math.abs(x)), "$what\n  row $r col $c: $a vs $e"
                } else if (e instanceof Number) {
                    assert ((Number) a).longValue() == ((Number) e).longValue(), "$what\n  row $r col $c: $a vs $e"
                } else {
                    assert a == e, "$what\n  row $r col $c: $a vs $e"
                }
            }
        }
    }

    @Test
    void xolveSqlOverOrcAgreesWithCalciteAndWithParquet() {
        def orc = new OrcTable(salesOrc)
        assert orc.rows == 50_000
        def overOrc = new XolveSql().table('sales', orc)
        def overParquet = new XolveSql().table('sales', new ParquetTable(salesParquet))
        QUERIES.each { String sql ->
            def result = overOrc.execute(sql, new CpuBackend())
            assert result.profile.any { it.contains('OrcScan') }, "$sql\n${result.profile.join('\n')}"
            boolean ordered = sql.contains('ORDER BY')
            def mine = ordered ? result.rows : sorted(result.rows)
            compare("Calcite over ORC: $sql", ordered ? calcite('sales', orc, sql) : sorted(calcite('sales', orc, sql)), mine)
            def parquet = overParquet.execute(sql, new CpuBackend()).rows
            compare("Xolve over Parquet: $sql", ordered ? parquet : sorted(parquet), mine)
        }
    }

    @Test
    void theFraudModelInSqlOverOrc() {
        def table = new OrcTable(txOrc)
        String sql = FraudModel.load().byRegionSql('tx')
        def result = new XolveSql().table('tx', table).execute(sql, new CpuBackend())
        assert result.rows.size() == 8
        compare('fraud model over ORC', sorted(calcite('tx', table, sql)), sorted(result.rows))
    }

    @Test
    void stringFiltersAndRefusalsAreTheSame() {
        def sql = new XolveSql().table('sales', new OrcTable(salesOrc))
        // a string filter: ORC's strings, tested row by row (no codes), against Calcite over the same file
        String books = "SELECT region, COUNT(*) AS n FROM sales WHERE category IN ('books', 'toys') AND review IS NULL GROUP BY region"
        compare('string filter over ORC', sorted(calcite('sales', new OrcTable(salesOrc), books)), sorted(sql.execute(books, new CpuBackend()).rows))
        try {
            sql.execute("SELECT COUNT(*) FROM sales WHERE INITCAP(category) = 'Books'", new CpuBackend())
            assert false, 'a function of a string should be refused'
        } catch (xolve.sql.RexToXolve.Refused expected) {
            assert expected.message.contains('INITCAP')
        }
    }
}
