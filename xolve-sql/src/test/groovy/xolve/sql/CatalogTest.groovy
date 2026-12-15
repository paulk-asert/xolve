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

import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend
import xolve.io.ParquetFiles

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows

/** Tables that SQL asks a catalog for, as queries name them. */
class CatalogTest {
    @TempDir
    Path dir
    Lake lake
    XolveSql sql

    /** a catalog held in a map: namespace.table to the number of rows it has now */
    class Lake implements TableCatalog {
        Map<List<String>, Integer> rows = [['sales', 'orders']: 10, ['sales', 'Refunds']: 3, ['sales', 'eu', 'orders']: 5, ['hr', 'staff']: 2]
        /** rows added each time a table is asked for, as when others are writing to it */
        int growth = 0
        List<String> asked = []

        /** false: a client that may read tables and not list them */
        boolean lists = true

        List<String> namespaces(List<String> parent) {
            if (!lists) return null
            rows.keySet().findAll { it.size() > parent.size() + 1 && it.take(parent.size()) == parent }.collect { it[parent.size()] }.unique()
        }

        List<String> tables(List<String> namespace) { !lists ? null : rows.keySet().findAll { it.size() == namespace.size() + 1 && it.take(namespace.size()) == namespace }*.last() }

        FileTable table(List<String> namespace, String name) {
            def id = namespace + [name]
            if (!rows.containsKey(id)) return null
            asked << id.join('.')
            rows[id] += growth
            new ParquetTable(file(id.join('-') + rows[id], rows[id], 1))
        }
    }

    private Path file(String name, int n, int step) {
        def at = dir.resolve("${name}.parquet")
        ParquetFiles.write(at, ParquetFiles.schema('message t { required int32 id; }'), (0..<n).collect { [id: it * step] as Map<String, Object> }.iterator())
        at
    }

    @BeforeEach
    void register() {
        lake = new Lake()
        sql = new XolveSql().catalog('lake', lake)
    }

    private List<List<Object>> rows(String q) { sql.execute(q, new CpuBackend()).rows }

    private long count(String table) { (long) rows("SELECT COUNT(*) FROM $table")[0][0] }

    @Test
    void tablesAreFoundByTheirFullName() {
        assert count('lake.sales.orders') == 10
        assert count('lake.sales.eu.orders') == 5
        assert count('LAKE.Sales.ORDERS') == 10                  // in any case, as other names are
        assert count('lake.sales.refunds') == 3
        assert lake.asked.toSet() == ['sales.orders', 'sales.eu.orders', 'sales.Refunds'] as Set       // and nothing else was read
    }

    @Test
    void namesStartWhereUseSays() {
        sql.use('lake')
        assert count('sales.orders') == 10
        sql.use('lake', 'sales')
        assert count('orders') == 10 && count('eu.orders') == 5 && count('lake.hr.staff') == 2
        sql.use('lake', 'nowhere')
        assertThrows(RexToXolve.Refused) { count('orders') }
        assertThrows(IllegalArgumentException) { sql.use('pond') }
        sql.use()
        assert assertThrows(Exception) { count('orders') }.message.contains('orders')
        assertThrows(Exception) { count('lake.sales.nothing') }
    }

    @Test
    void whatMayNotBeListedCanStillBeNamed() {
        lake.lists = false
        assert count('lake.sales.orders') == 10 && count('lake.sales.eu.orders') == 5
        sql.use('lake', 'sales')
        assert count('orders') == 10
        assertThrows(Exception) { count('lake.sales.nothing') }
    }

    /** a registered table and a catalog's can have the same last name: each is read as itself, in a join of the two as well */
    @Test
    void aRegisteredTableOfTheSameNameIsAnotherTable() {
        sql.table('orders', file('local', 7, 2))
        assert count('orders') == 7 && count('lake.sales.orders') == 10
        assert rows('SELECT COUNT(*), MAX(a.id), MAX(b.id) FROM orders a JOIN lake.sales.orders b ON a.id = b.id') == [[5L, 8, 8]]      // 0, 2, 4, 6, 8
    }

    /** a table that grows between look-ups: a query that names it twice sees it once, and the next query sees it anew */
    @Test
    void aStatementSeesOneVersionOfATable() {
        lake.growth = 1
        assert rows('SELECT COUNT(*), MAX(a.id), MAX(b.id) FROM lake.sales.orders a JOIN lake.sales.orders b ON a.id = b.id') == [[11L, 10, 10]]
        assert count('lake.sales.orders') == 12
        assert lake.asked == ['sales.orders', 'sales.orders']
        def both = sql.statement { [count('lake.sales.orders'), count('lake.sales.orders')] }
        assert both == [13L, 13L]
        // planned twice, as a condition with a CASE is
        assert rows('SELECT COUNT(*) FROM lake.sales.orders WHERE CASE WHEN id > 3 THEN TRUE ELSE id = 0 END') == [[11L]]
        assert lake.asked.size() == 4
    }
}
