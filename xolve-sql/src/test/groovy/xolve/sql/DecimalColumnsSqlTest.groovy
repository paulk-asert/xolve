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

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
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

/** DECIMAL columns, in each way Parquet keeps them, against BigDecimal. */
class DecimalColumnsSqlTest {
    @TempDir
    static Path dir
    static XolveSql sql
    static List<Map<String, Object>> rows

    /** i: INT32, l: INT64, f: fixed bytes, w: 16 of them (38 digits), b: bytes of any length; price and rate: few values, so in dictionaries */
    static final String SCHEMA = '''message m { required int32 id; optional int32 i (DECIMAL(9,2)); optional int64 l (DECIMAL(15,4)); optional fixed_len_byte_array(5) f (DECIMAL(10,3));
        optional fixed_len_byte_array(16) w (DECIMAL(38,2)); optional binary b (DECIMAL(20,5)); required int32 price (DECIMAL(7,2)); optional fixed_len_byte_array(3) rate (DECIMAL(4,2));
        required int64 big (DECIMAL(18,0)); required int32 k; required double x; }'''

    static BigDecimal units(long v, int scale) { BigDecimal.valueOf(v, scale) }

    static List<Map<String, Object>> data(int n = 30_000) {
        def r = new Random(43)
        def some = { Closure of -> r.nextInt(11) == 0 ? null : of() }
        (0..<n).collect { int i ->
            [id: i, i: some { units(r.nextInt(1_999_999_999) - 999_999_999 >> r.nextInt(28), 2) }, l: some { units(r.nextLong() >> 14 + r.nextInt(45), 4) },
             f: some { units((r.nextLong() >> 31) + (i % 2), 3) }, w: some { units(r.nextLong() >> 5 + r.nextInt(50), 2) }, b: some { units(r.nextLong() >> 3 + r.nextInt(50), 5) },
             price: units(r.nextInt(900) * 5 - 100, 2), rate: some { units(r.nextInt(41) - 20, 2) }, big: units((r.nextLong() >> 4) % 1_000_000_000_000_000_000L, 0), k: r.nextInt(60), x: r.nextInt(4000) / 16d - 100]
        } as List<Map<String, Object>>
    }

    static void write(Path file, String schema, List<Map<String, Object>> rows, boolean dictionary = true) {
        def type = MessageTypeParser.parseMessageType(schema)
        def factory = new SimpleGroupFactory(type)
        ExampleParquetWriter.builder(new LocalOutputFile(file)).withConf(new PlainParquetConfiguration()).withType(type).withDictionaryEncoding(dictionary).withRowGroupSize(400_000L).build().withCloseable { w ->
            rows.each { row ->
                def g = factory.newGroup()
                type.fields.each { t ->
                    def v = row[t.name]
                    if (v == null) return
                    if (v instanceof Integer) { g.append(t.name, (int) v); return }
                    if (v instanceof Double) { g.append(t.name, (double) v); return }
                    def u = (v as BigDecimal).unscaledValue()
                    def p = t.asPrimitiveType()
                    switch (p.primitiveTypeName) {
                        case PrimitiveTypeName.INT32: g.append(t.name, u.intValueExact()); break
                        case PrimitiveTypeName.INT64: g.append(t.name, u.longValueExact()); break
                        default:
                            byte[] least = u.toByteArray()
                            if (p.primitiveTypeName == PrimitiveTypeName.BINARY) { g.append(t.name, Binary.fromConstantByteArray(least)); break }
                            byte[] all = new byte[p.typeLength]
                            Arrays.fill(all, (byte) (u.signum() < 0 ? -1 : 0))
                            System.arraycopy(least, 0, all, all.length - least.length, least.length)
                            g.append(t.name, Binary.fromConstantByteArray(all))
                    }
                }
                w.write(g)
            }
        }
    }

    @BeforeAll
    static void write() {
        rows = data()
        def d = dir.resolve('t')
        Files.createDirectories(d)
        write(d.resolve('a.parquet'), SCHEMA, rows.take(20_000))
        // and the same columns kept in other bytes, with no dictionaries
        write(d.resolve('b.parquet'), SCHEMA.replace('int32 i (DECIMAL(9,2))', 'fixed_len_byte_array(4) i (DECIMAL(9,2))').replace('int64 l (DECIMAL(15,4))', 'binary l (DECIMAL(15,4))')
                .replace('fixed_len_byte_array(5) f', 'int64 f').replace('int32 price', 'int64 price'), rows.drop(20_000), false)
        sql = new XolveSql().table('t', d)
    }

    static BigDecimal half(BigDecimal v, int places) { v.setScale(places, RoundingMode.HALF_UP) }

    private static nulls(Object a, Closure of) { a == null ? null : of(a) }

    /** SELECT expressions, and what they are of a row */
    static final Map<String, Closure> VALUES = [
            'i': { it.i }, 'l': { it.l }, 'f': { it.f }, 'w': { it.w }, 'b': { it.b }, 'price': { it.price }, 'rate': { it.rate }, 'big': { it.big },
            'price * k': { it.price * it.k }, 'price * (1 - rate)': { nulls(it.rate) { r -> it.price * (1 - r) } }, 'price * (1 - rate) * (1 + rate)': { nulls(it.rate) { r -> it.price * (1 - r * r) } },
            'i + l': { it.i == null || it.l == null ? null : it.i + it.l }, 'i * 1.5 - f': { it.i == null || it.f == null ? null : it.i * 1.5G - it.f }, '-l': { nulls(it.l) { v -> -v } },
            'w * 0.01': { nulls(it.w) { v -> v * 0.01G } }, 'ROUND(l, 1)': { nulls(it.l) { v -> half(v, 1) } }, 'ROUND(f)': { nulls(it.f) { v -> half(v, 0) } }, 'ABS(w)': { nulls(it.w) { v -> v.abs() } },
            'FLOOR(i)': { nulls(it.i) { v -> v.setScale(0, RoundingMode.FLOOR) } }, 'MOD(i, 0.7)': { nulls(it.i) { v -> v.remainder(0.7G) } }, 'CAST(i AS INTEGER)': { nulls(it.i) { v -> half(v, 0) } },
            'CAST(l AS DECIMAL(9, 1))': { nulls(it.l) { v -> def h = half(v, 1); h.abs() < 100_000_000 ? h : null } }, 'i / 4': { nulls(it.i) { v -> v / 4 } }, 'price / k': { it.k == 0 ? null : it.price.divide(it.k as BigDecimal, 40, RoundingMode.HALF_EVEN) },
            'CASE WHEN rate > 0.05 THEN price * rate WHEN i IS NULL THEN 0 ELSE l END': { it.rate != null && it.rate > 0.05G ? it.price * it.rate : it.i == null ? 0G : it.l },
            'COALESCE(rate, 0.5) * price': { (it.rate == null ? 0.5G : it.rate) * it.price }, 'GREATEST(price, i)': { nulls(it.i) { v -> [v, it.price].max() } }, 'CAST(price AS DOUBLE) * 2': { it.price * 2 }]

    static final Map<String, Closure> FILTERS = [
            'price = 12.5': { it.price == 12.5G }, 'price IN (0.05, 1.10, 7)': { it.price in [0.05G, 1.10G, 7.00G] }, 'price > 19.999': { it.price > 19.999G }, 'price <= k': { it.price <= it.k }, 'i < l': { it.i != null && it.l != null && it.i < it.l },
            'rate <> 0.05': { it.rate != null && it.rate != 0.05G }, 'rate IS NULL AND price < 1': { it.rate == null && it.price < 1 }, 'NOT (rate > 0.1)': { it.rate != null && it.rate <= 0.1G }, 'w > 1000000000000000.01': { it.w != null && it.w > 1000000000000000.01G },
            'b BETWEEN -1.00001 AND 2.5': { it.b != null && it.b >= -1.00001G && it.b <= 2.5G }, 'big > 900000000000000000': { it.big > 900000000000000000G }, 'price * (1 - rate) > 10.005': { it.rate != null && it.price * (1 - it.rate) > 10.005G },
            'f = 0.1234': { false }, 'price > x': { it.price > it.x }, 'l = i': { it.i != null && it.i == it.l }]

    static void check(XolveSql sql, List<Map<String, Object>> rows, Backend b) {
        VALUES.each { String e, Closure of ->
            def got = sql.execute("SELECT id, $e AS v FROM t".toString(), b).rows.toSorted { it[0] }
            assert got.size() == rows.size(), e
            rows.eachWithIndex { row, n ->
                def v = of(row), was = got[n][1]
                double want = v == null ? 0 : (v as BigDecimal).doubleValue()
                // units past 2^53 are rounded once as they become a DOUBLE, and once more as they are scaled
                assert v == null ? was == null : was != null && Math.abs((was as double) - want) <= ((v as BigDecimal).unscaledValue().bitLength() > 53 ? Math.ulp(want) : 0d), "$e of $row is $v, not $was"
            }
        }
        FILTERS.each { String f, Closure keep -> assert sql.execute("SELECT id FROM t WHERE $f".toString(), b).rows*.get(0).toSorted() == rows.findAll(keep)*.id, f }
        assert sql.execute('SELECT k, SUM(price * k) AS a, SUM(l) AS b, MIN(i) AS c, MAX(f) AS d FROM t GROUP BY k ORDER BY k', b).rows == rows.groupBy { it.k }.sort().collect { k, g ->
            [k, (g.sum { it.price * k } as BigDecimal).doubleValue(), (g*.l.findAll { it != null }.sum() as BigDecimal).doubleValue(), g*.i.findAll { it != null }.min().doubleValue(), g*.f.findAll { it != null }.max().doubleValue()] }
    }

    private static List one(String q, XolveSql on = sql) { on.execute(q, new CpuBackend()).rows }

    @Test
    void everyRow() { check(sql, rows, new CpuBackend()) }

    @Test
    void theSameFromTheColumnReaderAndTheCache() {
        // what Calcite's own runtime is given, an independent check
        def all = sql.tables.t.scan(null).toList()
        assert all.size() == rows.size()
        def names = ['id', 'i', 'l', 'f', 'w', 'b', 'price', 'rate', 'big']
        all.eachWithIndex { Object[] got, int n -> names.eachWithIndex { String c, int at -> assert got[at] == rows[n][c], "$c of ${rows[n]}" } }
        new org.apache.arrow.memory.RootAllocator().withCloseable { allocator ->
            def scan = new xolve.ops.ParquetScan([dir.resolve('t/a.parquet'), dir.resolve('t/b.parquet')], names, allocator)
            scan.fastDecoder = false
            scan.withCloseable {
                scan.readUnits(FileTable.scales(sql.tables.t.getRowType(new org.apache.calcite.jdbc.JavaTypeFactoryImpl())))
                int at = 0
                for (def batch = scan.next(); batch != null; batch = scan.next()) for (int r = 0; r < batch.rowCount; r++, at++) {
                    names.drop(1).each { String c -> assert batch.vector(c).getObject(r) == (rows[at][c] as BigDecimal)?.unscaledValue()?.longValue(), "$c of ${rows[at]}" }
                }
                assert at == rows.size()
            }
        }
    }

    @Test
    void totalsAreExact() {
        def of = { String c -> rows*.get(c).findAll { it != null } as List<BigDecimal> }
        // added in floating point, big's would be off in the last digits: it passes 64 bits, let alone a DOUBLE's 53
        def got = one('SELECT SUM(big), SUM(l), SUM(w), AVG(i), MIN(b), MAX(b), COUNT(rate), SUM(price * (1 - rate)), STDDEV_POP(price) FROM t')[0]
        // (a total of more than 2^53 units is rounded as it becomes a DOUBLE, and again as it is scaled)
        assert got[0] == of('big').sum().doubleValue() && got[1] == of('l').sum().doubleValue() && Math.abs(got[2] - of('w').sum().doubleValue()) <= Math.ulp(got[2]) && of('big').collect { it.abs() }.sum() > Long.MAX_VALUE
        assert Math.abs(got[3] - of('i').sum().doubleValue() / of('i').size()) <= 2 * Math.ulp(got[3]) && Math.abs(got[4] - of('b').min().doubleValue()) <= Math.ulp(got[4]) && Math.abs(got[5] - of('b').max().doubleValue()) <= Math.ulp(got[5]) && got[6] == of('rate').size()
        assert got[7] == (rows.findAll { it.rate != null }.sum { it.price * (1 - it.rate) } as BigDecimal).doubleValue()
        def mean = of('price').sum() / rows.size()
        assert Math.abs(got[8] / Math.sqrt(of('price').sum { (it - mean) ** 2 } / rows.size()) - 1) < 1e-10
        // nothing but columns, which a kernel would add up in float
        assert one('SELECT MAX(l), SUM(price) FROM t WHERE price > 1') == [[rows.findAll { it.price > 1 && it.l != null }*.l.max().doubleValue(), rows.findAll { it.price > 1 }*.price.sum().doubleValue()]]
        // all of one sign, so past 64 bits and not back
        assert one('SELECT SUM(ABS(big)) FROM t')[0][0] == (of('big').sum { it.abs() } as BigDecimal).doubleValue()
        // a key, and what a HAVING and an ORDER BY make of it
        def groups = rows.groupBy { it.rate }
        assert one('SELECT rate, COUNT(*) AS n, SUM(price) AS s FROM t WHERE rate IS NOT NULL GROUP BY rate HAVING rate * 2 > 0.1 ORDER BY rate DESC') ==
                groups.keySet().findAll { it != null && it > 0.05G }.toSorted().reverse().collect { [it.doubleValue(), groups[it].size() as long, groups[it]*.price.sum().doubleValue()] }
        assert one('SELECT DISTINCT price, rate FROM t').size() == rows.collect { [it.price, it.rate] }.unique().size()
    }

    @Test
    void ordered() {
        // neighbours that are one DOUBLE
        def close = dir.resolve('close.parquet')
        write(close, 'message m { required int32 id; required int64 v (DECIMAL(18,0)); }', (0..<50).collect { [id: it, v: units(900_000_000_000_000_000L + (it * 37) % 50, 0)] })
        assert one('SELECT id FROM t ORDER BY v DESC', new XolveSql().table('t', close))*.get(0) == (0..<50).toSorted { -((it * 37) % 50) }
        assert one('SELECT id FROM t ORDER BY v LIMIT 5', new XolveSql().table('t', close))*.get(0) == (0..<50).toSorted { (it * 37) % 50 }.take(5)
        def known = rows.findAll { it.l != null }.toSorted { a, b -> b.l <=> a.l }
        assert one('SELECT id, l FROM t ORDER BY l DESC NULLS LAST LIMIT 7') == known.take(7).collect { [it.id, it.l.doubleValue()] }
        assert sql.explain('SELECT id, l FROM t ORDER BY l DESC NULLS LAST LIMIT 7').contains('top 7 by l')
    }

    @Test
    void joined() {
        def product = dir.resolve('product.parquet'), offer = dir.resolve('offer.parquet'), r = new Random(5)
        def products = (0..<50).collect { [key: it, list: it % 9 == 4 ? null : units(r.nextInt(100_000), 3), wide: units(r.nextLong() >> 12, 2), price: units(it, 1)] }
        def offers = (0..<120).collect { [key: it % 40, off: units(r.nextInt(50), 2)] }
        write(product, 'message m { required int32 key; optional int32 list (DECIMAL(8,3)); required int64 wide (DECIMAL(17,2)); required int32 price (DECIMAL(5,1)); }', products)
        write(offer, 'message m { required int32 key; required int32 off (DECIMAL(4,2)); }', offers)
        def s = new XolveSql().table('t', dir.resolve('t')).table('p', product).table('o', offer)
        def few = rows.findAll { it.id < 5000 }
        // a build side's DECIMAL multiplied in kernels, exactly, and compared with one of this side
        def pairs = few.findAll { it.k < 50 && products[it.k].list != null && products[it.k].list > it.price }
        assert one('SELECT SUM(t.price * p.list) AS s, COUNT(*) AS n FROM t JOIN p ON t.k = p.key WHERE t.id < 5000 AND p.list > t.price', s) ==
                [[(pairs.sum { it.price * products[it.k].list } as BigDecimal).doubleValue(), pairs.size() as long]]
        // two columns of one name, of other scales, and one that is only carried
        assert one('SELECT t.id, t.price, p.price, p.wide, t.price + p.price AS b FROM t LEFT JOIN p ON t.k = p.key WHERE t.id < 5000', s).toSorted { it[0] } == few.collect {
            def p = it.k < 50 ? products[it.k] : null
            [it.id, it.price.doubleValue(), p?.price?.doubleValue(), p?.wide?.doubleValue(), p == null ? null : (it.price + p.price).doubleValue()] }
        // a column of this side that isn't kept, whose name one of the other side's then has
        assert one('SELECT a.id, p.price FROM (SELECT id, k FROM t WHERE price > 1 AND id < 5000) a JOIN p ON a.k = p.key', s).toSorted { it[0] } == few.findAll { it.k < 50 && it.price > 1 }.collect { [it.id, products[it.k].price.doubleValue()] }
        // several rows for a key
        def many = few.collectMany { t -> offers.findAll { it.key == t.k }.collect { [t, it] } }
        assert one('SELECT SUM(t.price * (1 - o.off)) AS s, COUNT(*) AS n FROM t JOIN o ON t.k = o.key WHERE t.id < 5000', s) == [[(many.sum { it[0].price * (1 - it[1].off) } as BigDecimal).doubleValue(), many.size() as long]]
        // how large a build side's values get is known from the values
        refuse(s, 'SELECT SUM(t.l * p.wide) FROM t JOIN p ON t.k = p.key', 'could overflow 64 bits')
        assert one('SELECT SUM(t.k * p.wide) FROM t JOIN p ON t.k = p.key', s)[0][0] == (rows.findAll { it.k < 50 }.sum { it.k * products[it.k].wide } as BigDecimal).doubleValue()
        // a side that is grouped gives DOUBLEs
        def means = offers.groupBy { it.key }.collectEntries { k, g -> [k, g*.off.max()] }
        assert one('SELECT COUNT(*) FROM t JOIN (SELECT key, MAX(off) AS m FROM o GROUP BY key) g ON t.k = g.key WHERE t.id < 5000 AND t.rate < g.m', s) == [[few.count { it.k < 40 && it.rate != null && it.rate < means[it.k] } as long]]
    }

    @Test
    void asStrings() {
        assert one('SELECT id, CAST(price AS VARCHAR) AS a, CAST(l AS VARCHAR) AS b FROM t WHERE id < 300').toSorted { it[0] } == rows.take(300).collect { [it.id, it.price.toPlainString(), it.l?.toPlainString()] }
    }

    @Test
    void rowGroupsAreRuledOut() {
        ['int32 v (DECIMAL(9,2))', 'int64 v (DECIMAL(9,2))', 'fixed_len_byte_array(4) v (DECIMAL(9,2))', 'fixed_len_byte_array(16) v (DECIMAL(30,2))', 'binary v (DECIMAL(9,2))'].eachWithIndex { String type, int n ->
            def d = dir.resolve("pruned$n")
            Files.createDirectories(d)
            (0..3).each { int f -> write(d.resolve("${f}.parquet"), "message m { required int32 id; optional $type; }", (0..<40).collect { [id: f * 40 + it, v: units(-5000L + (f * 40 + it) * 100, 2)] }) }
            def s = new XolveSql().table('t', d)
            [['v > 69.5', 119..159], ['v = -50.00', 0..0], ['v < -49.5', 0..0], ['v BETWEEN 29.5 AND 31', 80..81], ['v > 1000', []], ['v IS NULL', []]].each { String f, expected ->
                def r = s.execute("SELECT id FROM t WHERE $f".toString(), new CpuBackend())
                assert r.rows*.get(0).toSorted() == expected.toList().findAll { (it - 50) * 1.0G > 69.5G || !f.contains('69.5') }, "$type: $f"
                if (!type.startsWith('binary')) assert r.profile.join(' ') =~ /pruned/, "$type: $f: ${r.profile}"
            }
        }
    }

    private static void refuse(XolveSql on, String q, String why) {
        def e = assertThrows(RuntimeException, { one(q, on) }, q)
        assert e.message.contains(why), "$q: ${e.message}"
    }

    @Test
    void refusedRatherThanWrong() {
        refuse(sql, 'SELECT big * 100 FROM t', 'could overflow 64 bits')
        refuse(sql, 'SELECT -b FROM t', 'could overflow 64 bits')          // 20 digits, and no statistics to say how many are used
        refuse(sql, 'SELECT a.id FROM t a JOIN t b ON a.price = b.price', 'integer and string keys')
        // files of one table with the decimal point in different places
        def two = dir.resolve('two')
        Files.createDirectories(two)
        write(two.resolve('a.parquet'), 'message m { required int32 id; required int32 v (DECIMAL(9,2)); }', [[id: 1, v: 1.25G]])
        write(two.resolve('b.parquet'), 'message m { required int32 id; required int32 v (DECIMAL(9,3)); }', [[id: 2, v: 1.250G]])
        ['SELECT v FROM t', 'SELECT id FROM t WHERE v < 2', 'SELECT id FROM t WHERE v > 5', 'SELECT SUM(v * 100000000000) FROM t'].each { refuse(new XolveSql().table('t', two), it, "column 'v' is a DECIMAL(9,2) in a.parquet, but") }
        assert one('SELECT id FROM t', new XolveSql().table('t', two)).size() == 2
        // nor more digits, which the first file's type says there aren't
        Files.delete(two.resolve('b.parquet'))
        write(two.resolve('b.parquet'), 'message m { required int32 id; required int64 v (DECIMAL(12,2)); }', [[id: 2, v: 1.25G]])
        refuse(new XolveSql().table('t', two), 'SELECT v FROM t', "but is 'required int64 v (DECIMAL(12,2))' in b.parquet")
        // past 64 bits: the query stops at the value, whose column the table has
        def wide = dir.resolve('wide.parquet')
        ['fixed_len_byte_array(16)', 'binary'].each { String how ->
            write(wide, "message m { required int32 id; required $how v (DECIMAL(38,2)); }", [[id: 1, v: 1.25G], [id: 2, v: -123456789012345678901.50G]])
            refuse(new XolveSql().table('t', wide), 'SELECT v FROM t', '-123456789012345678901.50 in a DECIMAL(38,2) column')
            assert one('SELECT id FROM t', new XolveSql().table('t', wide)) == [[1], [2]]
            Files.delete(wide)
        }
        // more decimal places than there are digits: left out of the table
        write(wide, 'message m { required int32 id; required fixed_len_byte_array(16) v (DECIMAL(38,20)); }', [[id: 1, v: 1.25G.setScale(20)]])
        assert one('SELECT * FROM t', new XolveSql().table('t', wide)) == [[1]]
    }

    /** with a device: ./gradlew :xolve-sql:testDecimalsGpu */
    static void onDevice(Backend b) {
        def rows = data()
        def file = Files.createTempDirectory('xolve-decimal-columns').resolve('t.parquet')
        write(file, SCHEMA, rows)
        check(new XolveSql().table('t', file), rows, b)
        println "${b.name}: ${VALUES.size()} expressions and ${FILTERS.size()} filters over DECIMAL columns, ${rows.size()} rows, exactly"
    }
}
