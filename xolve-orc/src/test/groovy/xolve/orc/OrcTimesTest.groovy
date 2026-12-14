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

import org.apache.arrow.memory.RootAllocator
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector
import org.apache.hadoop.hive.ql.exec.vector.DateColumnVector
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector
import org.apache.orc.OrcFile
import org.apache.orc.TypeDescription
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.Query
import xolve.exec.CpuBackend
import xolve.expr.TimeFn
import xolve.memory.DeviceColumn
import xolve.ops.ValuesScan
import xolve.sql.ParquetTable
import xolve.sql.XolveSql

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Timestamp
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.temporal.ChronoUnit

import static org.junit.jupiter.api.Assertions.assertThrows

/**
 * DATE, TIMESTAMP and BIGINT columns of ORC files: those ORC's own writer makes, in other time zones
 * and calendars, and those Xolve writes, read back by ORC itself.
 */
class OrcTimesTest {
    static final TimeZone ZONE = TimeZone.default
    static final int ROWS = 25_000

    @TempDir
    Path dir

    /** Calcite's classes take the JVM's time zone as they load, and the tests here change it: so a query of each kind first */
    @BeforeAll
    static void calcite(@TempDir Path first) {
        def table = new OrcTable(write(first.resolve('t.orc'), events().take(10)))
        String q = "SELECT id, d, ts, EXTRACT(HOUR FROM ts) AS h FROM t WHERE ts > TIMESTAMP '1960-01-01 00:00:00' ORDER BY ts"
        assert OrcSqlTest.calcite('t', table, q).size() == new XolveSql().table('t', table).execute(q, new CpuBackend()).rows.size()
    }

    @AfterEach
    void zone() { TimeZone.default = ZONE }

    /** rows in time order, some values NULL; none in an hour a time zone skips or repeats (2 to 4 a.m.) */
    static List<Map<String, Object>> events(LocalDateTime start = LocalDateTime.of(1965, 3, 1, 21, 17, 3), long stepMicros = 88_777_777_777L) {
        (0..<ROWS).collect { int i ->
            def ts = start.plus(i * stepMicros, ChronoUnit.MICROS)
            if (ts.hour in 1..4) ts = ts.plusHours(5)
            [id: i, d: i % 13 == 6 ? null : ts.toLocalDate(), ts: i % 11 == 5 ? null : ts, big: i % 7 == 3 ? null : 5_000_000_000L + i * 3L]
        }
    }

    static final String SCHEMA = 'struct<id:int,d:date,ts:timestamp,big:bigint>'

    /** as an application would with ORC's writer: java.sql.Timestamps, in this JVM's time zone */
    static Path write(Path file, List<Map<String, Object>> rows, String schema = SCHEMA, boolean proleptic = true) {
        Files.createDirectories(file.parent)
        def type = TypeDescription.fromString(schema)
        def writer = OrcFile.createWriter(new org.apache.hadoop.fs.Path(file.toUri()), OrcFile.writerOptions(OrcScan.CONF).setSchema(type).setProlepticGregorian(proleptic))
        def batch = type.createRowBatch()
        rows.each { row ->
            int r = batch.size++
            type.fieldNames.eachWithIndex { String name, int c ->
                ColumnVector cv = batch.cols[c]
                def v = row[name]
                if (v == null) { cv.noNulls = false; cv.isNull[r] = true; return }
                if (cv instanceof TimestampColumnVector) cv.set(r, v instanceof Timestamp ? v : Timestamp.valueOf(v))
                else ((LongColumnVector) cv).vector[r] = v instanceof LocalDate ? v.toEpochDay() : v as long
            }
            if (batch.size == batch.maxSize) { writer.addRowBatch(batch); batch.reset() }
        }
        if (batch.size) writer.addRowBatch(batch)
        writer.close()
        file
    }

    static List<Map<String, Object>> rows(Query q) { q.execute(new CpuBackend()).rows }

    @Test
    void whatOrcWroteInAnyTimeZone() {
        def expected = events()
        ['America/New_York', 'Australia/Lord_Howe', 'UTC'].each { String writer ->
            TimeZone.default = TimeZone.getTimeZone(writer)
            def file = write(dir.resolve("${writer.replace('/', '-')}.orc"), expected)
            ['Europe/London', 'Asia/Kolkata', writer].each { String reader ->
                TimeZone.default = TimeZone.getTimeZone(reader)
                assert rows(OrcFormat.query(file)) == expected, "written in $writer, read in $reader"
            }
        }
    }

    /** what Xolve writes, read by ORC in the old way (java.sql.Timestamp, in the JVM's zone) and by Xolve */
    @Test
    void whatXolveWrites() {
        def old = [LocalDateTime.of(5, 1, 1, 0, 0), LocalDateTime.of(1500, 2, 28, 23, 59, 59, 999_999_000), LocalDateTime.of(1582, 10, 10, 6, 0), LocalDateTime.of(9998, 12, 31, 23, 0)]
        def expected = events() + old.withIndex().collect { LocalDateTime t, int i -> [id: ROWS + i, d: t.toLocalDate(), ts: t, big: null] }
        expected.each { it.remove('big') }
        def source = write(dir.resolve('source.orc'), events())
        TimeZone.default = TimeZone.getTimeZone('America/New_York')
        def file = dir.resolve('written.orc')
        new RootAllocator().withCloseable { alloc ->
            def stored = expected.collect { [id: it.id, d: it.d?.toEpochDay(), ts: it.ts == null ? null : TimeFn.micros(it.ts)] as Map<String, Object> }
            Query.from(new ValuesScan([DeviceColumn.int32('id'), DeviceColumn.date32('d'), DeviceColumn.timestamp('ts')], stored.iterator(), alloc))
                    .write(file, format: OrcFormat.INSTANCE, new CpuBackend())
        }
        assert rows(OrcFormat.query(file)) == expected

        def reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(file.toUri()), OrcFile.readerOptions(OrcScan.CONF))
        assert reader.schema.toString() == 'struct<id:int,d:date,ts:timestamp>' && reader.writerUsedProlepticGregorian()
        def batch = reader.schema.createRowBatch()
        def it = reader.rows()
        int row = 0
        while (it.nextBatch(batch)) {
            for (int r = 0; r < batch.size; r++, row++) {
                if (row >= ROWS) continue                 // java.sql.Timestamp has another calendar before 1582
                def e = expected[row]
                def t = (TimestampColumnVector) batch.cols[2]
                assert (t.noNulls || !t.isNull[r] ? t.asScratchTimestamp(r).toLocalDateTime() : null) == e.ts
                def d = (DateColumnVector) batch.cols[1]
                assert (d.noNulls || !d.isNull[r] ? LocalDate.ofEpochDay(d.vector[r]) : null) == e.d
            }
        }
        assert row == expected.size()
        def copy = dir.resolve('copy.orc')
        OrcFormat.query(source).write(copy, format: OrcFormat.INSTANCE, new CpuBackend())
        assert rows(OrcFormat.query(copy)) == events()
    }

    /** Hive writes days counted in the calendar that was Julian until 1582: the same year, month and day come out */
    @Test
    void theOldCalendar() {
        // 1 March 1200 and 4 October 1582 (the last Julian day), as Julian days count them
        def julian = { int y, int m, int d -> new GregorianCalendar(TimeZone.getTimeZone('UTC')).tap { clear(); set(y, m - 1, d) }.timeInMillis.intdiv(86_400_000L) as long }
        TimeZone.default = TimeZone.getTimeZone('UTC')
        def file = write(dir.resolve('hive.orc'), [
                [id: 0, d: julian(1200, 3, 1), ts: Timestamp.valueOf('1200-03-01 10:20:30.456789')],
                [id: 1, d: julian(1582, 10, 4), ts: Timestamp.valueOf('1582-10-04 23:00:00')],
                [id: 2, d: julian(2026, 1, 30), ts: Timestamp.valueOf('2026-01-30 21:17:03.5')]], SCHEMA, false)
        assert rows(OrcFormat.query(file)).collect { [it.d, it.ts] } == [
                [LocalDate.of(1200, 3, 1), LocalDateTime.of(1200, 3, 1, 10, 20, 30, 456_789_000)],
                [LocalDate.of(1582, 10, 4), LocalDateTime.of(1582, 10, 4, 23, 0)],
                [LocalDate.of(2026, 1, 30), LocalDateTime.of(2026, 1, 30, 21, 17, 3, 500_000_000)]]
    }

    @Test
    void inSqlAsCalciteAndAsFromParquet() {
        // whole milliseconds, which is what Calcite's own runtime holds
        def data = events().collect { it + [ts: it.ts?.truncatedTo(ChronoUnit.MILLIS)] }
        def orc = write(dir.resolve('t/events.orc'), data), parquet = dir.resolve('events.parquet')
        OrcFormat.query(orc).write(parquet, new CpuBackend())
        def table = new OrcTable(orc.parent)
        ["SELECT id, d, ts, big FROM events WHERE ts >= TIMESTAMP '1969-12-01 00:00:00' AND ts < TIMESTAMP '1970-02-01 00:00:00'",
         "SELECT id FROM events WHERE d BETWEEN DATE '1980-01-01' AND DATE '1980-06-30' AND EXTRACT(HOUR FROM ts) > 12",
         'SELECT EXTRACT(YEAR FROM d) AS y, COUNT(*) AS n, MIN(ts) AS lo, MAX(ts) AS hi, COUNT(big) AS b FROM events GROUP BY EXTRACT(YEAR FROM d)',
         'SELECT COUNT(*) AS n, SUM(big) AS s, MIN(big) AS lo, MAX(big) AS hi, MIN(d) AS a, MAX(d) AS z FROM events',
         'SELECT id, ts, big FROM events ORDER BY ts DESC LIMIT 5',
         'SELECT id, big + id AS s, MOD(big, 10) AS m FROM events WHERE big > 5000000300 AND big - id < 5000000900',
         'SELECT COUNT(*) AS n FROM events WHERE ts IS NULL OR d IS NULL'].each { String q ->
            def mine = new XolveSql().table('events', table).execute(q, new CpuBackend()).rows
            assert mine.size() > 0, q
            def same = { List a, List b -> q.contains('ORDER BY') ? a == b : a.toSet() == b.toSet() }
            assert same(mine, new XolveSql().table('events', new ParquetTable(parquet)).execute(q, new CpuBackend()).rows), q
            def calcite = OrcSqlTest.calcite('events', table, q).collect { r -> r.collect { plain(it) } }
            def m = mine.collect { r -> r.collect { plain(it) } }
            assert same(m, calcite), "$q: ${(m - calcite).take(3)} vs ${(calcite - m).take(3)}"
        }
    }

    /** JDBC's dates and times, in this JVM's zone, as java.time's; numbers as they print */
    static Object plain(Object v) {
        v instanceof Timestamp ? v.toLocalDateTime() : v instanceof java.sql.Date ? v.toLocalDate() : v instanceof Number ? new BigDecimal(v.toString()).stripTrailingZeros().toPlainString() : v
    }

    @Test
    void aDateFilterSkipsRowGroups() {
        def data = events(), file = write(dir.resolve('p/events.orc'), data)
        TimeZone.default = TimeZone.getTimeZone('America/Sao_Paulo')      // midnight didn't exist on some days
        def sql = new XolveSql().table('events', new OrcTable(file.parent))
        def cut = data[8_000].d
        [['d <', { it < cut }, 10_000], ['d >=', { it >= cut }, 25_000], ['d >', { it > cut.plusYears(45) }, 10_000], ['d =', { it == cut }, 10_000], ['d <>', { it != cut }, 25_000]].each { String op, Closure keep, int most ->
            def at = op == 'd >' ? cut.plusYears(45) : cut
            OrcScan.rowsRead.set(0)
            def ids = sql.execute("SELECT id FROM events WHERE $op DATE '$at'".toString(), new CpuBackend()).rows.collect { it[0] }.sort()
            assert ids == data.findAll { it.d != null && keep(it.d) }*.id, op
            assert ids && OrcScan.rowsRead.get() <= most, "$op: ${OrcScan.rowsRead.get()} rows read"
        }
    }

    @Test
    void whatItLeavesOutOrRefuses() {
        def file = write(dir.resolve('n/nanos.orc'), [[id: 1, ts: Timestamp.valueOf('2026-01-30 21:17:03.123456789')]])
        def e = assertThrows(Exception) { rows(OrcFormat.query(file)) }
        assert "$e ${e.cause}".contains("Column 'ts' has a TIMESTAMP with 123456789 nanoseconds")
        assert rows(OrcFormat.query(file).project(id: 'id')) == [[id: 1]]

        def instant = write(dir.resolve('i/instant.orc'), [[id: 1, at: Timestamp.valueOf('2026-01-30 21:17:03')]], 'struct<id:int,at:timestamp with local time zone>')
        assert new XolveSql().table('t', new OrcTable(instant.parent)).execute('SELECT * FROM t', new CpuBackend()).rows == [[1]]
        assert new XolveSql().table('t', new OrcTable(instant.parent)).execute('SELECT * FROM t WHERE id > 0', new CpuBackend()).rows == [[1]]
        assert assertThrows(UnsupportedOperationException) { OrcFormat.query(instant).filter('at != null').execute(new CpuBackend()) }.message.contains("'at' of ORC type")
    }
}
