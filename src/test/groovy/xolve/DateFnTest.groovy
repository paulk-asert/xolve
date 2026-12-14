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
package xolve

import groovy.transform.CompileStatic
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.IntVector
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.expr.*
import xolve.memory.DeviceColumn
import xolve.ops.ComputeOperator
import xolve.ops.ValuesScan

import java.nio.file.Path
import java.time.LocalDate

import static xolve.expr.Exprs.col
import static xolve.ops.HashAggregate.count

/**
 * Date kernels against java.time: every day from year 1 to year 9999, and days far outside, for
 * every function. Runs on the CPU backend under `gradle test`; main runs it on the GPU (testGpu).
 */
class DateFnTest {
    static final List FIELDS = [DeviceColumn.int32('d'), DeviceColumn.int32('e')]
    static final List<DateFn> FUNCTIONS = DateFn.PARTS.collect { DateFn.part(it, col('d')) } +
            (DateFn.UNITS - 'day').collect { (DateFn) DateFn.trunc(it, col('d')) } + DateFn.UNITS.collect { DateFn.diff(it, col('d'), col('e')) } +
            [DateFn.add('day', -40, col('d')), DateFn.add('month', 1, col('d')), DateFn.add('month', -13, col('d')), DateFn.add('quarter', 5, col('d')), DateFn.add('year', -4, col('d'))]
    static final int FIRST = (int) LocalDate.of(1, 1, 1).toEpochDay(), LAST = (int) LocalDate.of(9999, 12, 31).toEpochDay()

    /** the values of three functions at a time (a GPU kernel takes only so many buffers) */
    @CompileStatic
    static long check(Backend backend, Iterator<Map<String, Object>> rows, List<DateFn> functions, int batch = 1 << 16) {
        long n = 0
        def alloc = new RootAllocator()
        Map<String, Expr> outputs = [d: (Expr) col('d'), e: (Expr) col('e')]
        functions.eachWithIndex { DateFn f, int i -> outputs["f$i".toString()] = f }
        def op = new ComputeOperator(new ValuesScan(FIELDS as List<org.apache.arrow.vector.types.pojo.Field>, rows, alloc, batch), null, outputs, backend, alloc)
        try {
            for (def b = op.next(); b != null; b = op.next()) {
                def d = (IntVector) b.vector('d'), e = (IntVector) b.vector('e')
                for (int i = 0; i < functions.size(); i++) {
                    def f = functions[i]
                    def v = (IntVector) b.vector("f$i")
                    boolean two = f.args.size() > 1
                    for (int r = 0; r < b.rowCount; r++) {
                        if (d.isNull(r) || (two && e.isNull(r))) {
                            if (!v.isNull(r)) throw new AssertionError((Object) "$f of NULL is ${v.get(r)}")
                            continue
                        }
                        int want = DateFn.eval(f.function, f.amount, d.get(r), two ? e.get(r) : 0)
                        if (v.isNull(r) || v.get(r) != want) {
                            throw new AssertionError((Object) "$f of ${LocalDate.ofEpochDay(d.get(r))}${two ? " to ${LocalDate.ofEpochDay(e.get(r))}" : ''} on ${backend.name}: ${v.getObject(r)}, not $want")
                        }
                    }
                }
                n += b.rowCount
            }
        } finally {
            op.close()
            alloc.close()
        }
        n
    }

    /** every day, each with another date to count to, some of them NULL */
    static Iterator<Map<String, Object>> everyDay() {
        def rnd = new Random(3)
        java.util.stream.IntStream.rangeClosed(FIRST, LAST).mapToObj { int d ->
            [d: d % 1001 == 0 ? null : d, e: d % 777 == 0 ? null : FIRST + rnd.nextInt(LAST - FIRST)] as Map<String, Object>
        }.iterator()
    }

    static Iterator<Map<String, Object>> farOff() {
        def rnd = new Random(4)
        (0..<200_000).collect { [d: rnd.nextInt(2_000_000_000) - 1_000_000_000, e: rnd.nextInt(2_000_000_000) - 1_000_000_000] as Map<String, Object> }.iterator()
    }

    @Test
    void everyDayOfTheCalendar() {
        assert FUNCTIONS.size() == 22
        assert check(new CpuBackend(), everyDay(), FUNCTIONS) == LAST - FIRST + 1
        check(new CpuBackend(), farOff(), FUNCTIONS)
    }

    @Test
    void theHostAgrees() {
        (0..2000).each { int i ->
            int d = FIRST + i * 1823, e = LAST - i * 977
            FUNCTIONS.each { f ->
                int want = DateFn.eval(f.function, f.amount, d, f.args.size() > 1 ? e : 0)
                assert RowEvaluator.eval(f, [d: d, e: e]) == want
                assert RowEvaluator.eval(f, [d: LocalDate.ofEpochDay(d), e: LocalDate.ofEpochDay(e)]) == want        // a date on the host
                def folded = Simplifier.simplify(f.over(f.args.collect { new Lit(((Col) it).name == 'd' ? d : e, 'int') }))
                assert folded instanceof Lit && folded.value == want
            }
        }
        assert RowEvaluator.eval(FUNCTIONS[0], [d: null]) == null
    }

    @Test
    void inTheDsl(@TempDir Path dir) {
        def start = LocalDate.of(2023, 11, 20)
        def rows = (0..<3000).collect { [id: it, day: it % 17 == 0 ? null : (int) start.plusDays(it % 900).toEpochDay()] as Map<String, Object> }
        JoinTest.write(dir.resolve('d.parquet'), 'message t { required int32 id; optional int32 day (DATE); }', rows)
        def q = { Query.parquet(dir.resolve('d.parquet')) }
        def dates = rows.findAll { it.day != null }.collectEntries { [it.id, LocalDate.ofEpochDay((int) it.day)] }
        assert q().filter('year(day) == 2024 && month(day) >= 10').project(id: 'id').execute(new CpuBackend()).rows*.id as Set ==
                dates.findAll { k, v -> v.year == 2024 && v.monthValue >= 10 }.keySet()
        def byMonth = q().filter('day != null').project(m: "trunc(day, 'month')").aggregate(['m'], count()).execute(new CpuBackend()).rows.collectEntries { [it.m, it.count] }
        assert byMonth == dates.values().groupBy { (int) it.withDayOfMonth(1).toEpochDay() }.collectEntries { k, v -> [k, v.size() as long] }
    }

    static void main(String[] args) {
        Backend backend = TornadoBackend.available() ? new TornadoBackend() : new CpuBackend()
        long n = 0
        FUNCTIONS.collate(3).each { fs -> n = check(backend, everyDay(), fs); check(backend, farOff(), fs) }
        println String.format('%s: %d date functions over %,d days, all as java.time has them', backend.name, FUNCTIONS.size(), n)
    }
}
