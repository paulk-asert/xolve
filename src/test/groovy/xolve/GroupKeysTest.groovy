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

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.DateDayVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.TimeStampMicroVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.types.pojo.Field
import org.junit.jupiter.api.Test
import xolve.memory.DeviceBatch
import xolve.ops.HashAggregate
import xolve.ops.Operator

import static xolve.ops.HashAggregate.*

/** GROUP BY's groups and their aggregates against a plain map of lists, for every type of key, one or several */
class GroupKeysTest {
    static final int BATCH = 20_000     // enough rows for several threads to look up keys, and for the aggregates to be worked out side by side

    /** strings that packing, hashing or comparing carelessly would take for one another */
    static final List<String> STRINGS = ['', '\0', '\0\0', 'a', 'a\0', '\0a', 'abcdefg', 'abcdefgh', 'abcdefgi', 'abcdefgh\0', 'bbcdefgh', 'é', 'ééé', 'éééé',
                                         'ÿ', 'a string of more than sixteen bytes', 'a string of more than sixteen bytez', '日本語', '日本語日本語']

    static final Map<String, Closure> KEYS = [
            i : { Random r -> r.nextInt(50) - 25 },
            I : { Random r -> [Integer.MIN_VALUE, Integer.MAX_VALUE, 0, -1][r.nextInt(4)] },
            d : { Random r -> r.nextInt(40) - 20 },
            l : { Random r -> [Long.MIN_VALUE, Long.MAX_VALUE, 0L, -1L, 1L << 32, 1L][r.nextInt(6)] },
            t : { Random r -> (r.nextInt(30) - 15) * 1_000_003L },
            f : { Random r -> [0f, -0f, 1.5f, Float.NaN, Float.POSITIVE_INFINITY, Float.MIN_VALUE][r.nextInt(6)] },
            g : { Random r -> [0d, -0d, 0.1d, Double.NaN, Double.NEGATIVE_INFINITY, Double.MIN_VALUE][r.nextInt(6)] },
            s : { Random r -> STRINGS[r.nextInt(STRINGS.size())] },
            m : { Random r -> r.nextInt(5000) },                                       // more groups than there is room for at first
            n : { Random r -> "customer number ${r.nextInt(5000)}".toString() },
            b : { Random r -> r.nextBoolean() }]

    static FieldVector vector(String name, RootAllocator a) {
        switch (name) {
            case ['i', 'I', 'm']: return new IntVector(name, a)
            case 'd': return new DateDayVector(name, a)
            case ['l', 'whole']: return new BigIntVector(name, a)
            case 't': return new TimeStampMicroVector(name, a)
            case 'f': return new Float4Vector(name, a)
            case ['g', 'x']: return new Float8Vector(name, a)
            case 'b': return new BitVector(name, a)
            default: return new VarCharVector(name, a)
        }
    }

    /** rows as batches, with those that {@code keep} says no to left out by the selection */
    static class Rows implements Operator {
        final RootAllocator allocator
        final List<String> columns
        final List<Map> rows
        final boolean select
        int at
        DeviceBatch batch
        final Operator.Stats stats = new Operator.Stats('rows')

        Rows(RootAllocator allocator, List<String> columns, List<Map> rows, boolean select) { this.allocator = allocator; this.columns = columns; this.rows = rows; this.select = select }

        Map<String, Field> getOutputFields() { columns.collectEntries { String c -> def v = vector(c, allocator); def f = v.field; v.close(); [c, f] } }
        List<Operator> getChildren() { [] }

        DeviceBatch next() {
            batch?.close()
            batch = null
            if (at >= rows.size()) return null
            def some = rows.subList(at, Math.min(rows.size(), at + BATCH))
            at += some.size()
            batch = new DeviceBatch((some.size() + 7) & ~7)
            columns.each { String c ->
                def v = vector(c, allocator)
                v.allocateNew()
                some.eachWithIndex { Map row, int r ->
                    def x = row[c]
                    if (x == null) v.setNull(r)
                    else if (v instanceof VarCharVector) v.setSafe(r, ((String) x).getBytes('UTF-8'))
                    else if (v instanceof BitVector) v.setSafe(r, x ? 1 : 0)
                    else v.setSafe(r, x)
                }
                batch.addVector(v)
            }
            batch.rowCount = some.size()
            if (select) {
                batch.selection = new DeviceBatch.Bitmap(allocator, batch.capacity)
                some.eachWithIndex { Map row, int r -> batch.selection.set(r, (boolean) row.keep) }
            }
            batch
        }

        void close() { batch?.close() }
    }

    static final List<Agg> AGGS = [sum('x', 'sx'), avg('x', 'ax'), min('x', 'nx'), max('x', 'mx'), count('x', 'cx'), count(null, 'c'), sum('whole', 'sw'), avg('whole', 'aw'),
                                   min('whole', 'nw'), max('whole', 'mw'), stddev('x', 'dx'), approxCountDistinct('whole', 'uw')]

    static List<List> xolve(List<Map> rows, List<String> keys, boolean select, List<Agg> aggs = AGGS) {
        new RootAllocator().withCloseable { allocator ->
            def agg = new HashAggregate(new Rows(allocator, (keys + ['x', 'whole']).unique(), rows, select), keys, aggs, allocator)
            try {
                def out = agg.next()
                assert agg.next() == null
                (0..<out.rowCount).collect { int r -> (keys + aggs*.alias).collect { String c -> plain(out.vector(c), r) } }
            } finally {
                agg.close()
            }
        }
    }

    static Object plain(FieldVector v, int r) {
        if (v.isNull(r)) return null
        if (v instanceof VarCharVector) return new String(v.get(r), 'UTF-8')
        v instanceof BitVector ? v.get(r) == 1 : v.get(r)
    }

    /** the same, the long way; groups in the order their first rows come */
    static List<List> reference(List<Map> rows, List<String> keys, boolean select) {
        Map<List, List<Map>> groups = new LinkedHashMap<>()
        rows.each { Map row -> if (!select || row.keep) groups.computeIfAbsent(keys.collect { row[it] }, { [] }) << row }
        groups.collect { List key, List<Map> g ->
            def xs = g*.x.findAll { it != null } as List<Double>, ws = g*.whole.findAll { it != null } as List<Long>
            double sum = 0d
            xs.each { sum += it }
            def exact = ws.collect { BigInteger.valueOf(it) }.sum() as BigInteger
            key + [xs ? sum : null, xs ? sum / xs.size() : null, xs.min(), xs.max(), (long) xs.size(), (long) g.size(),
                   ws ? exact.doubleValue() : null, ws ? exact.doubleValue() / ws.size() : null, ws.min(), ws.max()]
        }
    }

    static List<Map> rows(Random r, List<String> keys, int n, double nulls) {
        (0..<n).collect {
            Map row = keys.collectEntries { String k -> [k, r.nextDouble() < nulls ? null : KEYS[k](r)] }
            row.x = r.nextDouble() < nulls ? null : r.nextGaussian() * 1e3
            row.whole = r.nextDouble() < nulls ? null : r.nextBoolean() ? r.nextLong() : (long) r.nextInt(10)
            row.keep = r.nextInt(3) > 0
            row
        }
    }

    static void check(List<Map> rows, List<String> keys, boolean select) {
        def want = reference(rows, keys, select), got = xolve(rows, keys, select)
        assert got.size() == want.size(), "$keys"
        int exact = keys.size() + 10                   // the spread and the sketch after them have tests of their own (StddevTest, SketchesTest)
        [got, want].transpose().each { List g, List w -> assert g.take(exact) == w, "$keys" }
    }

    @Test
    void everyTypeOfKeyAlone() {
        def r = new Random(1)
        KEYS.keySet().each { String k ->
            [0d, 0.1d].each { double nulls -> check(rows(r, [k], 2 * BATCH + 77, nulls), [k], nulls > 0d) }
        }
    }

    @Test
    void severalKeys() {
        def r = new Random(2)
        [['s', 'i'], ['n', 'm'], ['l', 'I', 'd'], ['f', 'g', 't', 's'], ['s', 'b'], KEYS.keySet().toList()].each { List<String> keys ->
            [0d, 0.2d].each { double nulls -> check(rows(r, keys, BATCH + 1234, nulls), keys, nulls == 0d) }
        }
    }

    /** NULLs in different columns, and beside values that look like what is stored for one */
    @Test
    void nullsAreKeysOfTheirOwn() {
        def rows = [[i: null, s: ''], [i: 0, s: null], [i: 0, s: ''], [i: null, s: null], [i: 0, s: ''], [i: null, s: '']].collect { it + [x: 1d, whole: 1L, keep: true] }
        assert xolve(rows, ['i', 's'], false, [count(null, 'c')]) == [[null, '', 2L], [0, null, 1L], [0, '', 2L], [null, null, 1L]]
        assert xolve(rows, ['i'], false, [count(null, 'c')]) == [[null, 3L], [0, 3L]]
        assert xolve(rows, ['s'], false, [count(null, 'c')]) == [['', 4L], [null, 2L]]
    }

    /** enough strings, alike but for their ends, that some have the same 32-bit hash (about 20 pairs by chance) */
    @Test
    void stringsWithTheSameHashAreTwoGroups() {
        int n = 400_000
        new RootAllocator().withCloseable { allocator ->
            new VarCharVector('s', allocator).withCloseable { v ->
                v.allocateNew(n * 20L, n)
                (0..<n).each { int r -> v.setSafe(r, "customer ${r}".toString().getBytes('UTF-8')) }
                v.valueCount = n
                def groups = new xolve.ops.GroupKeys([v])
                int[] slots = new int[n]
                groups.assign([v], slots, n)
                assert groups.size == n
                Arrays.fill(slots, 0)
                groups.assign([v], slots, n)                    // and each finds its own again
                assert groups.size == n
                assert (0..<n).every { int r -> slots[r] == r }
            }
        }
    }

    @Test
    void otherTypesAreRefusedByName() {
        new RootAllocator().withCloseable { allocator ->
            new org.apache.arrow.vector.VarBinaryVector('bytes', allocator).withCloseable { v ->
                def e = org.junit.jupiter.api.Assertions.assertThrows(UnsupportedOperationException) { new xolve.ops.GroupKeys([v]) }
                assert e.message == "GROUP BY bytes: a key can't be of type Binary"
            }
        }
    }

    @Test
    void noAggregatesNoKeysAndNoRows() {
        def r = new Random(3)
        def many = rows(r, ['m'], BATCH * 2, 0.05d)
        assert xolve(many, ['m'], false, []) == reference(many, ['m'], false).collect { it.take(1) }       // SELECT DISTINCT
        check(many, [], true)
        assert xolve([], ['s'], false) == []
        def nothing = [null, null, null, null, 0L, 0L, null, null, null, null, null, 0L]
        assert xolve([], [], false) == [nothing]
        assert xolve(many.collect { it + [keep: false] }, [], true) == [nothing]                           // rows, but none that count
        assert xolve(many.collect { it + [keep: false] }, ['m'], true) == []
    }
}
