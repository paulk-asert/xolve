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

import groovy.transform.CompileStatic
import org.apache.arrow.vector.FieldVector
import xolve.expr.Expr
import xolve.expr.RowEvaluator
import xolve.memory.DeviceBatch

import java.util.stream.IntStream

/**
 * The first host steps after a GROUP BY (or after the query, where it has none): its HAVING, the projections around
 * it and an ORDER BY, over the batches of groups. They are worked out from the batch's columns, on several threads,
 * and only as far as a row needs. A column nothing asks for isn't read, and a group the HAVING leaves out never
 * becomes a row. Nor does one that an ORDER BY ... LIMIT has no place for: only its sort keys are worked out, and
 * the rows held are those that can still be among the first. {@link RowEvaluator} gives the values, as it does for
 * the steps that take rows (whatever comes after the ORDER BY).
 */
@CompileStatic
class GroupRows {
    /** groups one thread takes at a time */
    private static final int AT_ONCE = 4096

    private final List<String> columns
    private final List<XolveSql.HostStep> steps
    /** the ORDER BY or LIMIT after them, if that comes next */
    private final XolveSql.SortStep sort
    /** where its keys are among the outputs */
    private final int[] keys
    private final Order order
    /** the rows that can still be among those the sort needs; and the last of them in order, once there are as many as needed */
    private List<Held> held = []
    private Held last
    /** rows in the batches so far */
    private long seen
    /** the names the last step leaves, in order */
    final List<String> outputs

    private GroupRows(List<String> columns, List<XolveSql.HostStep> steps, XolveSql.SortStep sort) {
        this.columns = columns
        this.steps = steps
        this.sort = sort
        List<String> names = columns
        for (XolveSql.HostStep s : steps) if (s instanceof XolveSql.ProjectStep) names = ((XolveSql.ProjectStep) s).outputs.keySet().toList()
        this.outputs = names
        this.keys = sort == null ? null : sort.keys.collect { names.indexOf(it) } as int[]
        this.order = sort == null ? null : new Order(sort, keys)
    }

    /** for as many of the plan's first steps as are filters and projections, and a sort after them; {@code columns}: those of the query's batches it has */
    static GroupRows of(List<String> columns, List<XolveSql.HostStep> host) {
        def steps = host.takeWhile { it instanceof XolveSql.FilterStep || it instanceof XolveSql.ProjectStep }
        def next = host[steps.size()]
        // a column can be in the output twice, and is read once
        new GroupRows(new ArrayList<>(new LinkedHashSet<>(columns)), steps, next instanceof XolveSql.SortStep ? (XolveSql.SortStep) next : null)
    }

    /** how many of the plan's steps are done here */
    int getTaken() { steps.size() + (sort == null ? 0 : 1) }

    /** whether the batches go to {@link #keep}, and the rows come from {@link #kept}; otherwise {@link #each} gives them */
    boolean getSorts() { sort != null }

    /** whether no further batch can change the rows: a LIMIT without an ORDER BY has all it needs */
    boolean getEnough() { sort != null && (sort.needed == 0L || (keys.length == 0 && held.size() >= sort.needed)) }

    /** takes a batch's groups into the rows the sort holds */
    void keep(DeviceBatch batch) {
        held.addAll(each(batch, (Made<Held>) null))
        seen += batch.rowCount
        // not after each batch: a large LIMIT would sort the same rows again and again
        if (held.size() >= 2 * Math.min(sort.needed, (long) Integer.MAX_VALUE)) {
            held = first(held)
            last = held[-1]
        }
    }

    /** the sort's rows, in order and past its OFFSET, when every batch has been taken */
    public <T> List<T> kept(Made<T> row) {
        List<Held> rows = first(held)
        List<T> all = []
        for (int r = sort.offset; r < rows.size(); r++) all << row.from(rows[r].values)
        all
    }

    /** as many of the rows as the sort needs, in order */
    private List<Held> first(List<Held> rows) {
        Held[] all = rows.toArray(new Held[0])
        if (keys.length > 0) Arrays.parallelSort(all, order)
        new ArrayList<>(Arrays.asList(all).subList(0, (int) Math.min((long) all.length, sort.needed)))
    }

    /** a row the sort holds, and its place among all the rows */
    @CompileStatic
    private static final class Held {
        final Object[] values
        long at

        Held(int size) { values = new Object[size] }
    }

    /**
     * The order of two rows; those with equal keys stay as they came. Their places say so, as {@link Arrays#parallelSort} doesn't
     * keep them, though its documentation says it does. (A class, not a closure: one as a Comparator is called by reflection.)
     */
    @CompileStatic
    private static final class Order implements Comparator<Held> {
        private final XolveSql.SortStep sort
        private final int[] keys

        Order(XolveSql.SortStep sort, int[] keys) { this.sort = sort; this.keys = keys }

        int compare(Held a, Held b) {
            Object[] x = a.values, y = b.values
            for (int k = 0; k < keys.length; k++) {
                int c = sort.compare(x[keys[k]], y[keys[k]], k)
                if (c != 0) return c
            }
            Long.compare(a.at, b.at)
        }
    }

    /**
     * What {@code row} makes of each group that is left, in the groups' order. It is called on several threads.
     * An error is the first group's that has one, as it would be a row at a time.
     */
    public <T> List<T> each(DeviceBatch batch, Made<T> row) {
        FieldVector[] vectors = new FieldVector[columns.size()]
        for (int c = 0; c < vectors.length; c++) vectors[c] = batch.vector(columns[c])
        int n = batch.rowCount, parts = (n + AT_ONCE - 1).intdiv(AT_ONCE) as int
        List<T>[] made = new List[parts]
        RuntimeException[] failed = new RuntimeException[parts]
        def range = IntStream.range(0, parts)
        (parts > 1 ? range.parallel() : range).forEach { int p ->
            // kept, not thrown: a parallel stream may rethrow another part's, or a copy without its message
            try {
                made[p] = part(batch, vectors, p * AT_ONCE, Math.min(n, (p + 1) * AT_ONCE), row)
            } catch (RuntimeException e) {
                failed[p] = e
            }
        }
        List<T> all = []
        for (int p = 0; p < parts; p++) {
            if (failed[p] != null) throw failed[p]
            all.addAll(made[p])
        }
        all
    }

    /** a row from its values, in the order of {@link #outputs}; a class of its own, with what it needs in fields (as {@link Source}) */
    static interface Made<T> {
        T from(Object[] values)
    }

    /** a part's rows, or with a sort those that {@link #best} keeps ({@code row} isn't asked) */
    private <T> List<T> part(DeviceBatch batch, FieldVector[] vectors, int from, int to, Made<T> row) {
        // a layer for the batch's columns and one for each projection, each reading the one below
        def place = new Place()
        Layer top = new Layer(columns, vectors.collect { new Read(it, place) })
        List<Layer> layers = [top]
        List<Source> conditions = []
        for (XolveSql.HostStep s : steps) {
            if (s instanceof XolveSql.FilterStep) {
                conditions << new Computed(((XolveSql.FilterStep) s).condition, top)
            } else {
                Layer below = top
                def outputs = ((XolveSql.ProjectStep) s).outputs
                top = new Layer(outputs.keySet(), outputs.values().collect { new Computed(it, below) })
                layers << top
            }
        }
        // arrays, of objects to call: one from a list, or handed on from an array, is a dynamic cast ({@link Source})
        Layer[] all = layers.toArray(new Layer[0])
        Source[] having = conditions.toArray(new Source[0])
        if (sort != null) return (List<T>) best(batch, place, all, having, from, to)
        List<T> out = []
        for (int r = from; r < to; r++) {
            if (!batch.isSelected(r)) continue
            if (!has(r, place, all, having)) continue
            Object[] values = new Object[top.size]
            for (int c = 0; c < values.length; c++) values[c] = top.at(c)
            out << row.from(values)
        }
        out
    }

    /** goes to row {@code r}, and says whether the filters keep it */
    private static boolean has(int r, Place place, Layer[] all, Source[] having) {
        place.row = r
        for (int l = 0; l < all.length; l++) all[l].forget()
        for (int i = 0; i < having.length; i++) if (having[i].value() != Boolean.TRUE) return false
        true
    }

    /** the part's rows that can still be among those the sort needs */
    private List<Held> best(DeviceBatch batch, Place place, Layer[] all, Source[] having, int from, int to) {
        Layer top = all[all.length - 1]
        Held worst = last
        long full = 2 * Math.min(sort.needed, (long) Integer.MAX_VALUE)
        List<Held> out = []
        def next = new Held(top.size)
        for (int r = from; r < to; r++) {
            if (!batch.isSelected(r) || !has(r, place, all, having)) continue
            Object[] values = next.values
            next.at = seen + r
            if (worst != null) {
                for (int k = 0; k < keys.length; k++) values[keys[k]] = top.at(keys[k])
                if (order.compare(next, worst) > 0) continue
            }
            for (int c = 0; c < values.length; c++) values[c] = top.at(c)
            out << next
            next = new Held(top.size)
            if (out.size() >= full) {
                out = first(out)
                worst = out[-1]
            }
        }
        out
    }

    /** columns by name for one row at a time, each worked out once, when first asked for */
    @CompileStatic
    private static final class Layer implements RowEvaluator.Row {
        private final Map<String, Integer> index = new HashMap<>()
        private final Source[] sources
        private final Object[] values
        private final boolean[] known
        final int size

        Layer(Collection<String> names, List<? extends Source> sources) {
            for (String n : names) index.put(n, index.size())
            size = index.size()
            this.sources = sources.toArray(new Source[0])
            values = new Object[size]
            known = new boolean[size]
        }

        void forget() { Arrays.fill(known, false) }

        Object get(String column) {
            int c = index.getOrDefault(column, -1).intValue()
            if (c < 0) throw new IllegalArgumentException("no column '$column' in ${index.keySet()}")
            at(c)
        }

        Object at(int c) {
            if (!known[c]) {
                values[c] = sources[c].value()
                known[c] = true
            }
            values[c]
        }
    }

    /**
     * Where a value comes from. An object, with what it needs in fields of its own: {@code f(array[i])} makes
     * Groovy cast the element through a dynamic call, where threads wait for each other, and {@code array[i].f()} doesn't.
     */
    @CompileStatic
    private static abstract class Source {
        abstract Object value()
    }

    /** which row of the batch a part is at */
    @CompileStatic
    private static final class Place {
        int row
    }

    @CompileStatic
    private static final class Read extends Source {
        private final FieldVector vector
        private final Place place

        Read(FieldVector vector, Place place) { this.vector = vector; this.place = place }

        Object value() { XolveSql.value(vector, place.row) }
    }

    @CompileStatic
    private static final class Computed extends Source {
        private final Expr expr
        private final Layer below

        Computed(Expr expr, Layer below) { this.expr = expr; this.below = below }

        Object value() { RowEvaluator.eval(expr, below) }
    }
}
