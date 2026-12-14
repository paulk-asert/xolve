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
 * The host steps straight after a GROUP BY, its HAVING and the projections around it, over a batch of groups:
 * worked out from the batch's columns, on several threads, and only as far as a row needs. A column nothing asks
 * for isn't read, and a group the HAVING leaves out never becomes a row. {@link RowEvaluator} gives the values, as
 * it does for the steps that take rows (an ORDER BY, and whatever comes after one).
 */
@CompileStatic
class GroupRows {
    /** groups one thread takes at a time */
    private static final int AT_ONCE = 4096

    private final List<String> columns
    private final List<XolveSql.HostStep> steps
    /** the names the last step leaves, in order */
    final List<String> outputs

    private GroupRows(List<String> columns, List<XolveSql.HostStep> steps) {
        this.columns = columns
        this.steps = steps
        List<String> names = columns
        for (XolveSql.HostStep s : steps) if (s instanceof XolveSql.ProjectStep) names = ((XolveSql.ProjectStep) s).outputs.keySet().toList()
        this.outputs = names
    }

    /** for as many of the plan's first steps as are filters and projections; {@code columns}: those of the query's batches it has */
    static GroupRows of(List<String> columns, List<XolveSql.HostStep> host) {
        // a column can be in the output twice, and is read once
        new GroupRows(new ArrayList<>(new LinkedHashSet<>(columns)), host.takeWhile { it instanceof XolveSql.FilterStep || it instanceof XolveSql.ProjectStep })
    }

    /** how many of the plan's steps are done here */
    int getTaken() { steps.size() }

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

    /** a row from its values, in the order of {@link #outputs} */
    static interface Made<T> {
        T from(Object[] values)
    }

    private <T> List<T> part(DeviceBatch batch, FieldVector[] vectors, int from, int to, Made<T> row) {
        // a layer for the batch's columns and one for each projection, each reading the one below
        def bottom = new Read(columns, vectors)
        Layer top = bottom
        List<Layer> layers = [(Layer) bottom]
        List<Expr> conditions = []
        List<Layer> over = []
        for (XolveSql.HostStep s : steps) {
            if (s instanceof XolveSql.FilterStep) {
                conditions << ((XolveSql.FilterStep) s).condition
                over << top
            } else {
                top = new Projected(((XolveSql.ProjectStep) s).outputs, top)
                layers << top
            }
        }
        // arrays: taking one from a list is a cast, which is a dynamic call for every row, and threads wait for each other in it
        Layer[] all = layers.toArray(new Layer[0]), under = over.toArray(new Layer[0])
        Expr[] having = conditions.toArray(new Expr[0])
        List<T> out = []
        for (int r = from; r < to; r++) {
            if (!batch.isSelected(r)) continue
            bottom.row = r
            for (int l = 0; l < all.length; l++) all[l].forget()
            boolean keep = true
            for (int i = 0; keep && i < having.length; i++) keep = RowEvaluator.eval(having[i], under[i]) == Boolean.TRUE
            if (!keep) continue
            Object[] values = new Object[top.size]
            for (int c = 0; c < values.length; c++) values[c] = top.at(c)
            out << row.from(values)
        }
        out
    }

    /** columns by name for one row at a time, each worked out once, when first asked for */
    @CompileStatic
    private static abstract class Layer implements RowEvaluator.Row {
        private final Map<String, Integer> index = new HashMap<>()
        private final Object[] values
        private final boolean[] known
        final int size

        Layer(Collection<String> names) {
            for (String n : names) index.put(n, index.size())
            size = index.size()
            values = new Object[size]
            known = new boolean[size]
        }

        void forget() { Arrays.fill(known, false) }

        Object get(String column) {
            Integer c = index.get(column)
            if (c == null) throw new IllegalArgumentException("no column '$column' in ${index.keySet()}")
            at(c.intValue())
        }

        Object at(int c) {
            if (!known[c]) {
                values[c] = work(c)
                known[c] = true
            }
            values[c]
        }

        abstract Object work(int c)
    }

    @CompileStatic
    private static final class Read extends Layer {
        private final FieldVector[] vectors
        int row

        Read(List<String> names, FieldVector[] vectors) { super(names); this.vectors = vectors }

        Object work(int c) { XolveSql.value(vectors[c], row) }
    }

    @CompileStatic
    private static final class Projected extends Layer {
        private final Expr[] exprs
        private final Layer below

        Projected(Map<String, Expr> outputs, Layer below) {
            super(outputs.keySet())
            this.exprs = outputs.values().toArray(new Expr[0])
            this.below = below
        }

        Object work(int c) { RowEvaluator.eval(exprs[c], below) }
    }
}
