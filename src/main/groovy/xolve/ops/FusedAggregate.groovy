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
package xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xolve.codegen.GeneratedKernel
import xolve.codegen.KernelCompiler
import xolve.codegen.KernelGenerator
import xolve.exec.Backend
import xolve.expr.Expr
import xolve.memory.DeviceBatch
import uk.ac.manchester.tornado.api.types.arrays.FloatArray
import uk.ac.manchester.tornado.api.types.arrays.IntArray

/**
 * Filter, projection and GROUP BY in one fused kernel pipeline (see
 * {@link KernelGenerator#generateAggregate}). Replaces FilterProject + HashAggregate when the group
 * key is an INT column with a small, known range, or when there is no key (a global aggregate: one
 * group, and always one output row, as SQL requires). Per batch, only groups x aggregates values come
 * back from the device; the host folds them into double sums and long counts.
 */
@CompileStatic
class FusedAggregate implements Operator {
    private final Operator child
    private final String key
    private final int minKey, groups
    private final List<HashAggregate.Agg> aggs
    private final Backend backend
    private final BufferAllocator allocator
    private final Map<String, Field> outFields = [:]
    private final Stats stats
    final GeneratedKernel kernel

    private DeviceBatch boundTo, result
    private Backend.BoundKernel bound
    private IntArray meta, pc, rc
    private FloatArray pv, rv
    private boolean done
    // running totals per (group, aggregate)
    private double[] sums
    private long[] counts

    /**
     * @param values for each aggregate, the expression it aggregates (a projection substituted in, or
     *        a column); null for COUNT(*)
     */
    /**
     * Rows per work item: the CPU does best with 64 (enough work per call, slices that fit in cache);
     * a GPU wants about 4K work items per batch, and the reduce kernel walks one slice per item, so
     * it gets more rows per item as batches grow (64K rows: 64, 1M rows: 256). Measured on an M4 Pro;
     * -Dxolve.rowsPerItem overrides.
     */
    static int rowsPerItem(Backend backend, int batchSize) {
        Integer forced = Integer.getInteger('xolve.rowsPerItem')
        if (forced != null) return forced
        if (backend.name == 'cpu') return 64
        Integer.highestOneBit(Math.max(64, batchSize.intdiv(4096) as int))
    }

    FusedAggregate(Operator child, Expr filter, String key, int[] keyRange, List<HashAggregate.Agg> aggs,
                   List<Expr> values, Backend backend, BufferAllocator allocator, int batchSize = 64 * 1024) {
        this.child = child
        this.key = key
        this.minKey = key == null ? 0 : keyRange[0]
        this.groups = key == null ? 1 : keyRange[1] - keyRange[0] + 2   // + a slot for NULL keys
        this.aggs = aggs
        this.backend = backend
        this.allocator = allocator
        def specs = (0..<aggs.size()).collect { int i ->
            new KernelGenerator.AggSpec(aggs[i].fn.name(), values[i])
        }
        specs << new KernelGenerator.AggSpec('COUNT_STAR', null)   // hidden: which groups have rows at all
        kernel = KernelGenerator.generateAggregate(child.outputFields, filter, key, minKey, groups, specs, rowsPerItem(backend, batchSize))
        if (key != null) outFields[key] = child.outputFields[key]
        aggs.each { HashAggregate.Agg a ->
            def type = a.fn in [HashAggregate.Fn.COUNT, HashAggregate.Fn.COUNT_STAR] ? new ArrowType.Int(64, true) : new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)
            outFields[a.alias] = new Field(a.alias, new FieldType(true, type, null), null)
        }
        stats = new Stats("FusedAggregate[${filter ? "filter $filter, " : ''}${key == null ? 'global' : "by $key"}: ${specs.dropRight(1).join(', ')}]")
    }

    Map<String, Field> getOutputFields() { outFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    DeviceBatch next() {
        if (done) return null
        done = true
        int nAggs = aggs.size() + 1, slots = groups * nAggs
        sums = new double[slots]
        counts = new long[slots]
        double[] mins = new double[slots], maxs = new double[slots]
        Arrays.fill(mins, Double.POSITIVE_INFINITY)
        Arrays.fill(maxs, Double.NEGATIVE_INFINITY)
        DeviceBatch in
        while ((in = child.next()) != null) {
            long start = System.nanoTime()
            if (in !== boundTo) bind(in)
            meta.set(0, in.rowCount)
            bound.run()
            for (int s = 0; s < slots; s++) {
                int c = rc.get(s)
                if (c == 0) continue
                counts[s] += c
                if (s % nAggs == nAggs - 1) continue   // the hidden COUNT(*)
                float v = rv.get(s)
                def fn = aggs[s % nAggs].fn
                if (fn == HashAggregate.Fn.MIN) mins[s] = Math.min(mins[s], v)
                else if (fn == HashAggregate.Fn.MAX) maxs[s] = Math.max(maxs[s], v)
                else sums[s] += v
            }
            stats.batches++
            stats.nanos += System.nanoTime() - start
            stats.detail = "on ${bound.ranOn}"
        }
        long start = System.nanoTime()
        result = build(mins, maxs)
        stats.nanos += System.nanoTime() - start
        stats.rowsOut = result.rowCount
        result
    }

    private void bind(DeviceBatch in) {
        bound?.close()
        // rounded up: a batch smaller than a multiple of rowsPerItem (a small scan) still has its last rows in an item
        int items = (in.capacity + kernel.rowsPerItem - 1).intdiv(kernel.rowsPerItem) as int
        int slots = groups * (aggs.size() + 1)
        pv = new FloatArray(items * slots)
        pc = new IntArray(items * slots)
        rv = new FloatArray(slots)
        rc = new IntArray(slots)
        meta = new IntArray(1)
        Object[] args = kernel.params.collect { GeneratedKernel.Param p ->
            switch (p.role) {
                case GeneratedKernel.Role.IN_VALUES: return (Object) in.device(p.column).values
                case GeneratedKernel.Role.IN_VALIDITY: return in.device(p.column).validity
                case GeneratedKernel.Role.PARTIAL_VALUES: return pv
                case GeneratedKernel.Role.PARTIAL_COUNTS: return pc
                case GeneratedKernel.Role.RESULT_VALUES: return rv
                case GeneratedKernel.Role.RESULT_COUNTS: return rc
                case GeneratedKernel.Role.META: return meta
                case GeneratedKernel.Role.CONSTANT: return p.constant
                default: throw new IllegalStateException("$p")
            }
        } as Object[]
        bound = backend.bind(kernel, KernelCompiler.compile(kernel), args, in.capacity)
        boundTo = in
    }

    /** one row per group seen: the same shape HashAggregate produces */
    private DeviceBatch build(double[] mins, double[] maxs) {
        int nAggs = aggs.size() + 1
        // a global aggregate always has its one row; groups only if they saw rows
        List<Integer> seen = key == null ? [0] : (0..<groups).findAll { int g -> counts[g * nAggs + nAggs - 1] > 0 }
        int n = seen.size()
        def out = HashAggregate.resultBatch(outFields, n, allocator)
        List<FieldVector> vecs = outFields.keySet().collect { String name -> out.vector(name) }
        seen.eachWithIndex { int g, int row ->
            int first = key == null ? 0 : 1
            if (key != null) {
                def kv = (IntVector) vecs[0]
                if (g == groups - 1) kv.setNull(row) else kv.setSafe(row, g + minKey)
            }
            aggs.eachWithIndex { HashAggregate.Agg a, int k ->
                int s = g * nAggs + k
                def v = vecs[k + first]
                switch (a.fn) {
                    case HashAggregate.Fn.COUNT:
                    case HashAggregate.Fn.COUNT_STAR: ((BigIntVector) v).setSafe(row, counts[s]); break
                    default:
                        if (counts[s] == 0) { v.setNull(row); break }
                        double value = a.fn == HashAggregate.Fn.MIN ? mins[s] : a.fn == HashAggregate.Fn.MAX ? maxs[s]
                                : a.fn == HashAggregate.Fn.AVG ? sums[s] / counts[s] : sums[s]
                        ((Float8Vector) v).setSafe(row, value)
                }
            }
        }
        out.rowCount = n
        out
    }

    void close() {
        bound?.close()
        result?.close()
        child.close()
    }
}
