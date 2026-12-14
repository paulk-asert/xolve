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
package xolve.codegen

import groovy.transform.CompileStatic
import groovy.transform.TupleConstructor
import org.apache.arrow.vector.types.pojo.Field
import xolve.expr.*
import xolve.memory.DeviceColumn
import xolve.ops.JoinTable

/**
 * Turns a fused filter + projection into Groovy source for one kernel class, compiled once per
 * (expressions, input schema). The equivalent of Velox's expression compilation, except that the
 * output is JVM bytecode which HotSpot runs on the CPU and TornadoVM compiles for the GPU.
 * <p>
 * Shape of the generated code:
 * <ul>
 *   <li>Each work item handles 8 consecutive rows, so it can assemble whole bytes of Arrow
 *   validity bitmaps and of the selection bitmap itself: no atomics, no CPU packing pass.</li>
 *   <li>SQL three-valued logic is carried in a parallel int 0/1 validity flag per value, and is
 *   evaluated branch-free with {@code &}, {@code |} and {@code 1 - x}.</li>
 *   <li>Only constructs TornadoVM's compiler handles are emitted: no {@code &&}/{@code ||}, no
 *   ternaries, no compound assignment, no objects; float arithmetic is kept in float by
 *   {@code @GpuKernel} (see groovy-tornadovm).</li>
 *   <li>Common subexpressions are evaluated once per row.</li>
 *   <li>{@code gpu} (KernelContext, one work item per 8 rows) and {@code cpu} (a range of the same
 *   work items, for a fork/join pool) share one body.</li>
 * </ul>
 */
@CompileStatic
class KernelGenerator {
    /** fused aggregation keeps per-group accumulators in registers up to this many (groups x aggregates) */
    static int MAX_REGISTER_SLOTS = Integer.getInteger('xolve.registerSlots', 64)

    /** TornadoVM task interfaces go up to Task20 (KernelContext + 19 arrays) */
    static final int MAX_GPU_PARAMS = 19

    static GeneratedKernel generate(Map<String, Field> schema, Expr filter, Map<String, Expr> outputs) {
        Map<String, Expr> simplified = outputs.collectEntries { k, v -> [k, ready(v, schema)] } as Map<String, Expr>
        new KernelGenerator(schema, ready(filter, schema), simplified).build()
    }

    /** an expression over these columns, as it is compiled */
    private static Expr ready(Expr e, Map<String, Field> schema) { e == null ? null : Simplifier.simplify(WholeNumbers.resolve(TimeFn.resolve(e, schema), schema)) }

    /** one aggregate of a fused group-by; value is null for COUNT_STAR */
    @CompileStatic
    @TupleConstructor
    static class AggSpec implements Serializable {
        String fn   // SUM, AVG, MIN, MAX, COUNT, COUNT_STAR
        Expr value
        String toString() { "$fn(${value ?: '*'})" }
    }

    /**
     * Filter, projections and grouped aggregation fused into one task graph of two kernels:
     * <ol>
     *   <li>{@code gpu}: each work item takes {@code rowsPerItem} rows, evaluates the filter and the
     *   aggregated expressions in registers (no projected column is ever materialised), and folds them
     *   into its own slice of per-group partials. No atomics, no races, so MIN and MAX work too.</li>
     *   <li>{@code reduce}: one work item per (group, aggregate) combines the slices.</li>
     * </ol>
     * The partials never leave the device: only groups x aggregates values come back per batch.
     * Group keys are an INT column in [minKey, minKey + groups - 1); the last group is NULL.
     * The CPU backend runs the same two kernels, so results agree with the device exactly under
     * strict floating point.
     */
    static GeneratedKernel generateAggregate(Map<String, Field> schema, Expr filter, String keyColumn, int minKey, int groups,
                                             List<AggSpec> aggs, int rowsPerItem = 64) {
        def g = new KernelGenerator(schema, ready(filter, schema), [:])
        g.buildAggregate(keyColumn, minKey, groups,
                aggs.collect { new AggSpec(it.fn, ready(it.value, schema)) }, rowsPerItem)
    }

    private final Map<String, Field> schema
    private final Expr filter
    private final Map<String, Expr> outputs
    private final List<GeneratedKernel.Param> params = []
    private final Map<String, Integer> inputIndex = [:]
    private final StringBuilder row = new StringBuilder()
    private int tmp = 0
    private boolean tinyConstant = false

    private KernelGenerator(Map<String, Field> schema, Expr filter, Map<String, Expr> outputs) {
        this.schema = schema
        this.filter = filter
        this.outputs = outputs
    }

    private void declareInputs(Set<String> used) {
        used.each { String name ->
            def f = schema[name]
            if (f == null) throw new IllegalArgumentException("Unknown column '$name', have ${schema.keySet()}")
            boolean vector = DeviceColumn.isVector(f)
            if (!DeviceColumn.supports(f.type) && !vector && !DeviceColumn.isInt64(f)) throw new UnsupportedOperationException("Column '$name' of type ${f.type} can't be used in a kernel")
            int k = inputIndex.size()
            inputIndex[name] = k
            params << new GeneratedKernel.Param("in$k", vector ? 'FloatArray' : arrayType(DeviceColumn.kernelType(f.type)), GeneratedKernel.Role.IN_VALUES, name, null, vector)
            if (f.nullable) params << new GeneratedKernel.Param("in${k}v", 'ByteArray', GeneratedKernel.Role.IN_VALIDITY, name)
        }
    }

    private GeneratedKernel buildAggregate(String keyColumn, int minKey, int groups, List<AggSpec> aggs, int rowsPerItem) {
        if (Integer.bitCount(rowsPerItem) != 1) throw new IllegalArgumentException('rowsPerItem must be a power of two')
        int nAggs = aggs.size(), slots = groups * nAggs
        // no key column: a global aggregate, one group (slot 0)
        if (keyColumn == null && groups != 1) throw new IllegalArgumentException('a global aggregate has one group')
        Set<String> used = new LinkedHashSet<>(keyColumn == null ? [] : [keyColumn])
        filter?.collectColumns(used)
        aggs.each { it.value?.collectColumns(used) }
        declareInputs(used)
        used.each { String name -> readColumn(name) }
        def key = keyColumn == null ? null : columnVals[keyColumn]
        if (key != null && key.type != 'int') throw new UnsupportedOperationException("group key $keyColumn must be INT")
        Val sel = filter != null ? emit(filter) : null
        List<Val> vals = aggs.collect { AggSpec a -> a.value != null ? emit(a.value) : (Val) null }
        if (vals.any { it != null && it.type == 'double' }) throw new UnsupportedOperationException('a kernel adds up in float, and it aggregates DOUBLEs')
        // the kernel folds in float, which can't hold them
        for (int k = 0; k < vals.size(); k++) if (vals[k]?.type == 'long' && aggs[k].fn != 'COUNT') throw new UnsupportedOperationException('a kernel adds up in float, and it aggregates 64-bit whole numbers')
        params << new GeneratedKernel.Param('pv', 'FloatArray', GeneratedKernel.Role.PARTIAL_VALUES, null)
        params << new GeneratedKernel.Param('pc', 'IntArray', GeneratedKernel.Role.PARTIAL_COUNTS, null)
        params << new GeneratedKernel.Param('rv', 'FloatArray', GeneratedKernel.Role.RESULT_VALUES, null)
        params << new GeneratedKernel.Param('rc', 'IntArray', GeneratedKernel.Role.RESULT_COUNTS, null)
        params << new GeneratedKernel.Param('meta', 'IntArray', GeneratedKernel.Role.META, null)

        // fold each selected row into this work item's slice
        line "int sel = ${sel != null ? and(sel.valid, sel.value) : '1'}"
        // few groups: accumulate in registers (one local per group and aggregate), write the slice once
        boolean registers = slots <= MAX_REGISTER_SLOTS
        line "if (sel == 1) {"
        if (key == null) {
            line "    int grp = 0"
        } else {
            line "    int grp = ${groups - 1}"
            line key.valid == '1' ? "    grp = ${key.value} - ${minKey}" : "    if (${key.valid} == 1) { grp = ${key.value} - ${minKey} }"
        }
        if (registers) {
            (0..<groups).each { int g ->
                List<String> updates = []
                aggs.eachWithIndex { AggSpec a, int k ->
                    Val v = vals[k]
                    String c = "c_${g}_$k", acc = "v_${g}_$k"
                    String x = v == null ? null : conv(v, 'float')
                    List<String> stmts
                    switch (a.fn) {
                        case 'COUNT_STAR':
                        case 'COUNT': stmts = ["$c = $c + 1".toString()]; break
                        case 'SUM':
                        case 'AVG': stmts = ["$c = $c + 1".toString(), "$acc = $acc + $x".toString()]; break
                        case 'MIN':
                        case 'MAX': stmts = ["$c = $c + 1".toString(), "if ($x ${a.fn == 'MIN' ? '<' : '>'} $acc) { $acc = $x }".toString()]; break
                        default: throw new UnsupportedOperationException(a.fn)
                    }
                    if (v == null || v.valid == '1' || a.fn == 'COUNT_STAR') updates.addAll(stmts)
                    else updates << "if (${v.valid} == 1) { ${stmts.join('; ')} }".toString()
                }
                line "    if (grp == $g) { ${updates.join('; ')} }"
            }
            line "}"
        } else {
        line "    int slot = (item * $groups + grp) * $nAggs"
        aggs.eachWithIndex { AggSpec a, int k ->
            Val v = vals[k]
            String inc = "pc.set(slot + $k, pc.get(slot + $k) + 1)"
            String x = v == null ? null : conv(v, 'float')
            List<String> stmts
            switch (a.fn) {
                case 'COUNT_STAR':
                case 'COUNT': stmts = [inc]; break
                case 'SUM':
                case 'AVG': stmts = [inc, "pv.set(slot + $k, pv.get(slot + $k) + $x)".toString()]; break
                case 'MIN':
                case 'MAX':
                    String op = a.fn == 'MIN' ? '<' : '>'
                    stmts = [inc, "float cur$k = pv.get(slot + $k)".toString(), "if ($x $op cur$k) { pv.set(slot + $k, $x) }".toString()]
                    break
                default: throw new UnsupportedOperationException(a.fn)
            }
            // a bare { ... } after a statement would be parsed by Groovy as a closure argument, so an
            // update with nothing to guard is written as plain statements
            if (v == null || v.valid == '1' || a.fn == 'COUNT_STAR') stmts.each { line "    $it" }
            else line "    if (${v.valid} == 1) { ${stmts.join('; ')} }"
        }
        line "}"
        }

        // initial values per aggregate kind, hoisted like any literal
        def zero = literal(new Lit(0.0f)), big = literal(new Lit(Float.MAX_VALUE)), small = literal(new Lit(-Float.MAX_VALUE))
        def initOf = { AggSpec a -> a.fn == 'MIN' ? big.value : a.fn == 'MAX' ? small.value : zero.value }
        StringBuilder init = new StringBuilder(), after = new StringBuilder()
        if (registers) {
            (0..<groups).each { int g ->
                aggs.eachWithIndex { AggSpec a, int k ->
                    init << "            float v_${g}_$k = ${initOf(a)}\n            int c_${g}_$k = 0\n"
                    int off = g * nAggs + k
                    after << "            pv.set(item * $slots + $off, v_${g}_$k)\n            pc.set(item * $slots + $off, c_${g}_$k)\n"
                }
            }
        } else {
            init << "            for (int gi = 0; gi < $groups; gi++) {\n                int sb = (item * $groups + gi) * $nAggs\n"
            aggs.eachWithIndex { AggSpec a, int k -> init << "                pv.set(sb + $k, ${initOf(a)})\n                pc.set(sb + $k, 0)\n" }
            init << "            }\n"
        }
        String body = """\
        int n = meta.get(0)
        int base = item * $rowsPerItem
        if (base < n) {
${consts.join('')}${init}            for (int r = 0; r < $rowsPerItem; r++) {
                int i = base + r
                if (i < n) {
${row}                }
            }
${after}        }
"""
        // combine the slices: one work item per (group, aggregate) slot
        StringBuilder combine = new StringBuilder(), start = new StringBuilder()
        aggs.eachWithIndex { AggSpec a, int k ->
            if (a.fn == 'MIN' || a.fn == 'MAX') {
                start << "            if (a == $k) { acc = ${initOf(a)} }\n"
                combine << "                    if (a == $k) { float x$k = pv.get(idx); if (x$k ${a.fn == 'MIN' ? '<' : '>'} acc) { acc = x$k } }\n"
            } else if (a.fn == 'SUM' || a.fn == 'AVG') {
                combine << "                    if (a == $k) { acc = acc + pv.get(idx) }\n"
            }
        }
        int shift = Integer.numberOfTrailingZeros(rowsPerItem)
        String reduceBody = """\
        int n = meta.get(0)
        int items = (n + ${rowsPerItem - 1}) >> $shift
        if (s < $slots) {
${consts.join('')}            float acc = ${zero.value}
${start}            int cnt = 0
            for (int it = 0; it < items; it++) {
                int idx = it * $slots + s
                int c = pc.get(idx)
                cnt = cnt + c
                if (c > 0) {
${combine}                }
            }
            rv.set(s, acc)
            rc.set(s, cnt)
        }
"""
        String className = 'GenAgg_' + Integer.toHexString((schemaKey() + filter + keyColumn + minKey + groups + aggs + rowsPerItem + joins).hashCode()).replace('-', 'm')
        String paramList = params.collect { "${it.type} ${it.name}" }.join(', ')
        String argList = params.collect { it.name }.join(', ')
        boolean gpuCapable = params.size() <= MAX_GPU_PARAMS
        String source = """\
import gpukernel.GpuKernel
import groovy.transform.CompileStatic
import uk.ac.manchester.tornado.api.*
import uk.ac.manchester.tornado.api.math.TornadoMath
import uk.ac.manchester.tornado.api.types.arrays.*
import static uk.ac.manchester.tornado.api.enums.DataTransferMode.EVERY_EXECUTION
import static uk.ac.manchester.tornado.api.enums.DataTransferMode.FIRST_EXECUTION

// filter   : ${filter}
// group by : ${keyColumn == null ? 'nothing (a global aggregate)' : "$keyColumn in [$minKey, ${minKey + groups - 2}] + NULL"}
// aggregate: ${aggs}
@CompileStatic
class $className {
    @GpuKernel
    static void gpu(KernelContext ctx, $paramList) {
        int item = ctx.globalIdx
$body    }

    // a 2D grid (group x aggregate): Groovy compiles int % int to a boxed NumberMath call, which
    // kernels can't contain, so the aggregate index comes from the grid instead
    @GpuKernel
    static void reduce(KernelContext ctx, $paramList) {
        int a = ctx.globalIdy
        int g = ctx.globalIdx   // KernelContext's indexes are boxed Integers: unbox before arithmetic
        int s = g * $nAggs + a
$reduceBody    }

    @GpuKernel
    static void cpu(int from, int to, $paramList) {
        for (int item = from; item < to; item++) cpuItem(item, $argList)
    }

    @GpuKernel
    static void cpuItem(int item, $paramList) {
$body    }

    @GpuKernel
    static void cpuReduce(int from, int to, $paramList) {
        for (int g = 0; g < $groups; g++) {
            for (int a = 0; a < $nAggs; a++) reduceSlot(g * $nAggs + a, a, $argList)
        }
    }

    @GpuKernel
    static void reduceSlot(int s, int a, $paramList) {
$reduceBody    }
${gpuCapable ? hostPlanAggregate(className, groups, nAggs) : ''}}
"""
        int cost = (filter ? cost(filter) : 0) + (int) aggs.sum(0) { AggSpec a -> a.value ? cost(a.value) + 1 : 1 }
        def kernel = new GeneratedKernel(className, source, params, gpuCapable && !Functions.hostOnly(source), cost, [:], false)
        kernel.drift = (filter ? drift(filter) : null) ?: aggs.findResult { AggSpec a -> a.value ? drift(a.value) : null }
        kernel.rowsPerItem = rowsPerItem
        kernel.reduceSlots = slots
        kernel.tinyConstant = tinyConstant
        kernel
    }

    private String hostPlanAggregate(String className, int groups, int nAggs) {
        def idx = { GeneratedKernel.Param p -> "a[${params.indexOf(p)}]" }
        def ins = params.findAll { it.role in [GeneratedKernel.Role.IN_VALUES, GeneratedKernel.Role.IN_VALIDITY, GeneratedKernel.Role.META] }
        def outs = params.findAll { it.role in [GeneratedKernel.Role.RESULT_VALUES, GeneratedKernel.Role.RESULT_COUNTS] }
        String once = constantTransfer(idx)
        List<String> castList = []
        for (int i = 0; i < params.size(); i++) castList << "(${params[i].type}) a[$i]".toString()
        String casts = castList.join(', ')
        """
    // host side: two tasks in one graph; the partials (pv, pc) are only ever touched on the device
    static TornadoExecutionPlan plan(String name, int workItems, boolean strict, Object[] a) {
        def graph = new TaskGraph(name)${once}
            .transferToDevice(EVERY_EXECUTION, ${ins.collect(idx).join(', ')})
            .task('k', $className::gpu, new KernelContext(), $casts)
            .task('r', $className::reduce, new KernelContext(), $casts)
            .transferToHost(EVERY_EXECUTION, ${outs.collect(idx).join(', ')})
        def grids = new GridScheduler()
        grids.addWorkerGrid(name + '.k', new WorkerGrid1D(workItems))
        grids.addWorkerGrid(name + '.r', new WorkerGrid2D($groups, $nAggs))
        def plan = new TornadoExecutionPlan(graph.snapshot()).withGridScheduler(grids)
        strict ? plan.withStrictFloatingPoint() : plan
    }
"""
    }

    private GeneratedKernel build() {
        Set<String> used = new LinkedHashSet<>()
        filter?.collectColumns(used)
        outputs.values().each { it.collectColumns(used) }
        declareInputs(used)

        // the row body: read inputs once, evaluate everything, write values
        used.each { String name -> readColumn(name) }
        List<String> bitsVars = []
        StringBuilder afterRows = new StringBuilder()
        Map<String, String> outputTypes = [:]
        outputs.eachWithIndex { String name, Expr e, int k ->
            def v = emit(e)
            // booleans are written as int 0/1, computed ints are widened to float; a join's INT build
            // column, passed through as it is, stays INT (its SQL type, and a GROUP BY key), and so do dates
            String type = v.type == 'bool' ? 'bool' : v.type == 'double' ? 'double' : v.type == 'long' ? 'long'
                    : v.type == 'int' && (e instanceof xolve.expr.JoinValue || e instanceof DateFn || TimeFn.isWhole(e)) ? 'int' : 'float'
            outputTypes[name] = type == 'long' ? TimeFn.typeOf(e, schema) ?: type : type
            params << new GeneratedKernel.Param("out$k", type == 'bool' ? 'IntArray' : arrayType(type), GeneratedKernel.Role.OUT_VALUES, name)
            params << new GeneratedKernel.Param("out${k}v", 'ByteArray', GeneratedKernel.Role.OUT_VALIDITY, name)
            line "out${k}.set(i, ${type == 'bool' ? v.value : conv(v, type)})"
            line "bits$k = bits$k | (${v.valid} << r)"
            bitsVars << "bits$k".toString()
            afterRows << "            out${k}v.set(g, (byte) bits$k)\n"
        }
        if (filter != null) {
            if (!filter.predicate) throw new IllegalArgumentException("Filter must be a predicate: $filter")
            def v = emit(filter)
            params << new GeneratedKernel.Param('mask', 'ByteArray', GeneratedKernel.Role.MASK, null)
            // selected only if the predicate is TRUE (not false, not null)
            line "maskBits = maskBits | ((${and(v.valid, v.value)}) << r)"
            bitsVars << 'maskBits'
            afterRows << "            mask.set(g, (byte) maskBits)\n"
        }
        params << new GeneratedKernel.Param('meta', 'IntArray', GeneratedKernel.Role.META, null)

        String className = 'GenKernel_' + Integer.toHexString((schemaKey() + filter + outputs + joins).hashCode()).replace('-', 'm')
        String body = """\
        int n = meta.get(0)
        int base = g * 8
        if (base < n) {
${bitsVars.collect { "            int $it = 0" }.join('\n')}
${consts.join('')}            for (int r = 0; r < 8; r++) {
                int i = base + r
                if (i < n) {
${row}                }
            }
${afterRows}        }
"""
        String paramList = params.collect { "${it.type} ${it.name}" }.join(', ')
        String argList = params.collect { it.name }.join(', ')
        String hostPlan = params.size() <= MAX_GPU_PARAMS ? hostPlan(className) : ''
        String source = """\
import gpukernel.GpuKernel
import groovy.transform.CompileStatic
import uk.ac.manchester.tornado.api.*
import uk.ac.manchester.tornado.api.math.TornadoMath
import uk.ac.manchester.tornado.api.types.arrays.*
import static uk.ac.manchester.tornado.api.enums.DataTransferMode.EVERY_EXECUTION
import static uk.ac.manchester.tornado.api.enums.DataTransferMode.FIRST_EXECUTION

// filter : ${filter}
// outputs: ${outputs}
@CompileStatic
class $className {
    @GpuKernel
    static void gpu(KernelContext ctx, $paramList) {
        int g = ctx.globalIdx
$body    }

    @GpuKernel
    static void cpu(int gFrom, int gTo, $paramList) {
        for (int g = gFrom; g < gTo; g++) {
            cpuGroup(g, $argList)
        }
    }

    @GpuKernel
    static void cpuGroup(int g, $paramList) {
$body    }
$hostPlan}
"""
        int cost = (filter ? cost(filter) : 0) + (int) outputs.values().sum(0) { Expr e -> cost(e) }
        boolean usesDouble = source.contains('double ') || source.contains('DoubleArray')
        def kernel = new GeneratedKernel(className, source, params, params.size() <= MAX_GPU_PARAMS && !Functions.hostOnly(source), cost, outputTypes, usesDouble)
        kernel.drift = (filter ? drift(filter) : null) ?: outputs.values().findResult { Expr e -> drift(e) }
        kernel.tinyConstant = tinyConstant
        kernel
    }

    /**
     * the first drift-sensitive function (Functions.DRIFT_SENSITIVE) an expression calls, or null; a
     * model's calls (Exprs.model) don't count: drift is allowed for them
     */
    static String drift(Expr e) {
        switch (e) {
            case Cast: return drift(((Cast) e).operand)
            case Arith: return drift(((Arith) e).left) ?: drift(((Arith) e).right)
            case Cmp: return drift(((Cmp) e).left) ?: drift(((Cmp) e).right)
            case Logic: return drift(((Logic) e).left) ?: drift(((Logic) e).right)
            case Not: return drift(((Not) e).operand)
            case IsNull: return drift(((IsNull) e).operand)
            case Call:
                def c = (Call) e
                return c.function in Functions.DRIFT_SENSITIVE && !c.model ? c.function : c.args.findResult { Expr x -> drift(x) }
            case DateFn: return ((DateFn) e).args.findResult { Expr x -> drift(x) }
            case LongArith: return drift(((LongArith) e).left) ?: drift(((LongArith) e).right)
            case FloorDiv: return drift(((FloorDiv) e).operand)
            case ClockOffset: return drift(((ClockOffset) e).operand)
            case Case:
                def c = (Case) e
                return (c.conditions + c.values).findResult { Expr x -> drift(x) } ?: (c.otherwise ? drift(c.otherwise) : null)
            case VectorSimilarity:
                // Spark's similarities computed in float, or its L2 distance, whose rounded squares a
                // device may fuse into the sum: the last bits can differ from Spark's
                def vs = (VectorSimilarity) e
                return vs.dialect == VectorSimilarity.SPARK_FLOAT ? "vector ${vs.metric} in float" :
                        vs.dialect == VectorSimilarity.SPARK && vs.metric == 'euclidean' ? 'vector_l2_distance' : null
            default: return null
        }
    }

    /**
     * Rough per-row work: 1 per arithmetic/compare/logic node, 4 for a division, 16 for a
     * transcendental function. Moving each column costs about the same whatever the kernel does,
     * so only kernels with enough arithmetic per byte are worth sending to a GPU.
     */
    static int cost(Expr e) {
        switch (e) {
            case Col: case Lit: case PredLit: return 0
            case Cast: return cost(((Cast) e).operand)
            case Arith: def a = (Arith) e; return (a.op.startsWith('/') ? 4 : 1) + cost(a.left) + cost(a.right)
            case LongArith: return 1 + cost(((LongArith) e).left) + cost(((LongArith) e).right)
            case FloorDiv: return 8 + cost(((FloorDiv) e).operand)
            case ClockOffset: return 10 + cost(((ClockOffset) e).operand)
            case Cmp: return 1 + cost(((Cmp) e).left) + cost(((Cmp) e).right)
            case Logic: return 1 + cost(((Logic) e).left) + cost(((Logic) e).right)
            case Not: return 1 + cost(((Not) e).operand)
            case IsNull: return cost(((IsNull) e).operand)
            case Call:
                def c = (Call) e
                return (c.function in ['abs', 'least', 'greatest', 'floor', 'ceil'] ? 1 : 16) + (int) c.args.sum(0) { Expr x -> cost(x) }
            case Case:
                def c = (Case) e
                return (int) (c.conditions + c.values).sum(0) { Expr x -> cost(x) } + (c.otherwise ? cost(c.otherwise) : 0) + c.conditions.size()
            case SpatialRelate: return 4 + 4 * ((SpatialRelate) e).shape.edges
            case VectorSimilarity: return 2 * ((VectorSimilarity) e).query.length
            case DateFn: return 40 + (int) ((DateFn) e).args.sum(0) { Expr x -> cost(x) }
            default: return 1
        }
    }

    /** how much of {@link #cost} is for dates and times */
    static int timeCost(Expr e) {
        int[] total = new int[1]
        def count = { Expr x ->
            Rewrites.transform(x) { Expr n ->
                // the node's own cost: what is under it is visited too
                if (n instanceof DateFn) total[0] += cost(n) - (int) ((DateFn) n).args.sum(0) { Expr a -> cost(a) }
                else if (n instanceof ClockOffset) total[0] += cost(n) - cost(((ClockOffset) n).operand)
                else if (n instanceof FloorDiv) total[0] += cost(n) - cost(((FloorDiv) n).operand)
                null
            }
        }
        if (e != null) count(e)
        total[0]
    }

    private String hostPlan(String className) {
        def ins = params.findAll { it.role in [GeneratedKernel.Role.IN_VALUES, GeneratedKernel.Role.IN_VALIDITY, GeneratedKernel.Role.META] }
        def outs = params.findAll { it.role in [GeneratedKernel.Role.OUT_VALUES, GeneratedKernel.Role.OUT_VALIDITY, GeneratedKernel.Role.MASK] }
        List<String> castList = []
        for (int i = 0; i < params.size(); i++) castList << "(${params[i].type}) a[$i]".toString()
        def casts = castList.join(', ')
        def idx = { GeneratedKernel.Param p -> "a[${params.indexOf(p)}]" }
        String once = constantTransfer(idx)
        """
    // host side: a TaskGraph bound to the batch buffers, built once and executed for every batch
    static TornadoExecutionPlan plan(String name, int workItems, boolean strict, Object[] a) {
        def graph = new TaskGraph(name)${once}
            .transferToDevice(EVERY_EXECUTION, ${ins.collect(idx).join(', ')})
            .task('k', $className::gpu, new KernelContext(), $casts)
            .transferToHost(EVERY_EXECUTION, ${outs.collect(idx).join(', ')})
        def plan = new TornadoExecutionPlan(graph.snapshot())
            .withGridScheduler(new GridScheduler(name + '.k', new WorkerGrid1D(workItems)))
        // strict: no fast-math / contraction, so the device rounds as the JVM does
        strict ? plan.withStrictFloatingPoint() : plan
    }
"""
    }

    /** a join's build side is sent to the device once, not with every batch */
    private String constantTransfer(Closure idx) {
        def consts = params.findAll { it.role == GeneratedKernel.Role.CONSTANT }
        consts ? "\n            .transferToDevice(FIRST_EXECUTION, ${consts.collect { idx(it).toString() }.join(', ')})" : ''
    }

    private String schemaKey() {
        schema.collect { k, f -> "$k:${f.type}:${f.nullable}" }.join(',')
    }

    // ---- expression emission: every node becomes temporaries holding (value, valid) ----

    @CompileStatic
    private static class Val {
        final String value   // a variable or expression of the Java type below
        final String valid   // "1", "0" or an int variable
        final String type    // 'bool' (int 0/1), 'int', 'long', 'float' or 'double'
        Val(String value, String valid, String type) {
            this.value = value; this.valid = valid; this.type = type
        }
        boolean isPredicate() { type == 'bool' }
    }

    private final Map<String, Val> columnVals = [:]
    private final List<String> consts = []
    private int literals

    private static String arrayType(String type) {
        type == 'double' ? 'DoubleArray' : type == 'int' ? 'IntArray' : type == 'long' ? 'LongArray' : 'FloatArray'
    }

    private static String javaType(String type) { type == 'bool' ? 'int' : type }

    /** arithmetic type: double if either side is, otherwise float (int with int included) */
    private static String wider(String a, String b) {
        a == 'double' || b == 'double' ? 'double' : 'float'
    }

    /** v converted to a numeric Java type */
    private static String conv(Val v, String target) {
        String from = v.type == 'bool' ? 'int' : v.type
        from == target ? v.value : "(${target}) ${v.value}"
    }

    private static String zero(String type) { type == 'double' ? '0.0d' : type == 'int' ? '0' : type == 'long' ? '0L' : '0.0f' }

    private void line(String s) {
        row << '                    ' << s << '\n'
    }

    private String fresh() { "t${tmp++}" }

    private void readColumn(String name) {
        int k = inputIndex[name]
        def f = schema[name]
        if (DeviceColumn.isVector(f)) {
            // a vector is read where it is used (VectorSimilarity), element by element; only its validity here
            String okv = '1'
            if (f.nullable) {
                okv = "c${k}ok"
                line "int $okv = (((int) in${k}v.get(i >> 3)) >> (i & 7)) & 1"
            }
            columnVals[name] = new Val("in$k", okv, 'vector')
            return
        }
        String type = DeviceColumn.kernelType(f.type)
        String v = "c$k"
        line "$type $v = in${k}.get(i)"
        String ok = '1'
        if (f.nullable) {
            ok = "c${k}ok"
            line "int $ok = (((int) in${k}v.get(i >> 3)) >> (i & 7)) & 1"
        }
        columnVals[name] = new Val(v, ok, type)
    }

    private static String and(String a, String b) {
        if (a == '0' || b == '0') return '0'
        if (a == '1') return b
        if (b == '1') return a
        "($a & $b)"
    }

    private static String pred(Val v) {
        if (!v.predicate) throw new IllegalArgumentException("Expected a predicate but got a number: ${v.value}")
        v.value
    }

    /** common subexpression elimination: structurally equal nodes are evaluated once per row */
    private final Map<Expr, Val> memo = [:]

    private Val emit(Expr e) {
        def seen = memo[e]
        if (seen != null) return seen
        def v = emitNode(e)
        memo[e] = v
        v
    }

    private Val emitNode(Expr e) {
        switch (e) {
            case Col:
                def cv = columnVals[((Col) e).name]
                if (cv.type == 'vector') throw new UnsupportedOperationException("vector column ${((Col) e).name} used as a number: use Vectors.cosine, dot or euclidean")
                return cv
            case Lit:
                return literal((Lit) e)
            case PredLit:
                def b = ((PredLit) e).value
                return b == null ? new Val('0', '0', 'bool') : new Val(b ? '1' : '0', '1', 'bool')
            case Cast:
                def c = (Cast) e
                def v = emit(c.operand)
                String to = c.type in ['timestamp', 'instant'] ? 'long' : c.type
                if (v.type == to) return v
                String t = fresh()
                line "$to $t = ${conv(v, to)}"
                return new Val(t, v.valid, to)
            case FloorDiv:
                def fd = emit(((FloorDiv) e).operand)
                return new Val(floorDivLong(conv(fd, 'long'), ((FloorDiv) e).by), fd.valid, 'long')
            case ClockOffset: return clockOffset((ClockOffset) e)
            case Arith:
                return arith((Arith) e)
            case LongArith:
                def la = (LongArith) e
                def ll = emit(la.left), lr = emit(la.right)
                String lt = fresh()
                String lok = okVar(and(ll.valid, lr.valid))
                line "long $lt = ${conv(ll, 'long')} ${la.op} ${conv(lr, 'long')}"
                return new Val(lt, lok, 'long')
            case Cmp:
                def c = (Cmp) e
                def l = emit(c.left), r = emit(c.right)
                // integers compare exactly (in 64 bits if either has them); anything else in the wider floating type
                boolean integers = l.type in ['int', 'bool', 'long'] && r.type in ['int', 'bool', 'long']
                String type = integers ? (l.type == 'long' || r.type == 'long' ? 'long' : 'int') : wider(l.type, r.type)
                String t = fresh()
                line "int $t = 0"
                if (c.totalOrder && !integers) {
                    // NaN = NaN and NaN > everything else; otherwise IEEE (where -0.0 = 0.0 already)
                    String lv = conv(l, type), rv = conv(r, type), ln = t + 'ln', rn = t + 'rn'
                    line "int $ln = 0"
                    line "if ($lv != $lv) { $ln = 1 }"
                    line "int $rn = 0"
                    line "if ($rv != $rv) { $rn = 1 }"
                    line "if ($ln == 1) { if ($rn == 1) { $t = ${ordered(c.op, 0)} } else { $t = ${ordered(c.op, 1)} } } else { if ($rn == 1) { $t = ${ordered(c.op, -1)} } else { if ($lv ${c.op} $rv) { $t = 1 } } }"
                } else {
                    line "if (${conv(l, type)} ${c.op} ${conv(r, type)}) { $t = 1 }"
                }
                return new Val(t, okVar(and(l.valid, r.valid)), 'bool')
            case Logic:
                return logic((Logic) e)
            case Not:
                def v = emit(((Not) e).operand)
                String t = fresh()
                line "int $t = 1 - ${pred(v)}"
                return new Val(t, v.valid, 'bool')
            case IsNull:
                def x = (IsNull) e
                // a vector column's NULL test reads only its validity (its values are read where a similarity uses them)
                def cv = x.operand instanceof Col ? columnVals[((Col) x.operand).name] : null
                def v = cv != null && cv.type == 'vector' ? cv : emit(x.operand)
                String t = fresh()
                line x.negated ? "int $t = ${v.valid}" : "int $t = 1 - ${v.valid}"
                return new Val(t, '1', 'bool')
            case Call:
                def c = (Call) e
                def args = c.args.collect { emit(it) }
                String type = c.type ?: (args.any { it.type == 'double' } ? 'double' : 'float')
                String t = fresh()
                line "$type $t = ${Functions.render(c.function, args.collect { conv(it, type) })}"
                String ok = args.collect { it.valid }.inject('1') { String a, String b -> and(a, b) }
                return new Val(t, okVar(ok), type)
            case DateFn:
                return dateFn((DateFn) e)
            case Case:
                return caseWhen((Case) e)
            case JoinMatch:
                def m = (JoinMatch) e
                return new Val(probe(m.table, m.key).matched, '1', 'bool')
            case JoinValue:
                return joinValue((JoinValue) e)
            case SpatialRelate:
                return spatial((SpatialRelate) e)
            case VectorSimilarity:
                return vectorSimilarity((VectorSimilarity) e)
            default:
                throw new UnsupportedOperationException("No kernel translation for ${e.getClass().simpleName}: $e")
        }
    }

    /**
     * Literals are hoisted into locals, so operations are always variable-op-variable. Groovy widens
     * float ops through double, and TornadoVM narrows them back, but not for every shape involving
     * a literal; on a device without fp64 (Apple GPUs) that rejects the kernel.
     */
    private Val literal(Lit l) {
        String type = l.type ?: 'float'
        if (l.value == null) return new Val(zero(type), '0', type)
        String k = "k${literals++}"
        String text
        switch (type) {
            case 'double':
                double d = l.value.doubleValue()
                if (Double.isNaN(d) || Double.isInfinite(d)) throw new IllegalArgumentException("Unsupported literal ${l.value}")
                text = Double.toString(d) + 'd'
                break
            case 'int':
                text = Integer.toString(l.value.intValue())
                break
            case 'long':
                // Groovy keeps a long literal in a static field, which TornadoVM can't compile: two ints instead
                long v = l.value.longValue()
                int low = (int) v, high = (int) ((v - low) >> 32)
                consts << "            int ${k}h = $high\n            int ${k}l = $low\n".toString()
                text = "(((long) ${k}h) << 32) + ((long) ${k}l)"
                break
            default:
                float f = l.value.floatValue()
                if (Float.isNaN(f) || Float.isInfinite(f)) throw new IllegalArgumentException("Unsupported literal ${l.value}")
                if (f != 0f && Math.abs(f) < Float.MIN_NORMAL) tinyConstant = true
                text = Float.toString(f) + 'f'
        }
        consts << "            $type $k = $text\n".toString()
        new Val(k, '1', type)
    }

    /** materialise a combined validity expression so it is computed once */
    private String okVar(String ok) {
        if (ok == '1' || ok == '0' || ok ==~ /\w+/) return ok
        String t = fresh() + 'ok'
        line "int $t = $ok"
        t
    }

    private Val arith(Arith a) {
        def l = emit(a.left), r = emit(a.right)
        String type = wider(l.type, r.type)
        String t = fresh()
        String ok = okVar(and(l.valid, r.valid))
        String op = a.op == '/ieee' ? '/' : a.op
        if (a.op == '/' && !(a.right instanceof Lit)) {
            // x / 0 is NULL, as in Spark (non-ANSI) and Presto. A constant divisor needs no test (the
            // Simplifier turns x / 0 into NULL), and a literal-vs-literal test could leak a double.
            String tok = t + 'ok'
            line "$type $t = ${zero(type)}"
            line "int $tok = $ok"
            line "if (${conv(r, type)} != ${zero(type)}) { $t = ${conv(l, type)} / ${conv(r, type)} } else { $tok = 0 }"
            return new Val(t, tok, type)
        }
        line "$type $t = ${conv(l, type)} $op ${conv(r, type)}"
        new Val(t, ok, type)
    }

    /** the result of comparison op when the left side compares as {@code sign} (-1, 0, 1) to the right */
    private static int ordered(String op, int sign) {
        switch (op) {
            case '>': return sign > 0 ? 1 : 0
            case '>=': return sign >= 0 ? 1 : 0
            case '<': return sign < 0 ? 1 : 0
            case '<=': return sign <= 0 ? 1 : 0
            case '==': return sign == 0 ? 1 : 0
            default: return sign != 0 ? 1 : 0
        }
    }

    // ---- dates: whole-number arithmetic on day counts (Howard Hinnant's days_from_civil and civil_from_days)

    /** a date's calendar fields, as int variables, by the variable holding its day count: computed once a row */
    private final Map<String, Map<String, String>> calendars = [:]

    private String intLine(String expr) {
        String t = fresh()
        line "int $t = $expr"
        t
    }

    /**
     * a / b rounded down, for a constant b > 0. Groovy's / on ints isn't a device's integer division, so it is
     * done in float, and then put right in ints: the result is exact however a device rounds a float division.
     * The quotient is at most one out where a is below 2^24 or b is large; {@code wide}, for any a, divides
     * what is left over once more first.
     */
    private String floorDiv(String a, int b, boolean wide = false) {
        String k = "k${literals++}"
        consts << "            float $k = ${b}.0f\n".toString()
        String t = fresh()
        line "float ${t}a = (float) $a"
        line "float ${t}q = ${t}a / $k"
        line "int $t = (int) ${t}q"
        line "int ${t}r = $a - $t * $b"
        if (wide) {
            line "float ${t}b = (float) ${t}r"
            line "float ${t}s = ${t}b / $k"
            line "$t = $t + (int) ${t}s"
            line "${t}r = $a - $t * $b"
        }
        line "if (${t}r < 0) { $t = $t - 1 }"
        line "if (${t}r >= $b) { $t = $t + 1 }"
        t
    }

    /**
     * The same in 64 bits, for a constant b. Dividing in float leaves a quotient wrong by one part in
     * a few million; dividing what is left over the same way leaves it at most one out, which the last
     * two lines put right. 64-bit multiplication and subtraction are exact on every device.
     */
    /** the zones' lists, as parameters */
    private final Map<List<Object>, String> zoneParams = [:]

    private String zoneParam(ZoneTable t, String which) {
        zoneParams.computeIfAbsent([t.zone, which]) {
            String name = "tz${zoneParams.size()}".toString()
            params << new GeneratedKernel.Param(name, 'LongArray', GeneratedKernel.Role.CONSTANT, null, t.array(which))
            name
        }
    }

    private static int steps(ZoneTable t) { 32 - Integer.numberOfLeadingZeros(t.at.length) }

    /**
     * How many of the zone's changes have been: from the index, for the years it has, and else by a binary search
     * whose number of steps is the list's, as a device wants.
     */
    private Val clockOffset(ClockOffset o) {
        def x = emit(o.operand)
        def z = o.table
        String which = o.local ? 'localAt' : 'at', changes = zoneParam(z, which), offsets = zoneParam(z, 'offsets')
        String t = fresh(), p = t + 'p', s = t + 's', q = t + 'q', i = t + 'i'
        line "long ${t}x = ${conv(x, 'long')}"
        line "int $p = 0"
        def index = z.index(which)
        int n = index.before.length
        String base = literal(new Lit(index.base, 'long')).value, most = literal(new Lit((long) n, 'long')).value, b = t + 'b'
        line "long $b = (${t}x - $base) >> ${index.shift}"
        line "if (($b >= 0L) && ($b < $most)) { $p = (int) ${changes}.get((int) $b); if ($p < ${z.at.length}) { if (${changes}.get($n + $p) <= ${t}x) { $p = $p + 1 } } } else {"
        line "int $s = ${1 << (steps(z) - 1)}"
        line "for (int $i = 0; $i < ${steps(z)}; $i++) { int $q = $p + $s; if ($q <= ${z.at.length}) { if (${changes}.get($n + $q - 1) <= ${t}x) { $p = $q } }; $s = $s >> 1 }"
        line '}'
        line "long $t = ${offsets}.get($p)"
        new Val(t, x.valid, 'long')
    }

    private String floorDivLong(String a, long b) {
        String k = "k${literals++}", by = literal(new Lit(b, 'long')).value
        consts << "            float $k = ${(float) b}f\n".toString()
        String t = fresh()
        line "long ${t}n = $a"
        line "float ${t}a = (float) ${t}n"
        line "float ${t}q = ${t}a / $k"
        line "long $t = (long) ${t}q"
        line "long ${t}r = ${t}n - $t * $by"
        line "float ${t}b = (float) ${t}r"
        line "float ${t}s = ${t}b / $k"
        line "$t = $t + (long) ${t}s"
        line "${t}r = ${t}n - $t * $by"
        line "if (${t}r < 0L) { $t = $t - 1L }"
        line "if (${t}r >= $by) { $t = $t + 1L }"
        t
    }

    private Map<String, String> calendar(String days) {
        def seen = calendars[days]
        if (seen != null) return seen
        String z = intLine("$days + 719468")                              // days since 0000-03-01: years start in March here
        String era = floorDiv(z, 146097)
        String doe = intLine("$z - $era * 146097")
        String yoe = floorDiv(intLine("$doe - ${floorDiv(doe, 1460)} + ${floorDiv(doe, 36524)} - ${floorDiv(doe, 146096)}"), 365)
        String doy = intLine("$doe - (365 * $yoe + ($yoe >> 2) - ${floorDiv(yoe, 100)})")
        String mp = floorDiv(intLine("5 * $doy + 2"), 153)
        String day = intLine("$doy - ${floorDiv(intLine("153 * $mp + 2"), 5)} + 1")
        String month = intLine("$mp + 3")
        line "if ($month > 12) { $month = $month - 12 }"
        String year = intLine("$yoe + $era * 400")
        line "if ($month <= 2) { $year = $year + 1 }"
        calendars[days] = [year: year, month: month, day: day]
    }

    /** the day count of the first of a month (1 to 12) */
    private String firstOfMonth(String year, String month) {
        String y = intLine(year), m = intLine("$month - 3")
        line "if ($m < 0) { $m = $m + 12; $y = $y - 1 }"
        String era = floorDiv(y, 400)
        String yoe = intLine("$y - $era * 400")
        String doy = floorDiv(intLine("153 * $m + 2"), 5)
        intLine("$era * 146097 + $yoe * 365 + ($yoe >> 2) - ${floorDiv(yoe, 100)} + $doy - 719468")
    }

    private Val dateFn(DateFn f) {
        // a date that isn't an INT (a MIN's, or a CASE's, in floating point) is a whole number all the same
        def args = f.args.collect { emit(it) }
        List<String> d = args.collect { it.value ==~ /\w+/ && it.type == 'int' ? it.value : intLine(conv(it, 'int')) }
        String ok = okVar(args.collect { it.valid }.inject('1') { String a, String b -> and(a, b) })
        new Val(dateValue(f, d), ok, 'int')
    }

    private String dateValue(DateFn f, List<String> d) {
        String days = d[0]
        def quarter = { String v -> floorDiv(intLine("${calendar(v).month} + 2"), 3) }
        def monday = { String v -> floorDiv(intLine("$v + 3"), 7, true) }       // weeks since Monday 1969-12-29
        switch (f.function) {
            case 'year': case 'month': case 'day': return calendar(days)[f.function]
            case 'quarter': return quarter(days)
            case 'dayofyear': return intLine("$days - ${firstOfMonth(calendar(days).year, '1')} + 1")
            case 'isodow': return intLine("$days + 4 - ${monday(days)} * 7")
            case 'week': case 'isoyear':                        // of the week's Thursday
                String thursday = intLine("${monday(days)} * 7"), isoyear = calendar(thursday).year
                return f.function == 'isoyear' ? isoyear : intLine("${floorDiv(intLine("$thursday - ${firstOfMonth(isoyear, '1')}"), 7)} + 1")
            case 'trunc_year': return firstOfMonth(calendar(days).year, '1')
            case 'trunc_quarter': return firstOfMonth(calendar(days).year, "${quarter(days)} * 3 - 2")
            case 'trunc_month': return intLine("$days - ${calendar(days).day} + 1")
            case 'trunc_week': return intLine("${monday(days)} * 7 - 3")
            case 'add_days': return intLine("$days + (${f.amount})")
            case 'add_months':
                def c = calendar(days)
                String at = intLine("${c.year} * 12 + ${c.month} - 1 + (${f.amount})"), next = intLine("$at + 1")
                def first = { String months -> String y = floorDiv(months, 12); firstOfMonth(y, "$months - $y * 12 + 1") }
                String from = first(at), last = intLine("${first(next)} - 1")
                String t = intLine("$from + ${c.day} - 1")                 // or the last day of a shorter month
                line "if ($t > $last) { $t = $last }"
                return t
            case 'diff_day': return intLine("${d[1]} - $days")
            case 'diff_week': return intLine("${monday(d[1])} - ${monday(days)}")
            case 'diff_month': return intLine("(${calendar(d[1]).year} - ${calendar(days).year}) * 12 + ${calendar(d[1]).month} - ${calendar(days).month}")
            case 'diff_quarter': return intLine("(${calendar(d[1]).year} - ${calendar(days).year}) * 4 + ${quarter(d[1])} - ${quarter(days)}")
            case 'diff_year': return intLine("${calendar(d[1]).year} - ${calendar(days).year}")
        }
        throw new UnsupportedOperationException("No kernel translation for $f")
    }

    private Val logic(Logic g) {
        def l = emit(g.left), r = emit(g.right)
        // known-true / known-false flags make Kleene logic branch-free
        String lt = fresh(), lf = fresh(), rt = fresh(), rf = fresh(), t = fresh()
        line "int $lt = ${and(l.valid, pred(l))}"
        line "int $lf = ${and(l.valid, "(1 - ${l.value})")}"
        line "int $rt = ${and(r.valid, pred(r))}"
        line "int $rf = ${and(r.valid, "(1 - ${r.value})")}"
        if (g.op == 'and') {
            line "int $t = $lt & $rt"
            line "int ${t}ok = $t | $lf | $rf"
        } else {
            line "int $t = $lt | $rt"
            line "int ${t}ok = $t | ($lf & $rf)"
        }
        new Val(t, "${t}ok".toString(), 'bool')
    }

    // ---- broadcast hash join probes ----

    /** the layouts and column types of the joins in this kernel: part of its class name */
    private final StringBuilder joins = new StringBuilder()
    /** per join table: its parameter names (table, then each build column's values and validity) */
    private final Map<JoinTable, String> tableParams = new IdentityHashMap<>()
    private final Map<List<Object>, String> columnParams = [:]

    @CompileStatic
    private static class Probe {
        String row       // the matching build row, or -1
        String safeRow   // the same, or 0: always a valid index
        String matched   // int 0/1
    }

    private final Map<List<Object>, Probe> probes = [:]

    private String tableParam(JoinTable t) {
        def name = tableParams[t]
        if (name == null) {
            name = "jt${tableParams.size()}".toString()
            tableParams[t] = name
            params << new GeneratedKernel.Param(name, 'IntArray', GeneratedKernel.Role.CONSTANT, null, t.table)
            joins << t.signature << ';'
        }
        name
    }

    /** the probe of a table by a key, emitted once per row however many columns read it */
    private Probe probe(JoinTable t, Expr keyExpr) {
        List<Object> id = [System.identityHashCode(t), t, keyExpr]
        def seen = probes[id]
        if (seen != null) return seen
        String tbl = tableParam(t)
        def key = emit(keyExpr)
        if (key.type != 'int') throw new UnsupportedOperationException("join key $keyExpr must be INT, it is ${key.type}")
        String r = fresh() + 'row'
        line "int $r = -1"
        String open = key.valid == '1' ? '' : "if (${key.valid} == 1) { "
        String close = key.valid == '1' ? '' : ' }'
        if (t.mode == 'array') {
            String x = r + 'x'
            line "int $x = ${key.value} - ${t.minKey}"
            line "${open}if ($x >= 0) { if ($x < ${t.range}) { $r = ${tbl}.get($x) } }$close"
        } else {
            // the hash JoinTable.slot computes, then linear probing; the longest sequence is known, so
            // the loop has a fixed trip count (and no while loop for the device compiler)
            String h = r + 'h', s = r + 's', go = r + 'go', p = r + 'p', got = r + 'got'
            line "int $h = ${key.value} * ${JoinTable.HASH_MUL}"
            line "$h = $h ^ (($h >> 16) & 65535)"
            line "int $s = $h & ${t.mask}"
            line "int $go = ${key.valid}"
            line "for (int $p = 0; $p < ${t.maxProbe}; $p++) { if ($go == 1) { int $got = ${tbl}.get($s * 2 + 1); if ($got < 0) { $go = 0 } else { if (${tbl}.get($s * 2) == ${key.value}) { $r = $got; $go = 0 } }; $s = ($s + 1) & ${t.mask} } }"
        }
        def probe = new Probe(row: r, safeRow: r + 'i', matched: r + 'm')
        line "int ${probe.safeRow} = $r"
        line "int ${probe.matched} = 1"
        line "if ($r < 0) { ${probe.safeRow} = 0; ${probe.matched} = 0 }"
        probes[id] = probe
        probe
    }

    // ---- vector similarity against a constant query vector ----

    private int queries = 0

    private Val vectorSimilarity(VectorSimilarity v) {
        String name = ((Col) v.column).name
        def f = schema[name]
        if (f == null || !DeviceColumn.isVector(f)) throw new UnsupportedOperationException("$name is not a vector column")
        int dim = DeviceColumn.dimension(f)
        if (v.query.length != dim) throw new IllegalArgumentException("a query of ${v.query.length} dimensions for $name, of $dim")
        def col = columnVals[name]
        String q = "qv${queries++}"
        params << new GeneratedKernel.Param(q, 'FloatArray', GeneratedKernel.Role.CONSTANT, null,
                uk.ac.manchester.tornado.api.types.arrays.FloatArray.fromArray(v.query))
        if (v.dialect == VectorSimilarity.SPARK) return sparkSimilarity(v, col, q, dim)
        String acc = fresh(), nn = fresh(), j = fresh(), x = fresh(), d = fresh(), base = fresh()
        String zero = literal(new Lit(0f, 'float')).value
        line "float $acc = $zero"
        line "float $nn = $zero"
        line "int $base = i * $dim"
        line "for (int $j = 0; $j < $dim; $j++) {"
        line "    float $x = ${col.value}.get($base + $j)"
        if (v.metric == 'euclidean') {
            line "    float $d = $x - ${q}.get($j)"
            line "    $acc = $acc + $d * $d"
        } else {
            line "    $acc = $acc + $x * ${q}.get($j)"
            line "    $nn = $nn + $x * $x"
        }
        line '}'
        String t = fresh()
        switch (v.metric) {
            case 'dot':
                line "float $t = $acc"
                break
            case 'euclidean':
                line "float $t = ${Functions.render('sqrt', [acc])}"
                break
            default:
                String qn = literal(new Lit(xolve.expr.Vectors.norm(v.query), 'float')).value
                // in steps, each assigned to a float, as the division above is: a float expression with a
                // division inside a cast leaves a double in the kernel, which a device without fp64 rejects
                String den = fresh()
                line "float $den = ${Functions.render('sqrt', [nn])}"
                line "$den = $den * $qn"
                line "float $t = $zero"
                line "$t = $acc / $den"
                if (v.dialect == VectorSimilarity.SPARK_FLOAT) {
                    // Spark's cosine is NULL where either norm is 0
                    String ok = fresh()
                    line "int $ok = ${col.valid}"
                    line "if ($den == $zero) { $ok = 0 }"
                    return new Val(t, ok, 'float')
                }
        }
        new Val(t, col.valid, 'float')
    }

    /**
     * Spark's arithmetic (VectorFunctionImplUtils): the floats widened to double, eight products summed
     * left to right and then added to the total, the rest one by one, the result rounded to float.
     * A float times a float is exact in double, so a device that fuses a multiply and an add gets the
     * same sums for cosine and the inner product; L2's squared differences are rounded, so it counts
     * as drift on a device ({@link #drift}). The query's own sum of squares is Spark's, computed here.
     */
    private Val sparkSimilarity(VectorSimilarity v, Val col, String q, int dim) {
        boolean l2 = v.metric == 'euclidean', cosine = v.metric == 'cosine'
        String acc = fresh(), nn = fresh(), j = fresh(), base = fresh()
        String zero = literal(new Lit(0d, 'double')).value
        line "double $acc = $zero"
        if (cosine) line "double $nn = $zero"
        line "int $base = i * $dim"
        int blocks = (dim >> 3) << 3
        if (blocks > 0) {
            line "for (int $j = 0; $j < $blocks; $j += 8) {"
            List<String> terms = [], squares = []
            for (int k = 0; k < 8; k++) {
                String x = fresh(), y = fresh()
                line "    double $x = ${col.value}.get($base + $j + $k)"
                line "    double $y = ${q}.get($j + $k)"
                if (l2) {
                    String d = fresh()
                    line "    double $d = $x - $y"
                    terms << "$d * $d".toString()
                } else {
                    terms << "$x * $y".toString()
                    squares << "$x * $x".toString()
                }
            }
            line "    $acc = $acc + (${terms.join(' + ')})"
            if (cosine) line "    $nn = $nn + (${squares.join(' + ')})"
            line '}'
        }
        if (blocks < dim) {
            String x = fresh(), y = fresh()
            line "for (int $j = $blocks; $j < $dim; $j++) {"
            line "    double $x = ${col.value}.get($base + $j)"
            line "    double $y = ${q}.get($j)"
            if (l2) {
                String d = fresh()
                line "    double $d = $x - $y"
                line "    $acc = $acc + $d * $d"
            } else {
                line "    $acc = $acc + $x * $y"
                if (cosine) line "    $nn = $nn + $x * $x"
            }
            line '}'
        }
        String t = fresh()
        if (v.metric == 'dot') {
            line "float $t = (float) $acc"
            return new Val(t, col.valid, 'float')
        }
        if (l2) {
            line "float $t = (float) ${Functions.render('sqrt', [acc])}"
            return new Val(t, col.valid, 'float')
        }
        String qn = literal(new Lit(xolve.expr.Vectors.sparkNormSquared(v.query), 'double')).value
        String norm = fresh(), ok = fresh()
        line "double $norm = ${Functions.render('sqrt', ["$nn * $qn".toString()])}"
        line "float $t = ${literal(new Lit(0f, 'float')).value}"
        line "int $ok = ${col.valid}"
        line "if ($norm == $zero) { $ok = 0 } else { $t = (float) ($acc / $norm) }"
        new Val(t, ok, 'float')
    }

    // ---- spatial predicates against a constant shape ----

    private final Map<Shape, String> shapeParams = [:]

    /** a shape's edges (x1 y1 x2 y2 each), sent to the device once like a join table */
    private String shapeParam(Shape shape) {
        def name = shapeParams[shape]
        if (name == null) {
            name = "sg${shapeParams.size()}".toString()
            shapeParams[shape] = name
            params << new GeneratedKernel.Param(name, 'DoubleArray', GeneratedKernel.Role.CONSTANT, null,
                    uk.ac.manchester.tornado.api.types.arrays.DoubleArray.fromArray(shape.segments()))
            joins << 'shape:' << shape.wkt << ';'                 // the class depends on the shape's layout
        }
        name
    }

    private String dbl(double d) {
        if (Double.isNaN(d) || Double.isInfinite(d)) throw new IllegalArgumentException("a shape coordinate $d")
        literal(new Lit(d, 'double')).value
    }

    /**
     * Where a point is (Shape.EXTERIOR 0, BOUNDARY 1, INTERIOR 2), computed as Shape.locate does:
     * a bounding-box test, then each ring with JTS's ray-crossing rules in a loop of fixed length.
     */
    private Val spatial(SpatialRelate s) {
        def x = emit(s.x), y = emit(s.y)
        String px = fresh(), py = fresh(), loc = fresh()
        line "double $px = ${conv(x, 'double')}"
        line "double $py = ${conv(y, 'double')}"
        line "int $loc = 0"
        def shape = s.shape
        if (shape.point) {
            line "if ($px == ${dbl(shape.px)} && $py == ${dbl(shape.py)}) { $loc = 2 }"
        } else {
            String seg = shapeParam(shape)
            String onB = fresh()
            line "int $onB = 0"
            line "if ($px >= ${dbl(shape.box[0])} && $px <= ${dbl(shape.box[2])} && $py >= ${dbl(shape.box[1])} && $py <= ${dbl(shape.box[3])}) {"
            int edge = 0
            shape.polygons.each { List<double[]> polygon ->
                List<String> rings = polygon.collect { double[] r ->
                    int edges = r.length.intdiv(2) - 1
                    String l = ringCode(seg, edge, edge + edges, px, py)
                    edge += edges
                    l
                }
                String pl = fresh()
                line "int $pl = ${rings[0]}"
                // inside the shell: a hole's boundary is the polygon's boundary, its inside the polygon's outside
                rings.tail().each { String h -> line "if ($pl == 2) { if ($h == 1) { $pl = 1 } else { if ($h == 2) { $pl = 0 } } }" }
                line "if ($pl == 2) { $loc = 2 }"
                line "if ($pl == 1) { $onB = 1 }"
            }
            line "if ($loc != 2) { if ($onB == 1) { $loc = 1 } }"
            line '}'
        }
        String t = fresh()
        String test
        switch (s.op) {
            case 'intersects': test = "$loc != 0"; break
            case 'within': test = "$loc == 2"; break
            case 'touches': test = shape.point ? null : "$loc == 1"; break
            case 'contains':
            case 'equals': test = shape.point ? "$loc == 2" : null; break
            default: test = null
        }
        line "int $t = 0"
        if (test != null) line "if ($test) { $t = 1 }"
        new Val(t, okVar(and(x.valid, y.valid)), 'bool')
    }

    /** one ring's location (0, 1, 2) from its edges [from, to) of seg: JTS's RayCrossingCounter */
    private String ringCode(String seg, int from, int to, String px, String py) {
        String b = fresh(), c = fresh(), e = fresh(), l = fresh()
        String x1 = e + 'x1', y1 = e + 'y1', x2 = e + 'x2', y2 = e + 'y2', up = e + 'up', det = e + 'det', o = e + 'o'
        line "int $b = 0"
        line "int $c = 0"
        line "for (int $e = $from; $e < $to; $e++) {"
        line "    double $x1 = ${seg}.get($e * 4)"
        line "    double $y1 = ${seg}.get($e * 4 + 1)"
        line "    double $x2 = ${seg}.get($e * 4 + 2)"
        line "    double $y2 = ${seg}.get($e * 4 + 3)"
        line "    if ($b == 0) { if ($x1 >= $px || $x2 >= $px) {"
        line "        if ($px == $x2 && $py == $y2) { $b = 1 } else {"
        line "            if ($y1 == $py && $y2 == $py) {"
        line "                if (($x1 <= $px || $x2 <= $px) && ($x1 >= $px || $x2 >= $px)) { $b = 1 }"
        line "            } else {"
        line "                int $up = 0"
        line "                if ($y1 > $py) { if ($y2 <= $py) { $up = 1 } }"
        line "                if ($y2 > $py) { if ($y1 <= $py) { $up = 1 } }"
        line "                if ($up == 1) {"
        line "                    double $det = ($x2 - $x1) * ($py - $y1) - ($y2 - $y1) * ($px - $x1)"
        line "                    if ($det == 0.0d) { $b = 1 } else {"
        line "                        int $o = 1"
        line "                        if ($det < 0.0d) { $o = -1 }"
        line "                        if ($y2 < $y1) { $o = -$o }"
        line "                        if ($o > 0) { $c = $c + 1 }"
        line "                    }"
        line "                }"
        line "            }"
        line "        }"
        line "    } }"
        line '}'
        line "int $l = 0"
        line "if ($b == 1) { $l = 1 } else { if (($c & 1) == 1) { $l = 2 } }"
        l
    }

    private Val joinValue(JoinValue j) {
        def c = j.table.column(j.column)
        if (!c.kernelType) throw new UnsupportedOperationException("join column ${j.column} is ${c.type}: kernels can't read it")
        def p = probe(j.table, j.key)
        String tbl = tableParam(j.table)
        List<Object> id = [System.identityHashCode(j.table), j.column]
        String values = columnParams[id]
        if (values == null) {
            values = "${tbl}c${columnParams.size()}".toString()
            columnParams[id] = values
            params << new GeneratedKernel.Param(values, arrayType(c.type in ['timestamp', 'instant', 'bigint'] ? 'long' : c.type), GeneratedKernel.Role.CONSTANT, null, c.values)
            if (c.valid != null) params << new GeneratedKernel.Param(values + 'v', 'ByteArray', GeneratedKernel.Role.CONSTANT, null, c.valid)
        }
        String t = fresh(), read = c.type in ['timestamp', 'instant', 'bigint'] ? 'long' : c.type
        line "$read $t = ${values}.get(${p.safeRow})"
        String ok = p.matched
        if (c.valid != null) {
            ok = t + 'ok'
            line "int $ok = ${p.matched} & ((int) ${values}v.get(${p.safeRow}))"
        }
        new Val(t, ok, read)
    }

    private Val caseWhen(Case c) {
        // all branches are evaluated (they are side-effect free); the first true condition wins
        List<Val> conds = c.conditions.collect { emit(it) }
        List<Val> vals = c.values.collect { emit(it) }
        Val other = c.otherwise != null ? emit(c.otherwise) : null
        List<Val> results = other != null ? vals + [other] : vals
        String type = c.predicate ? 'bool' : results.every { it.type == 'long' } ? 'long' : results.collect { it.type }.inject('float') { String a, String b -> wider(a, b) }
        def value = { Val v -> type == 'bool' ? pred(v) : conv(v, type) }
        String t = fresh(), tok = t + 'ok', done = t + 'done'
        line "${javaType(type)} $t = ${type == 'bool' ? '0' : zero(type)}"
        line "int $tok = 0"
        line "int $done = 0"
        conds.eachWithIndex { Val cond, int k ->
            def v = vals[k]
            String take = fresh()
            line "int $take = (1 - $done) & ${and(cond.valid, pred(cond))}"
            line "if ($take == 1) { $t = ${value(v)}; $tok = ${v.valid}; $done = 1 }"
        }
        if (other != null) {
            line "if ($done == 0) { $t = ${value(other)}; $tok = ${other.valid} }"
        }
        new Val(t, tok, type)
    }
}
