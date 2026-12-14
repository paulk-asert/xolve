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
package xolve.spark

import groovy.transform.CompileStatic
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.NamedExpression
import xolve.codegen.KernelGenerator
import xolve.expr.Expr
import xolve.exec.TornadoBackend

import org.apache.arrow.memory.RootAllocator
import org.apache.spark.sql.types.DoubleType
import org.apache.spark.sql.types.FloatType
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.types.StringType
import xolve.ops.ParquetScan

import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList

/**
 * The driver-side decision for one Project/Filter: translate it, generate its kernel, and choose a
 * backend, or say why not. Spark has no cost negotiation with a provider, so the rule decides:
 * <ul>
 *   <li>{@code spark.xolve.backend=gpu} (default): TornadoVM, if it is in this JVM, the device can run
 *   the kernel (fp64 for DOUBLE work) and the kernel has enough arithmetic per row
 *   ({@code spark.xolve.minCost}, default 40, from KernelBench)</li>
 *   <li>{@code spark.xolve.backend=cpu}: Xolve's CPU backend for anything it can translate (useful to
 *   check semantics; for cheap expressions Spark's own codegen is the better choice)</li>
 * </ul>
 * One exception to the cost floor: the input of a partial aggregate with DECIMAL sums that Spark is slow at
 * ({@link SparkPartialAgg#isSlowInSpark}) is decided again for the CPU when the GPU doesn't take it (§5zz).
 * <p>
 * On the GPU, an expression calling a function whose device result may differ from java.lang.Math
 * in its last bits (SIN, EXP, POW...: Functions.DRIFT_SENSITIVE) stays with Spark, so the results are
 * Spark's exactly, unless {@code spark.xolve.allowDrift=true} accepts the difference. Xolve's CPU
 * backend calls java.lang.Math, as Spark does, so it takes them either way. A filter that calls one
 * stays with Spark even then: it could select different rows.
 * <p>
 * Spark's vector similarities are computed as Spark does, in double (§5zv): exactly on the CPU and
 * on a device with fp64, except that a device may fuse VECTOR_L2_DISTANCE's rounded squares into its
 * sum, which counts as drift. On a device without fp64 (Apple GPUs) they stay with Spark, unless
 * drift is allowed: then they are computed in float, in a projection only.
 */
@CompileStatic
class XolvePlanning {
    static final List<String> decisions = new CopyOnWriteArrayList<>()

    @CompileStatic
    static class Decision {
        final SparkTranslator.Translation translation
        final String backend
        final String reason
        /** when Xolve also takes over the scan: the files (URIs) and the scan's columns, by position */
        List<String> files
        List<String> columns
        Decision(SparkTranslator.Translation translation, String backend, String reason) {
            this.translation = translation; this.backend = backend; this.reason = reason
        }
        boolean isAccepted() { translation != null }
        boolean isScan() { files != null }
    }

    /**
     * A Project/Filter directly over a Parquet scan: decide the calc as {@link #decide} does, then
     * whether Xolve's ParquetScan can replace Spark's, so the batches are decoded into device-visible
     * buffers and nothing is staged. If it can't, the calc may still run over Spark's scan.
     * {@code scanProblem} is what the Scala side found (partitioning, bucketing, format), or null.
     */
    static Decision decideScan(List<NamedExpression> projectList, Expression condition, List<Attribute> input,
                               boolean ansi, String backend, int minCost, List<String> files, String scanProblem,
                               boolean allowDrift = false) {
        def d = decide(projectList, condition, input, ansi, backend, minCost, allowDrift)
        if (!d.accepted) return d
        String problem = scanProblem ?: d.translation.exact ? "whole-number arithmetic (a DECIMAL's, a time's) may need Spark's evaluation of a batch" : problemReading(input, files)
        if (problem) {
            log("  ...over Spark's scan: $problem")
            return d
        }
        d.files = files
        d.columns = input.collect { it.name() }
        log("  ...and Xolve scans the ${files.size()} Parquet file(s) itself: no staging")
        d
    }

    private static String problemReading(List<Attribute> input, List<String> files) {
        def bad = input.find { !(it.dataType() instanceof IntegerType || it.dataType() instanceof FloatType ||
                it.dataType() instanceof DoubleType || it.dataType() instanceof StringType) }
        if (bad) return "column ${bad.name()} is ${bad.dataType().simpleString()}"
        if (files.empty) return 'no files'
        def remote = files.find { !it.startsWith('file:') }
        if (remote) return "$remote is not a local file"
        try {
            // the footer of the first file: every column present, with a type the scan decodes
            new RootAllocator().withCloseable { alloc ->
                def scan = new ParquetScan([Path.of(URI.create(files[0]))], input.collect { it.name() }, alloc)
                scan.close()
            }
        } catch (Exception e) {
            return "Xolve's scan can't read it: ${e.message}"
        }
        null
    }

    private static final int TIMES_FLOOR = 10

    static Decision decide(List<NamedExpression> projectList, Expression condition, List<Attribute> input,
                           boolean ansi, String backend, int minCost, boolean allowDrift = false) {
        try {
            def t = SparkTranslator.translate(projectList, condition, input, ansi)
            def kernel = KernelGenerator.generate(t.deviceSchema() + t.hostSchema(), t.filter, t.computed)
            if (backend == 'cpu') return accept(t, 'cpu', "cost/row ${kernel.costPerRow}")
            boolean vectors = !t.vectorDims.isEmpty()
            if (vectors && kernel.usesDouble && allowDrift && TornadoBackend.available() && !fp64()) {
                // no fp64: Spark's similarities in float, the accepted drift
                t = SparkTranslator.translate(projectList, condition, input, ansi, true)
                kernel = KernelGenerator.generate(t.deviceSchema() + t.hostSchema(), t.filter, t.computed)
            }
            if (kernel.drift && !allowDrift) return refuse("the expression uses ${kernel.drift.toUpperCase()}, whose device result may differ from ${vectors ? "Spark's" : 'java.lang.Math'} in its last bits (spark.xolve.allowDrift=true accepts that; spark.xolve.backend=cpu is exact)")
            String filterDrift = t.filter == null ? null : KernelGenerator.drift(t.filter)
            if (filterDrift) return refuse("the filter uses ${filterDrift.toUpperCase()}, whose device result may differ from Spark's and so select different rows")
            if (!TornadoBackend.available()) return refuse('no TornadoVM runtime in this JVM')
            if (!kernel.gpuCapable) return refuse('too many columns for one TornadoVM task')
            if (kernel.usesDouble && !fp64()) return refuse("the expression computes in DOUBLE and the device has no fp64${vectors ? ' (spark.xolve.allowDrift=true computes vector similarities in float; spark.xolve.backend=cpu is exact)' : ''}")
            if (kernel.costPerRow < minCost) return refuse("cost/row ${kernel.costPerRow} is below spark.xolve.minCost=$minCost: Spark's codegen is faster")
            // dates and times aren't a reason to take work from Spark: they are read through its scan, in batches too small to be
            // worth a device unless there is much else to do to each row (SparkTimeBench, §5zzc)
            int times = KernelGenerator.timeCost(t.filter) + (int) t.computed.values().sum(0) { Expr e -> KernelGenerator.timeCost(e) }
            if (times > 0 && kernel.costPerRow - times < TIMES_FLOOR * minCost) return refuse("cost/row ${kernel.costPerRow}, ${times} of it for dates and times: with those, less than ${TIMES_FLOOR} times spark.xolve.minCost=$minCost besides isn't worth the device")
            accept(t, 'gpu', "cost/row ${kernel.costPerRow}${kernel.drift ? ", ${kernel.drift.toUpperCase()} may drift: allowed" : ''}")
        } catch (SparkTranslator.Refused r) {
            refuse(r.message)
        } catch (Throwable e) {
            refuse("unexpected: $e")
        }
    }

    private static boolean fp64() {
        try {
            uk.ac.manchester.tornado.api.TornadoExecutionPlan.defaultDevice.deviceContext.FP64Supported
        } catch (Throwable ignored) {
            false
        }
    }

    private static Decision accept(SparkTranslator.Translation t, String backend, String why) {
        log("offload to $backend: $t ($why)")
        new Decision(t, backend, why)
    }

    private static Decision refuse(String reason) {
        log("keep Spark's operator: $reason")
        new Decision(null, null, reason)
    }

    /** a decision made elsewhere (a join, SparkJoin), logged with these */
    static void record(String s) { log(s) }

    private static void log(String s) {
        decisions << s
        System.err.println "[xolve] $s"
    }
}
