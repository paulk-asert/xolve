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
package xolve.exec

import groovy.transform.CompileStatic
import uk.ac.manchester.tornado.api.types.arrays.FloatArray
import uk.ac.manchester.tornado.api.types.arrays.IntArray
import xolve.codegen.GeneratedKernel

import java.util.concurrent.atomic.AtomicInteger

/**
 * Offloads kernels through TornadoVM (Metal, OpenCL, CUDA/PTX, SPIR-V: whatever the SDK provides).
 * <p>
 * The plan is built once per operator and stays bound to the batch's buffers; the producer
 * refills those buffers in place, so each batch is just {@code execute()}: TornadoVM moves the
 * inputs to the device and the outputs back, and nothing is copied on the JVM side.
 * <p>
 * Like Gluten's fallback to vanilla Spark, a kernel TornadoVM can't compile (or a device error)
 * makes that operator continue on the CPU backend rather than failing the query.
 */
@CompileStatic
class TornadoBackend implements Backend {
    private static final AtomicInteger IDS = new AtomicInteger()
    private final CpuBackend fallback = new CpuBackend()
    /**
     * Kernels with less estimated work per row than this stay on the CPU: for them, moving the
     * columns costs more than the GPU saves (measured on an M4 Pro, see KernelBench). 0 offloads all.
     */
    int minCostForGpu = Integer.getInteger('xolve.minGpuCost', 40)
    /**
     * Compile kernels without fast-math (TornadoExecutionPlan.withStrictFloatingPoint), so the
     * device rounds +, -, *, / and sqrt as the JVM does. Off trades exactness for speed.
     */
    boolean strictFloatingPoint = !Boolean.getBoolean('xolve.fastMath')
    /**
     * Run kernels calling SIN, EXP, POW... (Functions.DRIFT_SENSITIVE) on the device, where their
     * results may differ from java.lang.Math in the last bits. Off by default, so they run on the CPU
     * backend, which calls java.lang.Math; a model's expressions (Exprs.model) are allowed either way.
     * {@code -Dxolve.allowDrift=true}.
     */
    boolean allowDrift = Boolean.getBoolean('xolve.allowDrift')
    /**
     * Let the device take FLOATs nearer 0 than about 1.2e-38 for 0, if it does. Off by default, so each batch is looked
     * through for them first, and one that has any runs on the CPU (TinyValues): 2 to 3% of a query's time.
     * What isn't seen is such a value that comes of others, as in 1e-30 * 1e-10. {@code -Dxolve.flushTiny=true}.
     */
    boolean flushTiny = Boolean.getBoolean('xolve.flushTiny')
    /** how this backend's batches share the device with the rest of the JVM's queries (DeviceGate) */
    DeviceGate gate = DeviceGate.SHARED

    String getName() { 'tornado' }

    /** kernels (by class name) the device couldn't run: later binds go straight to the CPU */
    private static final Set<String> FAILED = java.util.concurrent.ConcurrentHashMap.newKeySet()
    /** kernels kept on the CPU, each logged once */
    private static final Set<String> SAID = java.util.concurrent.ConcurrentHashMap.newKeySet()
    private static volatile Boolean fp64

    /** whether the default device computes in double (Metal doesn't) */
    static boolean fp64Supported() {
        if (fp64 == null) {
            try {
                fp64 = (Boolean) uk.ac.manchester.tornado.api.TornadoExecutionPlan.defaultDevice.deviceContext.FP64Supported
            } catch (Throwable ignored) {
                fp64 = false
            }
        }
        fp64
    }

    private static Backend.BoundKernel onCpu(Backend.BoundKernel cpu, String why) {
        new Backend.BoundKernel() {
            void run() { cpu.run() }
            String getRanOn() { "cpu ($why)" }
            void close() { cpu.close() }
        }
    }

    static boolean available() {
        try {
            Class.forName('uk.ac.manchester.tornado.api.TornadoExecutionPlan')
            Class.forName('uk.ac.manchester.tornado.api.runtime.TornadoRuntimeProvider')
                    .getMethod('getTornadoRuntime').invoke(null)
            true
        } catch (Throwable ignored) {
            false
        }
    }

    private static Backend.Placement kept(String brief, String reason) { new Backend.Placement(false, brief, reason) }

    Backend.Placement place(GeneratedKernel kernel) {
        if (!kernel.gpuCapable) {
            return xolve.expr.Functions.hostOnly(kernel.source) ? kept('a function only the CPU has', 'it calls a function only the CPU has (ROUND, TRUNC, MOD, LOG10 or ATAN2)')
                    : kept('too many parameters', 'it reads and writes more columns than one TornadoVM task takes')
        }
        if (kernel.costPerRow < minCostForGpu) {
            return kept("cost ${kernel.costPerRow} < ${minCostForGpu}", "it is cheap, at a cost of ${kernel.costPerRow} a row: below ${minCostForGpu} (-Dxolve.minGpuCost), moving the columns costs more than the device saves")
        }
        if (FAILED.contains(kernel.className)) return kept('the device failed this kernel before', 'the device failed this kernel before')
        if (kernel.drift && !allowDrift) {
            return kept("${kernel.drift.toUpperCase()} may drift on the device", "it calls ${kernel.drift.toUpperCase()}, whose device result may differ from java.lang.Math in the last digits (-Dxolve.allowDrift=true accepts that)")
        }
        if (kernel.usesDouble && !fp64Supported()) return kept('double, no fp64 on the device', 'it computes in DOUBLE, and the device has no fp64')
        if (kernel.tinyConstant && !flushTiny && TinyValues.flushedByDevice()) {
            return kept('a constant the device takes for 0', 'it has a constant so near 0 that the device takes it for 0 (-Dxolve.flushTiny=true accepts that)')
        }
        Backend.Placement.DEVICE
    }

    /** the FLOAT inputs to look through before each batch; none if the device keeps tiny values, or may drop them */
    private List<FloatArray> toCheck(GeneratedKernel kernel, Object[] args) {
        List<FloatArray> floats = []
        kernel.params.eachWithIndex { GeneratedKernel.Param p, int i ->
            // not a vector's: one so small can't change a similarity, unless that is nearly as small
            if (p.role == GeneratedKernel.Role.IN_VALUES && !p.vector && args[i] instanceof FloatArray) floats << (FloatArray) args[i]
        }
        floats && !flushTiny && TinyValues.flushedByDevice() ? floats : []
    }

    /** a join's build side, the same for every batch */
    private boolean tinyInConstants(GeneratedKernel kernel, Object[] args) {
        if (flushTiny) return false
        for (int i = 0; i < args.length; i++) {
            if (kernel.params[i].role != GeneratedKernel.Role.CONSTANT || !(args[i] instanceof FloatArray)) continue
            def a = (FloatArray) args[i]
            if (TinyValues.any(a, a.size) && TinyValues.flushedByDevice()) return true
        }
        false
    }

    BoundKernel bind(GeneratedKernel kernel, Class<?> kernelClass, Object[] args, int capacity) {
        def cpu = fallback.bind(kernel, kernelClass, args, capacity)
        def placed = place(kernel)
        if (!placed.onDevice) {
            // a cheap kernel is as it should be; the rest are worth a line, once each
            if (kernel.costPerRow >= minCostForGpu && !FAILED.contains(kernel.className) && SAID.add(kernel.className)) {
                System.err.println "[xolve] ${kernel.className}: ${placed.reason}, using the CPU"
            }
            return onCpu(cpu, placed.brief)
        }
        if (tinyInConstants(kernel, args)) return onCpu(cpu, 'tiny values in the build side')
        def floats = toCheck(kernel, args) as FloatArray[]
        IntArray rows = floats.length == 0 ? null : (IntArray) args[kernel.params.findIndexOf { GeneratedKernel.Param p -> p.role == GeneratedKernel.Role.META }]
        int workItems = (capacity + kernel.rowsPerItem - 1).intdiv(kernel.rowsPerItem) as int   // rounded up, as FusedAggregate sizes its partials
        String name = "x${IDS.incrementAndGet()}"
        def plan = kernelClass.getMethod('plan', String, int, boolean, Object[]).invoke(null, name, workItems, strictFloatingPoint, args)
        new BoundKernel() {
            boolean onCpu = false
            boolean busy = false                  // the last batch ran on the CPU because the device was busy
            boolean tiny = false                  // ... because it had values the device takes for 0

            void run() {
                tiny = !onCpu && anyTiny()
                if (!onCpu && !tiny) {
                    try {
                        // the device is shared by every query in this JVM: a slot, or the CPU (DeviceGate)
                        busy = !gate.run({ plan.invokeMethod('execute', null) } as Runnable, { cpu.run() } as Runnable)
                        return
                    } catch (Throwable t) {
                        def cause = t
                        while (cause.cause != null && cause.cause != cause) cause = cause.cause
                        if (FAILED.add(kernel.className)) System.err.println "[xolve] ${kernel.className}: TornadoVM failed (${cause}), falling back to the CPU"
                        onCpu = true
                    }
                }
                cpu.run()
            }

            private boolean anyTiny() {
                for (FloatArray a : floats) if (TinyValues.any(a, rows.get(0))) return true
                false
            }

            String getRanOn() { onCpu ? 'cpu (fallback)' : tiny ? 'cpu (tiny values)' : busy ? 'cpu (device busy)' : 'tornado' }

            void close() {
                try { gate.alone({ plan.invokeMethod('close', null) } as Runnable) } catch (Throwable ignored) {}
            }
        }
    }
}
