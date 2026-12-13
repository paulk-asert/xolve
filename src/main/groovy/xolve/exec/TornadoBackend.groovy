package xolve.exec

import groovy.transform.CompileStatic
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
    /** how this backend's batches share the device with the rest of the JVM's queries (DeviceGate) */
    DeviceGate gate = DeviceGate.SHARED

    String getName() { 'tornado' }

    /** kernels (by class name) the device couldn't run: later binds go straight to the CPU */
    private static final Set<String> FAILED = java.util.concurrent.ConcurrentHashMap.newKeySet()
    /** kernels kept on the CPU for drift, each logged once */
    private static final Set<String> DRIFTING = java.util.concurrent.ConcurrentHashMap.newKeySet()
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

    BoundKernel bind(GeneratedKernel kernel, Class<?> kernelClass, Object[] args, int capacity) {
        def cpu = fallback.bind(kernel, kernelClass, args, capacity)
        if (!kernel.gpuCapable) {
            String why = xolve.expr.Functions.hostOnly(kernel.source) ? 'it calls a function only the CPU has (ROUND, TRUNC, MOD, LOG10, ATAN2)' : 'too many parameters for a TornadoVM task'
            System.err.println "[xolve] ${kernel.className}: $why, using the CPU"
            return cpu
        }
        if (kernel.costPerRow < minCostForGpu) return onCpu(cpu, "cost ${kernel.costPerRow} < ${minCostForGpu}")
        if (FAILED.contains(kernel.className)) return onCpu(cpu, 'the device failed this kernel before')
        if (kernel.drift && !allowDrift) {
            if (DRIFTING.add(kernel.className)) System.err.println "[xolve] ${kernel.className}: calls ${kernel.drift.toUpperCase()}, whose device result may differ from java.lang.Math, using the CPU (-Dxolve.allowDrift=true allows it)"
            return onCpu(cpu, "${kernel.drift.toUpperCase()} may drift on the device")
        }
        if (kernel.usesDouble && !fp64Supported()) {
            if (FAILED.add(kernel.className)) System.err.println "[xolve] ${kernel.className}: computes in double and the device has no fp64, using the CPU"
            return onCpu(cpu, 'double, no fp64 on the device')
        }
        int workItems = (capacity + kernel.rowsPerItem - 1).intdiv(kernel.rowsPerItem) as int   // rounded up, as FusedAggregate sizes its partials
        String name = "x${IDS.incrementAndGet()}"
        def plan = kernelClass.getMethod('plan', String, int, boolean, Object[]).invoke(null, name, workItems, strictFloatingPoint, args)
        new BoundKernel() {
            boolean onCpu = false
            boolean busy = false                  // the last batch ran on the CPU because the device was busy

            void run() {
                if (!onCpu) {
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

            String getRanOn() { onCpu ? 'cpu (fallback)' : busy ? 'cpu (device busy)' : 'tornado' }

            void close() {
                try { plan.invokeMethod('close', null) } catch (Throwable ignored) {}
            }
        }
    }
}
