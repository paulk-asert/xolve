package xolve.exec

import groovy.transform.CompileStatic
import xolve.codegen.GeneratedKernel
import uk.ac.manchester.tornado.api.types.arrays.IntArray

import java.lang.invoke.MethodHandle
import java.lang.invoke.MethodHandles
import java.util.stream.IntStream

/**
 * Runs the generated {@code cpu} method over the same off-heap buffers on a fork/join pool.
 * HotSpot's C2 compiles (and where it can, auto-vectorises) it like any other JVM code.
 */
@CompileStatic
class CpuBackend implements Backend {
    static final int ROWS_PER_TASK = 16 * 1024   // rows per fork/join task

    String getName() { 'cpu' }

    Placement place(GeneratedKernel kernel) { Placement.CPU }

    BoundKernel bind(GeneratedKernel kernel, Class<?> kernelClass, Object[] args, int capacity) {
        def cpu = kernelClass.methods.find { it.name == 'cpu' }
        MethodHandle mh = MethodHandles.lookup().unreflect(cpu).asSpreader(Object[], cpu.parameterCount)
        def reduce = kernelClass.methods.find { it.name == 'cpuReduce' }
        MethodHandle reduceMh = reduce ? MethodHandles.lookup().unreflect(reduce).asSpreader(Object[], reduce.parameterCount) : null
        IntArray meta = (IntArray) args[args.length - 1]
        int perItem = kernel.rowsPerItem
        int itemsPerTask = Math.max(1, ROWS_PER_TASK.intdiv(perItem) as int)
        new BoundKernel() {
            void run() {
                int groups = (meta.get(0) + perItem - 1).intdiv(perItem) as int
                int tasks = (groups + itemsPerTask - 1).intdiv(itemsPerTask) as int
                IntStream.range(0, tasks).parallel().forEach { int t ->
                    Object[] call = new Object[args.length + 2]
                    call[0] = t * itemsPerTask
                    call[1] = Math.min(groups, (t + 1) * itemsPerTask)
                    System.arraycopy(args, 0, call, 2, args.length)
                    mh.invoke(call)
                }
                if (reduceMh != null) {
                    Object[] call = new Object[args.length + 2]
                    call[0] = 0
                    call[1] = kernel.reduceSlots
                    System.arraycopy(args, 0, call, 2, args.length)
                    reduceMh.invoke(call)
                }
            }

            String getRanOn() { 'cpu' }

            void close() {}
        }
    }
}
