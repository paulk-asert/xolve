package org.apache.xolve.exec

import groovy.transform.CompileStatic
import org.apache.xolve.codegen.GeneratedKernel

/**
 * Where kernels run. Every operator is written once against this; the CPU backend is always
 * available, TornadoVM is used when the JVM was started through the tornado launcher.
 */
@CompileStatic
interface Backend {
    String getName()

    /**
     * Bind a compiled kernel to buffers. {@code args} line up with {@link GeneratedKernel#params};
     * the last one is the META IntArray whose element 0 is the row count, updated per batch.
     */
    BoundKernel bind(GeneratedKernel kernel, Class<?> kernelClass, Object[] args, int capacity)

    @CompileStatic
    interface BoundKernel extends AutoCloseable {
        void run()
        /** which backend actually ran the last batch (the GPU may have fallen back) */
        String getRanOn()
        void close()
    }
}
