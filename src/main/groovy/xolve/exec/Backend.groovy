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
import xolve.codegen.GeneratedKernel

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

    /**
     * Where it would run a kernel, and why if that is the CPU though there is a device: what {@link #bind}
     * goes by, so that a plan can say it before anything runs.
     */
    Placement place(GeneratedKernel kernel)

    @CompileStatic
    static class Placement {
        static final Placement CPU = new Placement(false, null, null), DEVICE = new Placement(true, null, null)
        final boolean onDevice
        /** the reason in a few words, for a profile, and in full, for a plan; null if there is nothing to say */
        final String brief, reason

        Placement(boolean onDevice, String brief, String reason) { this.onDevice = onDevice; this.brief = brief; this.reason = reason }

        String toString() { onDevice ? 'on the device' : "on the CPU${reason ? ": $reason" : ''}" }
    }

    @CompileStatic
    interface BoundKernel extends AutoCloseable {
        void run()
        /** which backend actually ran the last batch (the GPU may have fallen back) */
        String getRanOn()
        void close()
    }
}
