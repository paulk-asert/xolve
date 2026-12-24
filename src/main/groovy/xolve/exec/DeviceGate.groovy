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

import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.AtomicLong

/**
 * Shares the device among the queries of one JVM: a Kyuubi engine, a Spark executor or a Flight SQL
 * service runs many sessions' queries at once, and they have one GPU between them. At most
 * {@code slots} batches run on the device at a time ({@code -Dxolve.gpu.slots}, default 2). When all
 * are taken, a batch runs on the CPU backend instead ({@code -Dxolve.gpu.whenBusy=cpu}, the default),
 * or waits for one ({@code wait}): the CPU runs the same generated kernel, and with strict floating
 * point (the default) its results are the device's, so a query may mix the two batch by batch, and
 * the device and the cores work at once. The counters say how contended the device was.
 */
@CompileStatic
class DeviceGate {
    static final DeviceGate SHARED = new DeviceGate(Integer.getInteger('xolve.gpu.slots', 2),
            System.getProperty('xolve.gpu.whenBusy', 'cpu') != 'wait')

    final int slots
    final boolean cpuWhenBusy
    private final Semaphore free
    final AtomicLong onDevice = new AtomicLong(), waited = new AtomicLong(), waitNanos = new AtomicLong(), toCpu = new AtomicLong()

    DeviceGate(int slots, boolean cpuWhenBusy) {
        if (slots < 1) throw new IllegalArgumentException("xolve.gpu.slots must be at least 1, not $slots")
        this.slots = slots
        this.cpuWhenBusy = cpuWhenBusy
        this.free = new Semaphore(slots, true)            // fair: sessions take turns in arrival order
    }

    /** runs a batch on the device if a slot is free (or frees up, when waiting), else on the CPU; true if on the device */
    boolean run(Runnable device, Runnable cpu) {
        if (!free.tryAcquire()) {
            if (cpuWhenBusy) {
                toCpu.incrementAndGet()
                cpu.run()
                return false
            }
            long t0 = System.nanoTime()
            free.acquireUninterruptibly()
            waited.incrementAndGet()
            waitNanos.addAndGet(System.nanoTime() - t0)
        }
        try {
            onDevice.incrementAndGet()
            device.run()
            true
        } finally {
            free.release()
        }
    }

    String toString() {
        String.format('device gate: %d slot(s), when busy %s; %,d batches on the device, %,d waited (%.0f ms), %,d sent to the CPU',
                slots, cpuWhenBusy ? 'the CPU' : 'wait', onDevice.get(), waited.get(), waitNanos.get() / 1e6d, toCpu.get())
    }
}
