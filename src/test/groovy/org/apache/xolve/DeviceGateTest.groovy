package org.apache.xolve

import org.apache.xolve.exec.DeviceGate
import org.junit.jupiter.api.Test

import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/** The device shared by many sessions' queries: never more than its slots at once, waiting or the CPU when busy. */
class DeviceGateTest {
    /** 8 threads, 20 batches each, a "device" that takes 2 ms a batch; how many ran on it at once at most */
    static Map<String, Integer> contend(DeviceGate gate) {
        def now = new AtomicInteger(), most = new AtomicInteger(), device = new AtomicInteger(), cpu = new AtomicInteger()
        def pool = Executors.newFixedThreadPool(8)
        def start = new CountDownLatch(1)
        8.times {
            pool.submit {
                start.await()
                20.times {
                    gate.run({
                        int n = now.incrementAndGet()
                        most.accumulateAndGet(n, Math::max)
                        Thread.sleep(2)
                        device.incrementAndGet()
                        now.decrementAndGet()
                    } as Runnable, { cpu.incrementAndGet() } as Runnable)
                }
            }
        }
        start.countDown()
        pool.shutdown()
        assert pool.awaitTermination(60, TimeUnit.SECONDS)
        [most: most.get(), device: device.get(), cpu: cpu.get()]
    }

    @Test
    void waitingKeepsEveryBatchOnTheDeviceWithinItsSlots() {
        def gate = new DeviceGate(2, false)
        def r = contend(gate)
        assert r.most <= 2 && r.device == 160 && r.cpu == 0
        assert gate.onDevice.get() == 160 && gate.waited.get() > 0 && gate.toCpu.get() == 0
    }

    @Test
    void theCpuTakesWhatTheBusyDeviceCant() {
        def gate = new DeviceGate(1, true)
        def r = contend(gate)
        assert r.most == 1 && r.device + r.cpu == 160 && r.cpu > 0
        assert gate.toCpu.get() == r.cpu && gate.waited.get() == 0
    }

    @Test
    void atLeastOneSlot() {
        try { new DeviceGate(0, false); assert false } catch (IllegalArgumentException e) { assert e.message.contains('at least 1') }
    }
}
