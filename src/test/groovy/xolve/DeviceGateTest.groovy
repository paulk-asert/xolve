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
package xolve

import xolve.exec.DeviceGate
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

    /** what a query does as it leaves the device has no batch beside it */
    @Test
    void aloneOnTheDevice() {
        def gate = new DeviceGate(3, false), running = new AtomicInteger(), beside = new AtomicInteger(), left = new AtomicInteger()
        def pool = Executors.newFixedThreadPool(8)
        def all = (0..<8).collect { int t ->
            pool.submit({
                30.times {
                    gate.run({ running.incrementAndGet(); Thread.sleep(1); running.decrementAndGet() } as Runnable, {} as Runnable)
                    gate.alone({ if (running.get() != 0) beside.incrementAndGet(); Thread.sleep(1); if (running.get() != 0) beside.incrementAndGet(); left.incrementAndGet() } as Runnable)
                }
            } as Runnable)
        }
        all*.get(60, TimeUnit.SECONDS)
        pool.shutdown()
        assert beside.get() == 0 && left.get() == 240
    }

    /** a query leaving the device doesn't make it busy: a batch waits for it, and doesn't go to the CPU */
    @Test
    void leavingIsNotBusy() {
        def gate = new DeviceGate(1, true), started = new CountDownLatch(1), go = new CountDownLatch(1)
        def leaver = Thread.start { gate.alone({ started.countDown(); go.await() } as Runnable) }
        started.await()
        def onDevice = new AtomicInteger(-1)
        def batch = Thread.start { onDevice.set(gate.run({} as Runnable, {} as Runnable) ? 1 : 0) }
        Thread.sleep(50)
        assert onDevice.get() == -1
        go.countDown()
        [leaver, batch]*.join(10_000)
        assert onDevice.get() == 1 && gate.toCpu.get() == 0
    }

    /**
     * With a device (./gradlew testSharedGpu): short queries on several threads, all of them probing one join
     * table and reading one time zone's clock, so that each ends while others use the same buffers.
     */
    static void main(String[] args) {
        assert xolve.exec.TornadoBackend.available()
        def dir = java.nio.file.Files.createTempDirectory('xolve-shared'), file = dir.resolve('t.parquet')
        ZonedTimestampTest.write(file, 'int64 ts (TIMESTAMP(MICROS,true)); optional int32 x', (0..<4096).collect { 1_735_689_600_000_000L + it * 9_000_000_001L }, true)
        def table = xolve.ops.JoinTable.fromRows('shared', (0..<1024).collect { [id: it, w: (float) it] as Map<String, Object> }, [id: xolve.memory.DeviceColumn.int32('id'), w: xolve.memory.DeviceColumn.float4('w')], ['id'], [w: 'w'], true)
        Map<String, Closure<Query>> queries = [
                'a join table': { Query.parquet(file).join(table, on: 'id', columns: ['w']).project(id: 'id', y: 'w * 2') },
                'a time zone' : { Query.parquet(file).project(id: 'id', y: xolve.expr.TimeFn.part('hour', xolve.expr.TimeFn.local(new xolve.expr.Col('ts'), 'America/New_York'))) }]
        queries.each { String what, Closure<Query> q ->
            def want = q().execute(new xolve.exec.CpuBackend()).rows
            def pool = Executors.newFixedThreadPool(6), device = new AtomicInteger()
            def runs = (0..<6).collect {
                pool.submit({
                    (args ? args[0] as int : 300).times {
                        def r = q().execute(new xolve.exec.TornadoBackend(minCostForGpu: 0))
                        assert r.rows == want, what
                        if (r.profile.any { it.contains('on tornado') }) device.incrementAndGet()
                    }
                } as Runnable)
            }
            runs*.get()
            pool.shutdown()
            println "$what shared by queries on 6 threads: ${device.get()} of them on the device, every answer the CPU's"
        }
    }

    @Test
    void atLeastOneSlot() {
        try { new DeviceGate(0, false); assert false } catch (IllegalArgumentException e) { assert e.message.contains('at least 1') }
    }
}
