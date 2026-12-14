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
package xolve.flink

import groovy.transform.CompileStatic
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory
import org.apache.flink.streaming.api.operators.StreamOperatorFactory
import org.apache.flink.table.accelerator.AccelIrVersion
import org.apache.flink.table.accelerator.AccelNode
import org.apache.flink.table.accelerator.AccelWorkProfile
import org.apache.flink.table.data.RowData
import org.apache.flink.table.runtime.accelerator.AcceleratorContext
import org.apache.flink.table.runtime.accelerator.AcceleratorCost
import org.apache.flink.table.runtime.accelerator.AcceleratorPlan
import org.apache.flink.table.runtime.accelerator.AcceleratorProvider
import xolve.codegen.KernelGenerator
import xolve.exec.TornadoBackend
import uk.ac.manchester.tornado.api.TornadoExecutionPlan

import java.util.concurrent.CopyOnWriteArrayList

/**
 * Xolve as a Flink accelerator provider (the SPI on the gpu-offload branch of beestream-ai/flink).
 * Flink's planner lowers an eligible Calc to its accelerator IR; on each TaskManager Flink asks
 * this provider, found through ServiceLoader, whether it can serve that subtree and at what cost.
 * Answering no is ordinary: Flink then runs the operator it generated itself.
 * <p>
 * Decisions, with reasons, are logged and kept in {@link #decisions} (for tests and demos).
 */
@CompileStatic
class XolveAcceleratorProvider implements AcceleratorProvider {
    static final List<String> decisions = new CopyOnWriteArrayList<>()

    /**
     * gpu (the default): accept what TornadoVM's device can run, claiming a speed-up from the
     * arithmetic per row. cpu ({@code -Dxolve.flink.backend=cpu}): accept anything Xolve can
     * translate and run it on Xolve's CPU backend, whose fused kernels compute common subexpressions
     * once (Flink's generated code doesn't), which pays when expressions share expensive parts; a
     * model over features is the example. DOUBLE work is fine there.
     */
    static String backend = System.getProperty('xolve.flink.backend', 'gpu')

    String name() { 'xolve' }

    int supportedIrVersion() { AccelIrVersion.CURRENT }

    Optional<AcceleratorPlan> accept(AccelNode subtree, AccelWorkProfile work) {
        try {
            def translation = FlinkIrTranslator.translate(subtree)
            def kernel = KernelGenerator.generate(translation.deviceSchema(), translation.filter, translation.computed)
            if (backend == 'cpu') {
                int cost = kernel.costPerRow
                // a modest claim: what fusion and CSE save on the CPU grows with the work per row
                double speedup = Math.max(0.5d, Math.min(4d, cost / 100d))
                decisions << "accept  ($translation) on the CPU, cost/row $cost, claimed speed-up ${String.format('%.1f', speedup)}x".toString()
                log(decisions.last())
                return Optional.<AcceleratorPlan> of(new XolvePlan(translation, new AcceleratorCost(speedup, 50_000_000L, 200_000L), 'cpu'))
            }
            if (!TornadoBackend.available()) return decline('no TornadoVM runtime in this JVM')
            if (!kernel.gpuCapable) return decline('too many columns for one TornadoVM task')
            if (kernel.usesDouble && !fp64()) {
                return decline("the subtree computes in DOUBLE and ${TornadoExecutionPlan.defaultDevice.deviceName} has no fp64")
            }
            // a rough model from KernelBench: moving a column costs about the same whatever the kernel
            // does, so the speed-up grows with the arithmetic per row. Below ~40 the CPU is faster.
            int cost = kernel.costPerRow
            double speedup = Math.max(0.2d, Math.min(25d, cost / 40d))
            decisions << "accept  ($translation) cost/row $cost, claimed speed-up ${String.format('%.1f', speedup)}x".toString()
            log(decisions.last())
            return Optional.<AcceleratorPlan> of(new XolvePlan(translation, new AcceleratorCost(speedup, 50_000_000L, 200_000L), 'gpu'))
        } catch (FlinkIrTranslator.Refused r) {
            return decline(r.message)
        } catch (Throwable t) {
            return decline("unexpected: $t")   // accept must never throw: Flink has a CPU operator ready
        }
    }

    StreamOperatorFactory<RowData> createOperator(AcceleratorPlan plan, AcceleratorContext context) {
        def translation = ((XolvePlan) plan).translation
        SimpleOperatorFactory.of(new XolveCalcOperator(translation, context.maxBatchSize(), ((XolvePlan) plan).backend))
    }

    private static boolean fp64() {
        try {
            TornadoExecutionPlan.defaultDevice.deviceContext.FP64Supported
        } catch (Throwable ignored) {
            false
        }
    }

    private static Optional<AcceleratorPlan> decline(String reason) {
        decisions << "decline $reason".toString()
        log(decisions.last())
        Optional.empty()
    }

    private static void log(String s) { System.err.println "[xolve] $s" }

    @CompileStatic
    static class XolvePlan implements AcceleratorPlan {
        final FlinkIrTranslator.Translation translation
        final AcceleratorCost cost
        final String backend

        XolvePlan(FlinkIrTranslator.Translation translation, AcceleratorCost cost, String backend) {
            this.translation = translation
            this.cost = cost
            this.backend = backend
        }

        AcceleratorCost cost() { cost }

        Serializable payload() { translation }
    }
}
