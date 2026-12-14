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
import org.apache.arrow.vector.types.pojo.Field
import uk.ac.manchester.tornado.api.runtime.TornadoRuntimeProvider
import uk.ac.manchester.tornado.api.types.arrays.ByteArray
import uk.ac.manchester.tornado.api.types.arrays.FloatArray
import uk.ac.manchester.tornado.api.types.arrays.IntArray
import xolve.codegen.GeneratedKernel
import xolve.codegen.KernelCompiler
import xolve.codegen.KernelGenerator
import xolve.expr.Expr
import xolve.expr.ExprParser
import xolve.memory.DeviceColumn

import java.lang.foreign.MemorySegment
import java.lang.foreign.ValueLayout

/**
 * Subnormal FLOATs, those nearer 0 than 2^-126 (about 1.2e-38). Some devices compute with 0 in their place, as Metal's
 * specification allows and Apple's GPUs do: there 1e-40 = 0 is true. So {@link TornadoBackend} looks for them in
 * each batch, and gives a batch that has one to the CPU (DESIGN.md section 4).
 */
@CompileStatic
class TinyValues {
    private static volatile Boolean flushed

    /** whether any of the first n values is subnormal. No branches, so the JIT compiler makes SIMD of it */
    static boolean any(FloatArray values, int n) {
        MemorySegment bits = values.segment
        int found = 0
        for (int i = 0; i < n; i++) {
            // without its sign and less 1, a subnormal is in [0, 0x7fffff): only for those are both sign bits set
            int x = (bits.get(ValueLayout.JAVA_INT_UNALIGNED, ((long) i) << 2) & 0x7fffffff) - 1
            found |= ~x & (x - 0x7fffff)
        }
        found < 0
    }

    /** whether the default device takes them for 0: known of Metal, and asked of any other, once */
    static boolean flushedByDevice() {
        if (flushed == null) {
            synchronized (TinyValues) {
                if (flushed == null) {
                    if (TornadoRuntimeProvider.tornadoRuntime.getBackendType(0).name() == 'METAL') flushed = true
                    else {
                        Boolean answer = ask()
                        if (answer == null) return true      // the device is busy: to be safe, and ask again next time
                        flushed = answer
                    }
                }
            }
        }
        flushed
    }

    /** doubles a value on the device: true if that doesn't give its double, null if the device had no slot free */
    static Boolean ask(float value = 1e-40f) {
        int n = 8
        def schema = [x: DeviceColumn.float4('x')] as Map<String, Field>
        def kernel = KernelGenerator.generate(schema, null, [y: ExprParser.parse('x * 2')] as Map<String, Expr>)
        FloatArray result = null
        Object[] args = kernel.params.collect { GeneratedKernel.Param p ->
            switch (p.role) {
                case GeneratedKernel.Role.IN_VALUES: return (Object) filled(n, value)
                case GeneratedKernel.Role.OUT_VALUES: return result = filled(n, 0f)
                case GeneratedKernel.Role.META:
                    def meta = new IntArray(1)
                    meta.set(0, n)
                    return meta
                default:
                    def bitmap = new ByteArray(n)
                    bitmap.init((byte) -1)
                    return bitmap
            }
        } as Object[]
        try {
            def plan = KernelCompiler.compile(kernel).getMethod('plan', String, int, boolean, Object[]).invoke(null, 'tiny', 1, true, args)
            try {
                if (!DeviceGate.SHARED.run({ plan.invokeMethod('execute', null) } as Runnable, {} as Runnable)) return null
            } finally {
                DeviceGate.SHARED.alone({ plan.invokeMethod('close', null) } as Runnable)
            }
            result.get(0) != 2f * value
        } catch (Throwable ignored) {
            true                                              // a device that can't say is taken to
        }
    }

    private static FloatArray filled(int n, float value) {
        def a = new FloatArray(n)
        a.init(value)
        a
    }
}
