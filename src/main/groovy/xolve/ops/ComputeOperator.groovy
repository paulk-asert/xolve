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
package xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Field
import xolve.codegen.GeneratedKernel
import xolve.codegen.KernelCompiler
import xolve.codegen.KernelGenerator
import xolve.exec.Backend
import xolve.expr.Col
import xolve.expr.Expr
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import uk.ac.manchester.tornado.api.types.arrays.IntArray

/**
 * Fused FilterProject: one generated kernel evaluates the filter and every computed projection
 * for a batch. Plain column references pass through untouched (same vectors, not copies), and
 * the filter becomes a selection bitmap rather than a compaction.
 */
@CompileStatic
class ComputeOperator implements Operator {
    private final Operator child
    private final Expr filter
    private final Map<String, Expr> computed = [:]
    private final Map<String, String> passthrough = [:]   // output name -> input name
    private final Backend backend
    private final BufferAllocator allocator
    private final Map<String, Field> outFields = [:]
    private final Stats stats
    final GeneratedKernel kernel

    private DeviceBatch out
    private DeviceBatch boundTo
    private Backend.BoundKernel bound
    private IntArray meta

    ComputeOperator(Operator child, Expr filter, Map<String, Expr> projections, Backend backend, BufferAllocator allocator) {
        this.child = child
        this.filter = filter
        this.backend = backend
        this.allocator = allocator
        def inFields = child.outputFields
        def projs = projections ?: inFields.keySet().collectEntries { [it, new Col(it)] } as Map<String, Expr>
        projs.each { String name, Expr e ->
            if (e instanceof Col && ((Col) e).name == name && inFields.containsKey(name)) {
                passthrough[name] = ((Col) e).name
                def f = inFields[((Col) e).name]
                outFields[name] = new Field(name, f.fieldType, f.children)
            } else {
                computed[name] = e
                outFields[name] = null   // typed once the kernel is generated
            }
        }
        kernel = (computed || filter) ? KernelGenerator.generate(inFields, filter, computed) : null
        computed.keySet().each { String name ->
            def type = kernel.outputTypes[name]
            outFields[name] = type == 'bool' ? DeviceColumn.int32(name) : DeviceColumn.ofKernelType(name, type)
        }
        def what = [filter ? "filter $filter" : null, computed ? "compute ${computed.keySet()}" : null].findAll().join(', ')
        stats = new Stats("FilterProject[${what ?: 'passthrough'}]")
    }

    Map<String, Field> getOutputFields() { outFields }

    Stats getStats() { stats }

    List<Operator> getChildren() { [child] }

    DeviceBatch next() {
        def in = child.next()
        if (in == null) return null
        long start = System.nanoTime()
        try {
            if (in !== boundTo) bind(in)
            if (bound != null) {
                meta.set(0, in.rowCount)
                bound.run()
                stats.detail = "on ${bound.ranOn}"
            }
            out.rowCount = in.rowCount
            if (filter == null) out.selection = in.selection
            else if (in.selection != null) andInto(out.selection, in.selection, in.rowCount)
            stats.batches++
            stats.rowsOut += out.selectedCount()
            return out
        } finally {
            stats.nanos += System.nanoTime() - start
        }
    }

    /** (Re)bind output buffers and the kernel to this input batch; normally happens once. */
    private void bind(DeviceBatch in) {
        bound?.close()
        if (out != null) {
            if (filter == null) out.selection = null   // the child's, not ours
            out.close()
        }
        out = new DeviceBatch(in.capacity)
        passthrough.each { String o, String i ->
            def dc = in.device(i)
            if (dc != null) out.addDevice(dc, false) else out.addVector(in.vector(i), false)
        }
        computed.keySet().each { String name -> out.addDevice(new DeviceColumn(allocator, outFields[name], in.capacity)) }
        if (filter != null) out.selection = new DeviceBatch.Bitmap(allocator, in.capacity)
        if (kernel != null) {
            meta = new IntArray(1)
            Object[] args = kernel.params.collect { GeneratedKernel.Param p -> argFor(p, in) } as Object[]
            bound = backend.bind(kernel, KernelCompiler.compile(kernel), args, in.capacity)
        }
        boundTo = in
    }

    private Object argFor(GeneratedKernel.Param p, DeviceBatch in) {
        switch (p.role) {
            case GeneratedKernel.Role.IN_VALUES: return device(in, p.column).values
            case GeneratedKernel.Role.IN_VALIDITY: return device(in, p.column).validity
            case GeneratedKernel.Role.OUT_VALUES: return out.device(p.column).values
            case GeneratedKernel.Role.OUT_VALIDITY: return out.device(p.column).validity
            case GeneratedKernel.Role.MASK: return out.selection.bytes
            case GeneratedKernel.Role.META: return meta
            case GeneratedKernel.Role.CONSTANT: return p.constant
        }
        throw new IllegalStateException("$p")
    }

    private static DeviceColumn device(DeviceBatch in, String name) {
        def dc = in.device(name)
        if (dc == null) throw new UnsupportedOperationException("Column '$name' is not in device memory")
        dc
    }

    private static void andInto(DeviceBatch.Bitmap target, DeviceBatch.Bitmap other, int rows) {
        int bytes = (rows + 7) >> 3
        for (int b = 0; b < bytes; b++) {
            long off = DeviceColumn.HEADER + b
            target.buf.setByte(off, target.buf.getByte(off) & other.buf.getByte(off))
        }
    }

    void close() {
        bound?.close()
        if (out != null) {
            if (out.selection != null && filter == null) out.selection = null   // the child's, not ours
            out.close()
        }
        child.close()
    }
}
