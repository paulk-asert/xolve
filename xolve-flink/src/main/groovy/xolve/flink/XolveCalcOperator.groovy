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
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.types.pojo.Field
import org.apache.flink.streaming.api.operators.AbstractStreamOperator
import org.apache.flink.streaming.api.operators.BoundedOneInput
import org.apache.flink.streaming.api.operators.OneInputStreamOperator
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord
import org.apache.flink.table.data.GenericRowData
import org.apache.flink.table.data.RowData
import xolve.exec.TornadoBackend
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import xolve.ops.ComputeOperator
import xolve.ops.Operator

import java.util.concurrent.atomic.AtomicLong

/**
 * The Flink operator for an accepted Calc. Rows are written straight into the device-visible
 * Arrow columns (one copy, from Flink's row format; the copy a columnar Flink source would not need
 * once it hands over Arrow buffers), the fused kernel runs once per batch, and only selected rows are
 * emitted. Columns passed through unchanged never go near the device.
 * <p>
 * Bounded (batch) input only, like flink-jitsql: output is held back until a batch is full.
 */
@CompileStatic
class XolveCalcOperator extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<RowData, RowData>, BoundedOneInput {
    static final AtomicLong rowsIn = new AtomicLong(), rowsOut = new AtomicLong(), batches = new AtomicLong()
    /** time in the kernel (incl. transfers) and in building output rows; staging is the rest of the operator */
    static final AtomicLong kernelNanos = new AtomicLong(), emitNanos = new AtomicLong()
    static volatile String lastRanOn = ''

    private final FlinkIrTranslator.Translation t
    private final int capacity
    /** 'gpu' (TornadoVM) or 'cpu' (Xolve's CPU backend) */
    private final String backendName

    private transient RootAllocator allocator
    private transient DeviceBatch batch
    private transient ComputeOperator compute
    private transient OneShot source
    private transient List<Integer> deviceIndexes
    private transient List<String> deviceTypes
    private transient List<DeviceColumn> deviceColumns
    private transient List<Integer> passIndexes
    private transient List<RowData.FieldGetter> passGetters
    private transient Object[][] passValues
    private transient int n

    XolveCalcOperator(FlinkIrTranslator.Translation t, int maxBatchSize, String backendName = 'gpu') {
        this.t = t
        this.backendName = backendName
        int cap = Math.min(Math.max(maxBatchSize, 1024), 64 * 1024)
        this.capacity = cap - cap % 8
    }

    void open() throws Exception {
        super.open()
        allocator = new RootAllocator()
        batch = new DeviceBatch(capacity)
        deviceIndexes = []
        deviceTypes = []
        deviceColumns = []
        t.deviceSchema().each { String name, Field f ->
            int idx = name.substring(1) as int
            deviceIndexes << idx
            deviceTypes << t.deviceInputs[idx]
            deviceColumns << batch.addDevice(new DeviceColumn(allocator, f, capacity))
        }
        passIndexes = t.passthrough.findAll { it >= 0 }.unique()
        passGetters = passIndexes.collect { RowData.createFieldGetter(t.inputType.getTypeAt(it), it) }
        passValues = new Object[capacity][passIndexes.size()]
        source = new OneShot(batch, t.deviceSchema())
        xolve.exec.Backend backend
        if (backendName == 'cpu') {
            backend = new xolve.exec.CpuBackend()
        } else {
            def tornado = new TornadoBackend()
            tornado.minCostForGpu = 0   // Flink already weighed the cost when it chose this provider
            backend = tornado
        }
        compute = new ComputeOperator(source, t.filter, t.computed ?: null, backend, allocator)
    }

    void processElement(StreamRecord<RowData> element) throws Exception {
        RowData row = element.value
        for (int k = 0; k < deviceIndexes.size(); k++) {
            int idx = deviceIndexes[k]
            DeviceColumn col = deviceColumns[k]
            if (row.isNullAt(idx)) { col.setNull(n); continue }
            switch (deviceTypes[k]) {
                case 'float': col.setFloat(n, row.getFloat(idx)); break
                case 'double': col.setDouble(n, row.getDouble(idx)); break
                default: col.setInt(n, row.getInt(idx))
            }
        }
        Object[] pass = passValues[n]
        for (int k = 0; k < passGetters.size(); k++) pass[k] = passGetters[k].getFieldOrNull(row)
        rowsIn.incrementAndGet()
        if (++n == capacity) flush()
    }

    void endInput() throws Exception {
        if (n > 0) flush()
    }

    private void flush() {
        batch.rowCount = n
        source.armed = true
        long t0 = System.nanoTime()
        DeviceBatch out = compute.next()
        long t1 = System.nanoTime()
        kernelNanos.addAndGet(t1 - t0)
        lastRanOn = compute.stats.detail
        batches.incrementAndGet()
        int arity = t.passthrough.size()
        List<FieldVector> computedVecs = (0..<arity).collect { int j ->
            t.passthrough[j] >= 0 ? (FieldVector) null : out.vector("o$j".toString())
        }
        List<Integer> passSlot = t.passthrough.collect { int p -> p >= 0 ? passIndexes.indexOf(p) : -1 }
        for (int r = 0; r < n; r++) {
            if (!out.isSelected(r)) continue
            def row = new GenericRowData(arity)
            for (int j = 0; j < arity; j++) {
                int slot = passSlot[j]
                if (slot >= 0) { row.setField(j, passValues[r][slot]); continue }
                FieldVector v = computedVecs[j]
                if (v.isNull(r)) continue
                if (v instanceof Float4Vector) row.setField(j, ((Float4Vector) v).get(r))
                else if (v instanceof Float8Vector) row.setField(j, ((Float8Vector) v).get(r))
                else row.setField(j, ((IntVector) v).get(r) != 0)
            }
            output.collect(new StreamRecord<RowData>(row))
            rowsOut.incrementAndGet()
        }
        emitNanos.addAndGet(System.nanoTime() - t1)
        n = 0
    }

    void close() throws Exception {
        try {
            compute?.close()
            batch?.close()
            allocator?.close()
        } finally {
            super.close()
        }
    }

    /** feeds the operator's one batch to the compute operator, once per flush */
    @CompileStatic
    static class OneShot implements Operator {
        final DeviceBatch batch
        final Map<String, Field> outputFields
        final Stats stats = new Stats('FlinkRows')
        boolean armed

        OneShot(DeviceBatch batch, Map<String, Field> fields) {
            this.batch = batch
            this.outputFields = fields
        }

        DeviceBatch next() {
            if (!armed) return null
            armed = false
            batch
        }

        List<Operator> getChildren() { [] }

        void close() {}   // the batch belongs to the Flink operator
    }
}
