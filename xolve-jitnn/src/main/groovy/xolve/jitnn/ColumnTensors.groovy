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
package xolve.jitnn

import ai.beestream.jitnn.DType
import ai.beestream.jitnn.Shape
import ai.beestream.jitnn.Tensor
import ai.beestream.jitnn.engine.Storage
import groovy.transform.CompileStatic
import xolve.memory.DeviceBatch
import xolve.memory.DeviceColumn
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray

import java.lang.reflect.Constructor

/**
 * Xolve columns as jitNN tensors, without copying.
 * <p>
 * A jitNN tensor's storage is a TornadoVM native array, and so is the data buffer of a Xolve
 * {@link DeviceColumn} (the same memory Arrow sees). So a column can become a tensor by reference:
 * {@code Storage.ofHost(column.values, F32, rows)}. jitNN's public factory,
 * {@code Tensor.of(FloatArray, dims)}, wants an array of just the tensor's size, and a column has room for
 * a full batch. Until there is one that takes the number of rows (the upstream ask), the private constructor
 * is reached by reflection, here and nowhere else.
 * <p>
 * Nulls: a tensor has no validity bitmap. Callers check for nulls and fall back to {@link #copied}.
 */
@CompileStatic
class ColumnTensors {
    private static final Constructor<Tensor> TENSOR = Tensor.getDeclaredConstructor(Shape, Storage).tap { it.accessible = true }

    /** a [rows] F32 tensor over the column's first {@code rows} values: no copy */
    static Tensor column(DeviceColumn col, int rows) {
        if (!col.float) throw new IllegalArgumentException("${col.name} is ${col.kernelType}, not float")
        TENSOR.newInstance(Shape.of(rows), Storage.ofHost((TornadoNativeArray) col.values, DType.F32, rows, false))
    }

    /** [rows, features]: the columns, wrapped, stacked by jitNN (on its device) */
    static Tensor features(DeviceBatch batch, List<String> columns) {
        int rows = batch.rowCount
        Tensor[] cols = columns.collect { column(batch.device(it), rows) } as Tensor[]
        Tensor.stack(1, cols)
    }

    /** the copying path, for batches with nulls: null becomes 0 (the caller nulls the output row) */
    static Tensor copied(DeviceBatch batch, List<String> columns) {
        int rows = batch.rowCount, d = columns.size()
        float[] data = new float[rows * d]
        columns.eachWithIndex { String c, int j ->
            def col = batch.device(c)
            for (int r = 0; r < rows; r++) data[r * d + j] = col.vector.isNull(r) ? 0f : col.floats.get(r)
        }
        Tensor.of(data, rows, d)
    }
}
