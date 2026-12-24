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
package xolve.jitsql;

import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

/** Keeps memory of the GPU until it is closed: Java, as TornadoVM compiles its kernel from the bytecode. */
class DeviceHolder implements AutoCloseable {
    private final TornadoExecutionPlan plan;

    DeviceHolder(long bytes) {
        int n = Math.toIntExact(bytes / 2 / Integer.BYTES / 256 * 256);
        IntArray a = new IntArray(n), b = new IntArray(n);
        TaskGraph graph = new TaskGraph("holder").transferToDevice(DataTransferMode.FIRST_EXECUTION, a)
                .task("twice", DeviceHolder::twice, new KernelContext(), a, b).transferToHost(DataTransferMode.EVERY_EXECUTION, b);
        WorkerGrid1D grid = new WorkerGrid1D(n);
        grid.setLocalWork(256, 1, 1);
        plan = new TornadoExecutionPlan(graph.snapshot()).withGridScheduler(new GridScheduler("holder.twice", grid));
        plan.execute();
    }

    public static void twice(KernelContext context, IntArray a, IntArray b) {
        b.set(context.globalIdx, 2 * a.get(context.globalIdx));
    }

    @Override
    public void close() throws Exception {
        plan.freeDeviceMemory();
        plan.close();
    }
}
