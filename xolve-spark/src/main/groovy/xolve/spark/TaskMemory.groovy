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
package xolve.spark

import groovy.transform.CompileStatic
import org.apache.spark.memory.MemoryConsumer
import org.apache.spark.memory.MemoryMode
import org.apache.spark.memory.TaskMemoryManager

/**
 * What a Xolve node keeps on the heap, as a share of its task's execution memory, accounted for by
 * Spark. Used where a node keeps partial results ({@link SparkNearest}, {@link SparkPartialAgg}): when
 * Spark has no more to give, they go out and the node starts again. Two pages are held besides, and
 * given back before the first row goes out, for the sort or shuffle that receives it.
 */
@CompileStatic
class TaskMemory extends MemoryConsumer {
    private static final long STEP = 1L << 20
    private final long reserve
    private long held, used

    TaskMemory(TaskMemoryManager m) { super(m, MemoryMode.ON_HEAP); reserve = 2 * m.pageSizeBytes() }

    /** false when Spark has no more to give and what is kept should go out */
    boolean use(long bytes) {
        used += bytes
        long needed = used + reserve
        if (needed <= held) return true
        held += acquireMemory(Math.max(needed - held, STEP))
        needed <= held || used <= held && used < STEP
    }

    /** so much is on its way out, and the reserve with the first of it */
    void release(long bytes) {
        used = Math.max(0L, used - bytes)
        if (held > used) { freeMemory(held - used); held = used }
    }

    /** nothing to give another operator at once: what is kept goes as it is put out */
    long spill(long size, MemoryConsumer trigger) { 0L }
}
