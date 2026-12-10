package org.apache.xolve.ops

import groovy.transform.CompileStatic
import org.apache.arrow.vector.types.pojo.Field
import org.apache.xolve.memory.DeviceBatch

/**
 * A pull-based physical operator, Velox-style: batches in, batches out.
 * <p>
 * The batch returned by {@link #next} is owned by the operator and is only valid until the next
 * call; producers refill the same batch, which keeps TornadoVM plans bound to stable buffers.
 */
@CompileStatic
interface Operator extends AutoCloseable {
    /** output columns by name, known before the first batch (kernels are generated from it) */
    Map<String, Field> getOutputFields()

    /** the next batch, or null when the input is exhausted */
    DeviceBatch next()

    Stats getStats()

    List<Operator> getChildren()

    void close()

    @CompileStatic
    static class Stats {
        final String name
        long batches, rowsOut, nanos
        String detail = ''
        /** the operator's allocator, when it runs in a query's memory scope: its peak shows here */
        org.apache.arrow.memory.BufferAllocator memory

        Stats(String name) { this.name = name }

        String toString() {
            String peak = memory == null ? '' : '  peak ' + org.apache.xolve.memory.MemoryBudget.format(memory.peakMemoryAllocation)
            String.format('%-34s %6d batches %,12d rows %9.1f ms%s  %s', name, batches, rowsOut, nanos / 1e6d, peak, detail)
        }
    }
}
