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
import org.apache.arrow.memory.AllocationListener
import org.apache.arrow.memory.AllocationOutcome
import org.apache.arrow.memory.AllocationReservation
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.OutOfMemoryException
import org.apache.arrow.vector.types.pojo.Field
import xolve.memory.DeviceBatch
import xolve.memory.MemoryBudget
import xolve.memory.MemoryBudgetExceeded

/**
 * One query's memory: a child allocator capped at the query's budget, and under it one allocator
 * per operator (so each operator's peak shows in the profile, and a refusal names the operator
 * that asked). What Arrow doesn't allocate, a join's build table, is charged to the same budget
 * as an estimate. {@link #wrap} gives the query's root operator back with the scope attached: it
 * closes the scope after the operators, and turns Arrow's out-of-memory into
 * {@link MemoryBudgetExceeded}.
 */
@CompileStatic
class QueryMemory implements AutoCloseable {
    final long budget
    final BufferAllocator scope
    private final List<BufferAllocator> children = []
    private final Map<String, String> operators = [:]     // allocator name -> operator, for messages
    private final Map<String, Long> tables = [:]           // join tables charged, by name
    private final List<AllocationReservation> reservations = []
    private volatile String failedIn
    private volatile long failedSize
    private boolean failed, closed

    QueryMemory(BufferAllocator parent, long budget) {
        this.budget = budget
        scope = parent.newChildAllocator('query', 0, budget)
    }

    /** an allocator for one operator; {@link #attach} it to the operator once that is built */
    BufferAllocator forOperator(String kind) {
        String name = "${kind}#${children.size()}".toString()
        def listener = new AllocationListener() {
            @Override
            boolean onFailedAllocation(long size, AllocationOutcome outcome) {
                failedIn = name
                failedSize = size
                false
            }
        }
        def a = scope.newChildAllocator(name, listener, 0, Long.MAX_VALUE)
        children << a
        a
    }

    /** the operator an allocator is for: its peak is in the operator's stats, its name in messages */
    void attach(BufferAllocator a, Operator op) {
        operators[a.name] = op.stats.name
        op.stats.memory = a
    }

    /** charges memory Arrow doesn't allocate (a join table) to the budget, or refuses it */
    void reserve(String what, long bytes) {
        def reservation = scope.newReservation()   // counted against the budget, nothing allocated
        if (!reservation.add(bytes)) {
            reservation.close()
            throw new MemoryBudgetExceeded("join: the build side $what takes about ${MemoryBudget.format(bytes)}, " +
                    "more than is left of the query's memory budget of ${MemoryBudget.format(budget)} " +
                    "(${MemoryBudget.format(scope.allocatedMemory)} in use). ${HINT}", budget, bytes, what)
        }
        reservations << reservation
        tables[what] = bytes
    }

    static final String HINT = 'Raise it with Query.memory(...) or -Dxolve.memory, or narrow the query.'

    /** Arrow's out-of-memory, anywhere in t's causes, as MemoryBudgetExceeded; anything else as it is */
    Throwable translate(Throwable t) {
        failed = true
        if (t instanceof MemoryBudgetExceeded) return t
        Throwable c = t
        while (c != null && !(c instanceof OutOfMemoryException)) c = c.cause
        if (c == null) return t
        String who = failedIn == null ? 'an operator' : (operators[failedIn] ?: failedIn)
        // what is held now (an allocator's peak would count the request that failed)
        List<String> held = children.findAll { it.allocatedMemory > 0 }.sort { -it.allocatedMemory }
                .collect { BufferAllocator a -> "${operators[a.name] ?: a.name} ${MemoryBudget.format(a.allocatedMemory)}".toString() }
        tables.each { String k, Long v -> held << "join table $k ${MemoryBudget.format(v)}".toString() }
        new MemoryBudgetExceeded("query memory budget of ${MemoryBudget.format(budget)} exceeded: $who asked for " +
                "${MemoryBudget.format(failedSize)} with ${MemoryBudget.format(scope.allocatedMemory)} in use" +
                "${held ? ' (' + held.join(', ') + ')' : ''}. ${HINT}",
                budget, failedSize, who, t)
    }

    /** the root operator, with this scope closed after it */
    Operator wrap(Operator root) { new Scoped(root, this) }

    void close() {
        if (closed) return
        closed = true
        List<Throwable> problems = []
        reservations.each { AllocationReservation r -> try { r.close() } catch (Throwable e) { problems << e } }
        children.reverseEach { BufferAllocator a -> try { a.close() } catch (Throwable e) { problems << e } }
        try { scope.close() } catch (Throwable e) { problems << e }
        // after a failure, buffers an operator was building may be left: the failure is what to report
        if (problems && !failed) throw problems[0]
    }

    /** the root operator, transparent (its stats and children are the root's), with the scope attached */
    @CompileStatic
    static class Scoped implements Operator {
        final Operator root
        final QueryMemory memory

        Scoped(Operator root, QueryMemory memory) { this.root = root; this.memory = memory }

        Map<String, Field> getOutputFields() { root.outputFields }

        Stats getStats() { root.stats }

        List<Operator> getChildren() { root.children }

        DeviceBatch next() {
            try {
                root.next()
            } catch (Throwable t) {
                throw memory.translate(t)
            }
        }

        void close() {
            try {
                root.close()
            } finally {
                memory.close()
            }
        }
    }
}
