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

import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.function.BiConsumer
import java.util.function.Function
import java.util.function.IntFunction

/**
 * A semantic step's model calls: the texts to ask about, in batches, up to {@code parallel} batches
 * in flight at once, within a budget of calls. The budget is exact however many are in flight: a
 * round starts only as many calls as the budget has left, and with texts still to ask and none left
 * the step stops with the given exception, before the call that would exceed it (as with one at a
 * time). Answers are recorded in the texts' order whatever order the calls finish in. A failed call
 * fails the step, after the round's other calls have finished.
 */
@CompileStatic
class ModelCalls<A> implements AutoCloseable {
    final String model
    final int parallel
    final int batch
    final int maxCalls
    /** model calls made so far */
    long calls
    private ExecutorService pool

    ModelCalls(String model, int parallel, int batch, int maxCalls) {
        this.model = model
        if (batch < 1) throw new IllegalArgumentException("batch: at least 1, not $batch")
        this.parallel = Math.max(1, parallel)
        this.batch = batch
        this.maxCalls = maxCalls
    }

    /**
     * Asks about {@code texts}: {@code call} answers a batch (one answer per text, in order),
     * {@code answer} records each text's answer, and {@code overBudget} makes the exception for when
     * the budget is spent with that many texts still to ask.
     */
    void ask(List<String> texts, Function<List<String>, List<A>> call, BiConsumer<String, A> answer,
             IntFunction<RuntimeException> overBudget) {
        List<List<String>> chunks = []
        for (int from = 0; from < texts.size(); from += batch) chunks << texts.subList(from, Math.min(texts.size(), from + batch))
        int next = 0
        while (next < chunks.size()) {
            long left = maxCalls - calls
            if (left <= 0) {
                int remaining = (int) chunks.subList(next, chunks.size()).sum(0) { List<String> c -> c.size() }
                throw overBudget.apply(remaining)
            }
            int round = (int) Math.min(Math.min((long) parallel, left), (long) (chunks.size() - next))
            List<List<String>> these = chunks.subList(next, next + round)
            List<List<A>> answers
            if (round == 1) {
                answers = [checked(model, call, these[0])]
            } else {
                if (pool == null) pool = Executors.newVirtualThreadPerTaskExecutor()
                List<Future<List<A>>> futures = these.collect { List<String> c -> pool.submit({ -> checked(model, call, c) } as java.util.concurrent.Callable<List<A>>) }
                answers = []
                Throwable failed = null
                for (Future<List<A>> f : futures) {
                    try {
                        answers << f.get()
                    } catch (ExecutionException e) {
                        if (failed == null) failed = e.cause
                    }
                }
                if (failed != null) {
                    calls += round
                    if (failed instanceof RuntimeException) throw (RuntimeException) failed
                    if (failed instanceof Error) throw (Error) failed
                    throw new RuntimeException(failed)
                }
            }
            calls += round
            for (int i = 0; i < round; i++) {
                List<String> c = these[i]
                List<A> a = answers[i]
                for (int j = 0; j < c.size(); j++) answer.accept(c[j], a[j])
            }
            next += round
        }
    }

    private static <A> List<A> checked(String model, Function<List<String>, List<A>> call, List<String> texts) {
        List<A> a = call.apply(texts)
        if (a == null || a.size() != texts.size()) {
            throw new IllegalStateException("$model answered ${a == null ? 0 : a.size()} of ${texts.size()} texts")
        }
        a
    }

    void close() {
        pool?.shutdownNow()
        pool = null
    }
}
