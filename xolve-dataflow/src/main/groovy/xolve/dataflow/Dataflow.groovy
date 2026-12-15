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
package xolve.dataflow

import groovy.concurrent.AsyncScope
import groovy.concurrent.Awaitable
import groovy.concurrent.DataflowVariable
import xolve.Query
import xolve.Result
import xolve.exec.Backend

import java.lang.reflect.Method
import java.lang.reflect.Modifier
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList

/**
 * A dataflow of named steps in one process: each says, by its parameters' names, which others it takes, as in Apache
 * Hamilton. Asked for some outputs, a run works out the steps they need and runs them, those that don't depend on each
 * other at the same time (Groovy 6's async tasks, one dataflow variable a step).
 * <pre>
 *   def flow = Dataflow.define {
 *       sales    { String dir -> Query.parquet(dir) }                 // dir is given to the run
 *       big      { Query sales -> sales.filter('price &gt; 20') }        // a plan: it goes on in the same kernel
 *       byRegion { Query big -> big.aggregate(['region'], sum('price', 'revenue')) }
 *       best     { Result byRegion -> byRegion.rows.max { it.revenue } }   // rows: the plan is run, once
 *   }
 *   flow.run('best', dir: 'data/sales').best
 * </pre>
 * A step's parameter types say what it takes of a step that gives a {@link Query}: a {@code Query} is the plan, which it
 * extends, so the two run fused, as one query; a {@code Result} (or a {@code List}, of its rows) is the plan run, once,
 * however many steps take it. An untyped parameter takes what the step gave. A plan asked for as an output is run.
 * <p>
 * Steps are closures (this DSL, or {@link #step}), or the public methods of an object ({@link #of}). Their parameter
 * names have to be in the class files, as Groovy's {@code parameters} option (javac's {@code -parameters}) keeps them;
 * otherwise a step says what it takes ({@code from:}).
 */
class Dataflow {
    /** a step: its name, the names of what it takes, how it runs */
    static class Step {
        String name
        List<String> inputs
        List<Class> types
        Closure body
        int retries
        String description

        String toString() { "$name(${inputs.join(', ')})" }
    }

    final Map<String, Step> steps = new LinkedHashMap<>()

    // ---- defining

    /** a dataflow from a DSL: each step is a call with its name, perhaps options, and a closure */
    static Dataflow define(@DelegatesTo(value = Builder, strategy = Closure.DELEGATE_FIRST) Closure spec) {
        def flow = new Dataflow()
        def b = new Builder(flow)
        spec.delegate = b
        spec.resolveStrategy = Closure.DELEGATE_FIRST
        spec.call()
        flow
    }

    /** the DSL: {@code name { a, b -> ... }}, or {@code name(retries: 2, from: ['a', 'b']) { x, y -> ... }} */
    static class Builder {
        private final Dataflow flow

        Builder(Dataflow flow) { this.flow = flow }

        def methodMissing(String name, Object args) {
            Object[] a = (Object[]) args
            if (a.length == 1 && a[0] instanceof Closure) return flow.step(name, (Closure) a[0])
            if (a.length == 2 && a[0] instanceof Map && a[1] instanceof Closure) return flow.step((Map) a[0], name, (Closure) a[1])
            throw new MissingMethodException(name, Builder, a)
        }
    }

    /** a step; options: {@code from} (the inputs, where the parameters' names aren't known), {@code retries}, {@code description} */
    Dataflow step(Map<String, Object> options = [:], String name, Closure body) {
        if (steps.containsKey(name)) throw new IllegalArgumentException("two steps are called $name")
        List<String> inputs = (List<String>) options.from ?: names(body, name)
        if (inputs.size() != body.maximumNumberOfParameters) {
            throw new IllegalArgumentException("$name: ${inputs.size()} input(s) named for ${body.maximumNumberOfParameters} parameter(s)")
        }
        steps[name] = new Step(name: name, inputs: inputs, types: body.parameterTypes.toList(), body: body,
                retries: (options.retries ?: 0) as int, description: (String) options.description)
        this
    }

    /** the closure's parameter names, as the class file has them */
    private static List<String> names(Closure body, String step) {
        if (body.maximumNumberOfParameters == 0) return []
        Method call = body.class.declaredMethods.find { it.name == 'doCall' && it.parameterCount == body.maximumNumberOfParameters }
        def names = call.parameters*.name
        if (!call.parameters.every { it.namePresent } || names == ['it']) {
            throw new IllegalArgumentException("$step: its parameters' names aren't known (compile with Groovy's parameters option, " +
                    "or say them: $step(from: ['a', 'b']) { a, b -> ... })")
        }
        names
    }

    /**
     * A dataflow of an object's public methods, each a step named as the method, as in Hamilton. (Methods of
     * {@code Object} and Groovy's own are left out, and so are getters and setters.)
     */
    static Dataflow of(Object steps) {
        def flow = new Dataflow()
        steps.class.methods.findAll { Method m ->
            Modifier.isPublic(m.modifiers) && !Modifier.isStatic(m.modifiers) && m.declaringClass == steps.class && !m.synthetic &&
                    !(m.name ==~ /(get|set|is)[A-Z].*|invokeMethod|getMetaClass|setMetaClass|getProperty|setProperty/)
        }.sort { it.name }.each { Method m ->
            if (!m.parameters.every { it.namePresent }) {
                throw new IllegalArgumentException("${m.name}: its parameters' names aren't known (compile with javac's -parameters, or Groovy's parameters option)")
            }
            def call = { Object[] args -> m.invoke(steps, args) }
            flow.steps[m.name] = new Step(name: m.name, inputs: m.parameters*.name, types: m.parameterTypes.toList(), body: call)
        }
        flow
    }

    // ---- what a run needs

    /** the steps the outputs need, each after those it takes, and the inputs a run has to give */
    Map<String, Object> plan(Collection<String> outputs, Collection<String> given = []) {
        List<String> order = []
        Set<String> inputs = new LinkedHashSet<>(), visiting = new HashSet<>()
        Closure visit
        visit = { String name, List<String> path ->
            if (name in order || name in inputs) return
            if (!steps.containsKey(name)) {
                if (path.isEmpty()) throw new IllegalArgumentException("no step $name; there are ${steps.keySet().join(', ')}")
                inputs << name
                return
            }
            if (!visiting.add(name)) throw new IllegalArgumentException("a cycle: ${(path + [name]).join(' -> ')}")
            steps[name].inputs.each { visit(it, path + [name]) }
            visiting.remove(name)
            order << name
        }
        outputs.each { visit(it, []) }
        def missing = inputs - given
        [order: order, inputs: inputs.toList(), missing: missing.toList()]
    }

    // ---- running

    /** a step's start and end, the thread it ran on, and what came of it (Burr tracks a state machine's this way) */
    static class Event {
        String step
        long startNanos, endNanos
        String thread
        int attempts
        String outcome

        long getMillis() { (endNanos - startNanos).intdiv(1_000_000L) }

        String toString() { "$step: $outcome in $millis ms, ${attempts > 1 ? "$attempts attempts, " : ''}on $thread" }
    }

    /** what a run made: its outputs by name ({@code run.best}), and its events */
    static class Run {
        final Map<String, Object> outputs = new LinkedHashMap<>()
        final List<Event> events = new CopyOnWriteArrayList<>()
        /** how each step was taken: fused into another's plan, run once for its rows, or as it is */
        final Map<String, List<String>> taken = new ConcurrentHashMap<>()
        long nanos

        def propertyMissing(String name) {
            if (!outputs.containsKey(name)) throw new MissingPropertyException(name, Run)
            outputs[name]
        }

        String toString() { outputs.toString() }
    }

    /** runs what {@code outputs} need: {@code flow.run('best', dir: 'data/sales')} */
    Run run(Map<String, Object> inputs = [:], String... outputs) { run(inputs, outputs.toList()) }

    Run run(Map<String, Object> inputs, List<String> outputs, Backend backend = Query.backend('auto')) {
        def planned = plan(outputs, inputs.keySet())
        if (planned.missing) throw new IllegalArgumentException("the run needs ${planned.missing.join(', ')} as input(s)")
        def run = new Run()
        long start = System.nanoTime()
        Map<String, DataflowVariable> values = [:]
        // a plan's rows, run once however many steps ask for them
        Map<String, Awaitable<Result>> rows = new ConcurrentHashMap<>()
        planned.order.each { values[it] = new DataflowVariable() }
        AsyncScope.withScope { AsyncScope scope ->
            planned.order.each { String name ->
                def step = steps[name]
                scope.async {
                    try {
                        List<Object> args = step.inputs.withIndex().collect { String input, int i ->
                            if (!values.containsKey(input)) return inputs[input]
                            def value = valueOf(values[input])
                            take(value, step.types[i], input, name, rows, run, backend)
                        }
                        values[name].bind(attempt(step, args, run))
                    } catch (Throwable t) {
                        values[name].bindError(t)
                    }
                }
            }
            outputs.each { String name ->
                def value = valueOf(values[name])
                run.outputs[name] = value instanceof Query ? take(value, Result, name, '(output)', rows, run, backend) : value
            }
        }
        run.nanos = System.nanoTime() - start
        run
    }

    /** a step's value, once it has one; a step that failed fails what takes it, with the same error */
    private static Object valueOf(DataflowVariable variable) {
        try {
            return variable.get()
        } catch (java.util.concurrent.ExecutionException e) {
            throw e.cause
        }
    }

    /** what a step takes of another's value: a plan of its own to go on with, the plan's rows, or the value */
    private static Object take(Object value, Class type, String input, String step, Map<String, Awaitable<Result>> rows, Run run, Backend backend) {
        if (!(value instanceof Query)) return value
        if (Query.isAssignableFrom(type)) {
            run.taken.computeIfAbsent(input) { new CopyOnWriteArrayList<>() } << "fused into $step".toString()
            return ((Query) value).copy()           // each consumer goes on from the plan as it is, on its own
        }
        if (type == Object || Result.isAssignableFrom(type) || List.isAssignableFrom(type)) {
            if (type == Object && step != '(output)') {
                run.taken.computeIfAbsent(input) { new CopyOnWriteArrayList<>() } << "as a plan to $step".toString()
                return ((Query) value).copy()
            }
            boolean first = false
            def result = rows.computeIfAbsent(input) {
                first = true
                Awaitable.go {
                    // the plan run is an event of its own: where a dataflow of plans spends its time
                    def event = new Event(step: "$input (run)".toString(), startNanos: System.nanoTime(), thread: Thread.currentThread().toString(), attempts: 1)
                    try {
                        def r = ((Query) value).copy().execute(backend)
                        event.outcome = "${r.rows.size()} row(s)".toString()
                        return r
                    } catch (Throwable t) {
                        event.outcome = "failed: $t".toString()
                        throw t
                    } finally {
                        event.endNanos = System.nanoTime()
                        run.events << event
                    }
                }
            }
            if (first) run.taken.computeIfAbsent(input) { new CopyOnWriteArrayList<>() } << 'run for its rows'
            Result r = result.get()
            return List.isAssignableFrom(type) ? r.rows : r
        }
        throw new IllegalArgumentException("$step takes $input as ${type.simpleName}, and it gives a Query")
    }

    /** a step run, again if it fails and may be retried (as Airflow's tasks), with its event */
    private static Object attempt(Step step, List<Object> args, Run run) {
        def event = new Event(step: step.name, startNanos: System.nanoTime(), thread: Thread.currentThread().toString())
        Throwable last = null
        try {
            for (int a = 1; a <= step.retries + 1; a++) {
                event.attempts = a
                try {
                    def value = step.body.call(*args)
                    event.outcome = value instanceof Query ? 'a plan' : 'done'
                    return value
                } catch (Throwable t) {
                    last = t
                }
            }
            event.outcome = "failed: $last".toString()
            throw new DataflowException("step ${step.name} failed after ${event.attempts} attempt(s): ${last.message}", last)
        } finally {
            event.endNanos = System.nanoTime()
            run.events << event
        }
    }

    // ---- showing it

    /** the steps the outputs need, and what each takes */
    String explain(String... outputs) {
        def planned = plan(outputs.toList())
        List<String> lines = []
        if (planned.inputs) lines << "inputs: ${planned.inputs.join(', ')}"
        planned.order.each { String name ->
            def s = steps[name]
            def takes = s.inputs.withIndex().collect { String in_, int i -> s.types[i] == Object ? in_ : "${s.types[i].simpleName} $in_".toString() }
            lines << "$name(${takes.join(', ')})${s.retries ? " retried ${s.retries} time(s)" : ''}${s.description ? ": $s.description" : ''}".toString()
        }
        lines.join('\n')
    }

    /** the graph the outputs need, as Mermaid: a plan's edge to a step that goes on with it is thick (fused) */
    String mermaid(String... outputs) {
        def planned = plan(outputs.toList())
        List<String> lines = ['flowchart LR']
        planned.inputs.each { lines << "  $it([$it])".toString() }
        planned.order.each { String name ->
            def s = steps[name]
            lines << "  $name[$name]".toString()
            s.inputs.eachWithIndex { String in_, int i -> lines << "  $in_ ${Query.isAssignableFrom(s.types[i]) ? '==>' : '-->'} $name".toString() }
        }
        lines.join('\n')
    }

    /** a step that failed, after its retries */
    static class DataflowException extends RuntimeException {
        DataflowException(String message, Throwable cause) { super(message, cause) }
    }
}
