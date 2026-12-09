package org.apache.xolve.wayang

import groovy.transform.CompileStatic
import org.apache.wayang.core.api.Job
import org.apache.wayang.core.optimizer.OptimizationContext
import org.apache.wayang.core.plan.executionplan.ExecutionStage
import org.apache.wayang.core.plan.executionplan.ExecutionTask
import org.apache.wayang.core.platform.ExecutionState
import org.apache.wayang.core.platform.ExecutorTemplate
import org.apache.wayang.core.platform.Platform

/**
 * Runs nothing itself: walks a Xolve stage from its Parquet source down the chain, letting each
 * operator add to one {@link XolveStage}, and hands that plan on through the stage's outbound
 * channel. The conversion to Java streams ({@link XolveToStreamOperator}) executes it, fused.
 */
@CompileStatic
class XolveExecutor extends ExecutorTemplate {
    static final List<XolveStage> planned = Collections.synchronizedList([])
    private final XolvePlatform platform

    XolveExecutor(XolvePlatform platform, Job job) {
        super(job.crossPlatformExecutor)
        this.platform = platform
    }

    void execute(ExecutionStage stage, OptimizationContext context, ExecutionState state) {
        def starts = stage.startTasks
        if (starts.size() != 1) throw new IllegalStateException("a Xolve stage starts at one Parquet source, not $starts")
        ExecutionTask task = starts.first()
        def plan = new XolveStage()
        XolvePlanChannel.Instance tip = null
        while (task != null) {
            ((XolveExecutionOperator) task.operator).contribute(plan)
            def channel = (XolvePlanChannel) task.getOutputChannel(0)
            def instance = channel.createInstance(this, context.getOperatorContext(task.operator), 0)
            if (tip != null) instance.lineage.addPredecessor(tip.lineage)
            tip = instance
            task = next(task, stage)
        }
        tip.stage = plan
        planned << plan
        state.register(tip)
    }

    /** the only consumer of a task's output, if it is a Xolve operator in the same stage */
    private static ExecutionTask next(ExecutionTask task, ExecutionStage stage) {
        if (task.numOuputChannels != 1) return null
        def consumers = task.getOutputChannel(0)?.consumers
        if (consumers == null || consumers.size() != 1) return null
        def consumer = consumers.first()
        consumer.stage == stage && consumer.operator instanceof XolveExecutionOperator ? consumer : null
    }

    Platform getPlatform() { platform }
}
