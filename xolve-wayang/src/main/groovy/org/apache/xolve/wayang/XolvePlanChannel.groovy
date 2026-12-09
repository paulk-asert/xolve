package org.apache.xolve.wayang

import groovy.transform.CompileStatic
import org.apache.wayang.core.optimizer.OptimizationContext
import org.apache.wayang.core.plan.executionplan.Channel
import org.apache.wayang.core.plan.wayangplan.OutputSlot
import org.apache.wayang.core.platform.AbstractChannelInstance
import org.apache.wayang.core.platform.ChannelDescriptor
import org.apache.wayang.core.platform.ChannelInstance
import org.apache.wayang.core.platform.Executor

/**
 * Between Xolve operators of one stage flows a plan, not data (as SQL flows between JDBC
 * operators). Not reusable and no breakpoint, so Wayang keeps a Xolve chain in one stage.
 */
@CompileStatic
class XolvePlanChannel extends Channel {
    static final ChannelDescriptor DESCRIPTOR = new ChannelDescriptor(XolvePlanChannel, false, false)

    XolvePlanChannel(ChannelDescriptor descriptor, OutputSlot<?> outputSlot) { super(descriptor, outputSlot) }

    private XolvePlanChannel(XolvePlanChannel parent) { super(parent) }

    XolvePlanChannel copy() { new XolvePlanChannel(this) }

    Instance createInstance(Executor executor, OptimizationContext.OperatorContext producer, int outputIndex) {
        new Instance(executor, producer, outputIndex)
    }

    class Instance extends AbstractChannelInstance {
        XolveStage stage

        Instance(Executor executor, OptimizationContext.OperatorContext producer, int outputIndex) {
            super(executor, producer, outputIndex)
        }

        XolvePlanChannel getChannel() { XolvePlanChannel.this }

        protected void doDispose() {}
    }
}
