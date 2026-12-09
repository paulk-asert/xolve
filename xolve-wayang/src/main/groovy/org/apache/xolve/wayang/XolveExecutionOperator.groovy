package org.apache.xolve.wayang

import groovy.transform.CompileStatic
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator
import org.apache.wayang.core.platform.ChannelDescriptor

/** An operator on the Xolve platform: it adds its part to the stage's plan. */
@CompileStatic
trait XolveExecutionOperator implements ExecutionOperator {
    abstract void contribute(XolveStage stage)

    XolvePlatform getPlatform() { XolvePlatform.INSTANCE }

    List<ChannelDescriptor> getSupportedInputChannels(int index) { [XolvePlanChannel.DESCRIPTOR] }

    List<ChannelDescriptor> getSupportedOutputChannels(int index) { [XolvePlanChannel.DESCRIPTOR] }
}
