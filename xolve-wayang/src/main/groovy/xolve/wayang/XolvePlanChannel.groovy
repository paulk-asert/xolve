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
package xolve.wayang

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
