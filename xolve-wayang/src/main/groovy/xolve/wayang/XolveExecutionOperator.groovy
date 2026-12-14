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
