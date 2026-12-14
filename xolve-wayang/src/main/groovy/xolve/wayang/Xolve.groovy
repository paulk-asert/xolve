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
import org.apache.wayang.core.api.Configuration
import org.apache.wayang.core.mapping.Mapping
import org.apache.wayang.core.optimizer.channels.ChannelConversion
import org.apache.wayang.core.optimizer.channels.DefaultChannelConversion
import org.apache.wayang.core.platform.Platform
import org.apache.wayang.core.plugin.Plugin
import org.apache.wayang.java.channels.StreamChannel
import org.apache.wayang.java.platform.JavaPlatform

/**
 * Register with {@code new WayangContext().withPlugin(Java.basicPlugin()).withPlugin(Xolve.plugin())}.
 * Xolve needs the Java platform: its results leave as Java streams.
 */
@CompileStatic
class Xolve {
    static final ChannelConversion TO_STREAM = new DefaultChannelConversion(
            XolvePlanChannel.DESCRIPTOR, StreamChannel.DESCRIPTOR, { -> new XolveToStreamOperator() })

    static Plugin plugin() {
        new Plugin() {
            Collection<Platform> getRequiredPlatforms() { [XolvePlatform.INSTANCE, JavaPlatform.instance] as Collection<Platform> }

            Collection<Mapping> getMappings() { XolveMappings.ALL }

            Collection<ChannelConversion> getChannelConversions() { [TO_STREAM] }

            void setProperties(Configuration configuration) {}
        }
    }

    static XolvePlatform platform() { XolvePlatform.INSTANCE }
}
