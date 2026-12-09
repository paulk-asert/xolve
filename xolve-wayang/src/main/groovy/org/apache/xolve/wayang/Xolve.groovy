package org.apache.xolve.wayang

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
