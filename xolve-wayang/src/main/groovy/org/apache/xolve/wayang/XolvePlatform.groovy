package org.apache.xolve.wayang

import groovy.transform.CompileStatic
import org.apache.wayang.core.api.Configuration
import org.apache.wayang.core.optimizer.costs.LoadProfileToTimeConverter
import org.apache.wayang.core.optimizer.costs.LoadToTimeConverter
import org.apache.wayang.core.optimizer.costs.TimeToCostConverter
import org.apache.wayang.core.platform.Executor
import org.apache.wayang.core.platform.Platform
import org.apache.wayang.core.util.ReflectionUtils

/**
 * Xolve as a Wayang platform. Its costs (wayang-xolve-defaults.properties) are what Wayang's
 * optimizer weighs against Java streams, Spark and the rest when it places each operator.
 */
@CompileStatic
class XolvePlatform extends Platform {
    static final XolvePlatform INSTANCE = new XolvePlatform()

    private XolvePlatform() { super('Xolve', 'xolve') }

    protected void configureDefaults(Configuration configuration) {
        configuration.load(ReflectionUtils.loadResource('wayang-xolve-defaults.properties'))
    }

    Executor.Factory getExecutorFactory() {
        { job -> new XolveExecutor(this, job) } as Executor.Factory
    }

    LoadProfileToTimeConverter createLoadProfileToTimeConverter(Configuration configuration) {
        int mhz = (int) configuration.getLongProperty('wayang.xolve.cpu.mhz')
        int cores = (int) configuration.getLongProperty('wayang.xolve.cores')
        LoadProfileToTimeConverter.createDefault(
                LoadToTimeConverter.createLinearCoverter(1 / (cores * mhz * 1000d)),
                LoadToTimeConverter.createLinearCoverter(0),
                LoadToTimeConverter.createLinearCoverter(0),
                { cpu, disk, network -> cpu.plus(disk).plus(network) } as LoadProfileToTimeConverter.ResourceTimeEstimateAggregator)
    }

    TimeToCostConverter createTimeToCostConverter(Configuration configuration) {
        new TimeToCostConverter(configuration.getDoubleProperty('wayang.xolve.costs.fix'),
                configuration.getDoubleProperty('wayang.xolve.costs.per-ms'))
    }
}
