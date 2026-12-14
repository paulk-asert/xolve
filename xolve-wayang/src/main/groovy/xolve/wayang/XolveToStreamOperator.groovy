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
import org.apache.wayang.basic.data.Record
import org.apache.wayang.core.optimizer.OptimizationContext
import org.apache.wayang.core.optimizer.costs.LoadProfileEstimators
import org.apache.wayang.core.plan.wayangplan.UnaryToUnaryOperator
import org.apache.wayang.core.platform.ChannelDescriptor
import org.apache.wayang.core.platform.ChannelInstance
import org.apache.wayang.core.platform.lineage.ExecutionLineageNode
import org.apache.wayang.core.types.DataSetType
import org.apache.wayang.core.util.Tuple
import org.apache.wayang.java.channels.StreamChannel
import org.apache.wayang.java.execution.JavaExecutor
import org.apache.wayang.java.operators.JavaExecutionOperator
import xolve.Query
import xolve.sql.XolveSql

import java.util.function.Consumer

/**
 * The boundary: on Wayang's Java platform, runs a Xolve stage's plan as one fused Query and streams
 * its rows on as Records. After a GROUP BY that is a handful of rows, otherwise every selected row
 * is converted, which is where columnar execution meets Wayang's row-at-a-time data quanta.
 */
@CompileStatic
class XolveToStreamOperator extends UnaryToUnaryOperator<Record, Record> implements JavaExecutionOperator {
    /** the plan, profile and run time of the last stage run, for demos */
    static volatile XolveSql.Plan lastPlan
    static volatile List<String> lastProfile
    static volatile long lastRunNanos

    XolveToStreamOperator() { super(DataSetType.createDefault(Record), DataSetType.createDefault(Record), false) }

    protected XolveToStreamOperator(XolveToStreamOperator that) { super(that) }

    Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
            ChannelInstance[] inputs, ChannelInstance[] outputs, JavaExecutor executor, OptimizationContext.OperatorContext context) {
        def input = (XolvePlanChannel.Instance) inputs[0]
        def output = (StreamChannel.Instance) outputs[0]
        XolveStage stage = input.stage
        def backend = executor.configuration.getStringProperty('wayang.xolve.backend', 'auto')
        output.accept(records(stage, backend).stream())

        def node = new ExecutionLineageNode(context)
        node.add(LoadProfileEstimators.createFromSpecification('wayang.xolve.tostream.load', executor.configuration))
        node.addPredecessor(input.lineage)
        output.lineage.addPredecessor(node)
        node.collectAndMark()
    }

    /** the stage as one SQL statement, planned by Xolve's Calcite front end and run fused */
    static List<Record> records(XolveStage stage, String backend) {
        List<Record> out = []
        def plan = stage.plan()
        lastPlan = plan
        long start = System.nanoTime()
        lastProfile = XolveSql.run(plan, Query.backend(backend), { Object[] row -> out << new Record(row) } as Consumer<Object[]>)
        lastRunNanos = System.nanoTime() - start
        out
    }

    List<ChannelDescriptor> getSupportedInputChannels(int index) { [XolvePlanChannel.DESCRIPTOR] }

    List<ChannelDescriptor> getSupportedOutputChannels(int index) { [StreamChannel.DESCRIPTOR] }

    Collection<String> getLoadProfileEstimatorConfigurationKeys() { ['wayang.xolve.tostream.load'] }

    boolean containsAction() { false }
}
