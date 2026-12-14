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
import org.apache.wayang.core.api.Configuration
import org.apache.wayang.core.api.spatial.SpatialGeometry
import org.apache.wayang.core.function.FunctionDescriptor
import org.apache.wayang.core.mapping.Mapping
import org.apache.wayang.core.optimizer.channels.ChannelConversion
import org.apache.wayang.core.platform.Platform
import org.apache.wayang.core.plugin.Plugin
import org.apache.wayang.java.platform.JavaPlatform
import org.apache.wayang.spatial.data.WayangGeometry
import xolve.expr.Shape

/**
 * Wayang's spatial filter on Xolve. A {@code SpatialFilterOperator}'s key is a Java lambda that
 * Xolve can't look into, so Xolve takes the operator when the key is {@link #point} (a point made
 * of two of the record's columns, which Xolve reads as columns) or carries SQL text
 * ({@code keyDescriptor.withSqlImplementation(table, 'ST_Point(x, y)')}), and the reference geometry
 * is one Xolve reads (POINT, POLYGON, MULTIPOLYGON). Xolve then gives JTS's answers, as Wayang's
 * Java platform does (§5y), and fuses the filter with the rest of the stage.
 * <pre>
 * def key = XolveSpatial.point(['id', 'x', 'y'], 'x', 'y')
 * new SpatialFilterOperator<Record>(SpatialPredicate.WITHIN, key, DataSetType.createDefault(Record), WayangGeometry.fromStringInput(wkt))
 * </pre>
 */
@CompileStatic
class XolveSpatial {
    /** a key function making a point of two numeric fields: runs on any platform, and Xolve reads it as columns */
    static PointKey point(List<String> columns, String x, String y) {
        int xi = columns.indexOf(x), yi = columns.indexOf(y)
        if (xi < 0 || yi < 0) throw new IllegalArgumentException("point: $x and $y must be among the columns $columns")
        new PointKey(x, y, xi, yi)
    }

    /**
     * Wayang's spatial operators on Java streams (JTS), the platform Xolve's answers are compared
     * with, without wayang-spatial's Spark and Postgres parts (whose classes its Spatial class loads).
     */
    static Plugin javaPlugin() {
        new Plugin() {
            Collection<Platform> getRequiredPlatforms() { [JavaPlatform.instance] as Collection<Platform> }

            Collection<Mapping> getMappings() {
                [new org.apache.wayang.spatial.mapping.java.SpatialFilterMapping(),
                 new org.apache.wayang.spatial.mapping.java.SpatialJoinMapping()] as Collection<Mapping>
            }

            Collection<ChannelConversion> getChannelConversions() { [] }

            void setProperties(Configuration configuration) { javaSpatialCosts(configuration) }
        }
    }

    /**
     * wayang-spatial configures no cost for its Java operators, so Wayang's optimizer falls back to
     * a generic estimate. This one is measured (a key building its point as WKT, then JTS's test):
     * about 2.7 µs a row warm, some 7,000 cycles at Wayang's default 2.7 GHz, so the choice between
     * Java's filter and Xolve's weighs what they really cost.
     */
    static final String JAVA_SPATIAL_FILTER_LOAD = '{"in":1, "out":1, "cpu":"${7000*in0 + 350000}", "ram":"100000", "p":0.9}'

    private static void javaSpatialCosts(Configuration configuration) {
        configuration.setProperty('wayang.java.spatialfilter.load', JAVA_SPATIAL_FILTER_LOAD)
        def parent = configuration.operatorLoadProfileEstimatorProvider
        configuration.operatorLoadProfileEstimatorProvider = new org.apache.wayang.core.api.configuration.FunctionalKeyValueProvider<
                org.apache.wayang.core.plan.wayangplan.ExecutionOperator, org.apache.wayang.core.optimizer.costs.LoadProfileEstimator>(parent,
                { Object op, Object requestee ->
                    op instanceof org.apache.wayang.spatial.operators.java.JavaSpatialFilterOperator
                            ? org.apache.wayang.core.optimizer.costs.LoadProfileEstimators.createFromSpecification('wayang.java.spatialfilter.load', configuration)
                            : null
                } as java.util.function.BiFunction)
    }

    @CompileStatic
    static class PointKey implements FunctionDescriptor.SerializableFunction<Record, SpatialGeometry> {
        final String x, y
        final int xIndex, yIndex

        PointKey(String x, String y, int xIndex, int yIndex) { this.x = x; this.y = y; this.xIndex = xIndex; this.yIndex = yIndex }

        /** a NULL coordinate is the empty point, which no predicate Wayang has holds for (Xolve: NULL, not selected) */
        SpatialGeometry apply(Record r) {
            def vx = r.getField(xIndex), vy = r.getField(yIndex)
            if (vx == null || vy == null) return WayangGeometry.fromStringInput('POINT EMPTY')
            WayangGeometry.fromStringInput("POINT (${((Number) vx).doubleValue()} ${((Number) vy).doubleValue()})".toString())
        }

        /** the same point as SQL, for Xolve's stage */
        String toSql() { "ST_Point(\"$x\", \"$y\")" }
    }

    /** the key as SQL text (a PointKey's columns, or the descriptor's own SQL), or null */
    static String keySql(org.apache.wayang.core.function.TransformationDescriptor key) {
        if (key == null) return null
        def fn = key.javaImplementation
        if (fn instanceof PointKey) return ((PointKey) fn).toSql()
        key.sqlImplementation?.field1 as String
    }

    /** the reference geometry, if Xolve reads it; else null */
    static Shape shape(SpatialGeometry reference) {
        if (reference == null) return null
        try {
            def s = Shape.parse(reference.toWKT())
            s
        } catch (Exception ignored) {
            null
        }
    }
}
