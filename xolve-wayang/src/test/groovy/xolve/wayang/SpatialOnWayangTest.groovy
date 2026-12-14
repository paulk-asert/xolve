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

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import org.apache.wayang.basic.data.Record
import org.apache.wayang.basic.operators.LocalCallbackSink
import org.apache.wayang.basic.operators.ParquetSource
import org.apache.wayang.basic.operators.SpatialFilterOperator
import org.apache.wayang.core.api.WayangContext
import org.apache.wayang.core.api.spatial.SpatialPredicate
import org.apache.wayang.core.function.FunctionDescriptor
import org.apache.wayang.core.plan.wayangplan.WayangPlan
import org.apache.wayang.core.types.DataSetType
import org.apache.wayang.java.Java
import org.apache.wayang.spatial.data.WayangGeometry
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/**
 * Wayang's SpatialFilterOperator, planned and run with Wayang's Java platform alone (JTS, through
 * wayang-spatial) and with Xolve offered too: for every predicate Wayang has and shapes with holes,
 * several polygons and a point, Wayang places the filter on Xolve and the rows selected are the same.
 */
class SpatialOnWayangTest {
    @TempDir
    static Path dir
    static String file
    static final List<String> COLUMNS = ['id', 'x', 'y']

    static final Map<String, String> SHAPES = [
        holed: 'POLYGON ((0 0, 10 0, 10 10, 5 6, 0 10, 0 0), (2 2, 4 2, 4 4, 2 4, 2 2))',
        multi: 'MULTIPOLYGON (((0 0, 3 0, 3 3, 0 3, 0 0)), ((5 5, 9 5, 7 9, 5 5), (6 6, 8 6, 7 7.5, 6 6)))',
        triangle: 'POLYGON ((1 1, 9 2.5, 3.25 8.75, 1 1))',
        point: 'POINT (4 2)',
    ]

    @BeforeAll
    static void data() {
        def path = dir.resolve('points.parquet')
        def type = MessageTypeParser.parseMessageType('message points { required int32 id; optional double x; optional double y; }')
        def factory = new SimpleGroupFactory(type)
        def writer = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration()).withType(type).build()
        def rnd = new Random(3)
        int id = 0
        def add = { Double x, Double y ->
            def g = factory.newGroup().append('id', id++)
            if (x != null) g.append('x', (double) x)
            if (y != null) g.append('y', (double) y)
            writer.write(g)
        }
        // quarter units: vertices and edges exactly, and random points
        for (double x = -1; x <= 11; x += 0.25) for (double y = -1; y <= 11; y += 0.25) add(x, y)
        // enough rows that Xolve is the cheaper platform (its Parquet source has a fixed cost; JTS ~7,000 cycles a row)
        40_000.times { add(rnd.nextDouble() * 12 - 1, rnd.nextDouble() * 12 - 1) }
        add(null, 1d)
        writer.close()
        file = path.toUri().toString()
    }

    static WayangPlan plan(SpatialPredicate predicate, Object key, String wkt, Collection<Record> sink) {
        def source = ParquetSource.create(file, COLUMNS as String[])
        def filter = new SpatialFilterOperator<Record>(predicate, (FunctionDescriptor.SerializableFunction) key,
                DataSetType.createDefault(Record), WayangGeometry.fromStringInput(wkt))
        def out = LocalCallbackSink.createCollectingSink(sink, Record)
        source.connectTo(0, filter, 0)
        filter.connectTo(0, out, 0)
        new WayangPlan(out)
    }

    static WayangContext context(boolean engine) {
        def ctx = new WayangContext().withPlugin(Java.basicPlugin()).withPlugin(XolveSpatial.javaPlugin())
        engine ? ctx.withPlugin(Xolve.plugin()) : ctx
    }

    static Map run(SpatialPredicate predicate, Object key, String wkt, boolean engine) {
        def ep = context(engine).buildInitialExecutionPlan('placement', plan(predicate, key, wkt, []))
        def placement = ep.collectAllTasks().collect { t -> "${t.operator.class.simpleName}@${t.operator.platform.name}" }.sort().join(', ')
        List<Record> rows = []
        context(engine).execute('spatial', plan(predicate, key, wkt, rows))
        [placement: placement, ids: rows.collect { ((Number) it.getField(0)).intValue() } as Set]
    }

    @Test
    void everyWayangPredicateAgreesWithItsJavaPlatform() {
        def key = XolveSpatial.point(COLUMNS, 'x', 'y')
        int nonEmpty = 0
        SHAPES.each { String name, String wkt ->
            SpatialPredicate.values().each { SpatialPredicate p ->
                def java = run(p, key, wkt, false)
                def engine = run(p, key, wkt, true)
                assert !java.placement.contains('Xolve'), java.placement
                assert engine.placement.contains('XolveSpatialFilterOperator@Xolve'), "$name $p: ${engine.placement}"
                assert java.ids == engine.ids, "$name $p: Java ${java.ids.size()} rows, Xolve ${engine.ids.size()}; only Java: ${(java.ids - engine.ids).take(5)}, only Xolve: ${(engine.ids - java.ids).take(5)}"
                if (java.ids) nonEmpty++
            }
        }
        assert nonEmpty >= 12     // within, intersects, touches (and the point's equals...) select something
    }

    @Test
    void aKeyXolveCannotReadOrAShapeItDoesNotKnowStaysOnJava() {
        def lambda = { Record r ->
            r.getField(1) == null ? WayangGeometry.fromStringInput('POINT EMPTY') : WayangGeometry.fromStringInput("POINT (${r.getField(1)} ${r.getField(2)})")
        } as FunctionDescriptor.SerializableFunction<Record, Object>
        def opaque = run(SpatialPredicate.WITHIN, lambda, SHAPES.holed, true)
        assert opaque.placement.contains('JavaSpatialFilterOperator@Java Streams'), opaque.placement
        def line = run(SpatialPredicate.INTERSECTS, XolveSpatial.point(COLUMNS, 'x', 'y'), 'LINESTRING (0 0, 10 10)', true)
        assert line.placement.contains('JavaSpatialFilterOperator@Java Streams'), line.placement
        assert line.ids.size() > 40
    }

    @Test
    void theStageIsOneStatementWithTheSpatialPredicate() {
        def op = new SpatialFilterOperator<Record>(SpatialPredicate.WITHIN, XolveSpatial.point(COLUMNS, 'x', 'y'),
                DataSetType.createDefault(Record), WayangGeometry.fromStringInput(SHAPES.triangle))
        def sql = XolveSpatialFilterOperator.sql(op)
        assert sql.startsWith('ST_WITHIN(ST_Point("x", "y"), ST_GeomFromText(\'POLYGON ((1 1, 9 2.5, 3.25 8.75, 1 1))'), sql
    }
}
