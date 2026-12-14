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
package xolve

import xolve.exec.CpuBackend
import xolve.expr.RowEvaluator
import xolve.expr.Shape
import xolve.expr.Spatial
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.locationtech.jts.geom.Coordinate
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.geom.GeometryFactory
import org.locationtech.jts.io.WKTReader

import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static org.junit.jupiter.api.Assertions.*

/**
 * Spatial predicates and distances against JTS, which Wayang's Java platform, Sedona and Calcite
 * use: every predicate, for points on vertices, on edges, inside holes, near and far, through
 * generated kernels and through the row evaluator, must give JTS's answer.
 */
class SpatialTest {
    @TempDir
    static Path dir
    static List<Map<String, Object>> points

    static final Map<String, String> SHAPES = [
        // a non-convex shell with a hole, edges at every angle
        holed: 'POLYGON ((0 0, 10 0, 10 10, 5 6, 0 10, 0 0), (2 2, 4 2, 4 4, 2 4, 2 2))',
        triangle: 'POLYGON ((1 1, 9 2.5, 3.25 8.75, 1 1))',
        // two polygons apart
        multi: 'MULTIPOLYGON (((0 0, 3 0, 3 3, 0 3, 0 0)), ((5 5, 9 5, 7 9, 5 5), (6 6, 8 6, 7 7.5, 6 6)))',
        box: 'ENVELOPE (2, 8, 7, 1)',
        point: 'POINT (4 2)',
    ]

    @BeforeAll
    static void data() {
        def rnd = new Random(11)
        points = []
        int id = 0
        // a grid on quarter units: every vertex and many points exactly on edges
        for (double x = -1; x <= 11; x += 0.25) for (double y = -1; y <= 11; y += 0.25) points << [id: id++, x: x, y: y]
        // random points, and points a hair from edges
        3000.times { points << [id: id++, x: (Object) (rnd.nextDouble() * 12 - 1), y: (Object) (rnd.nextDouble() * 12 - 1)] }
        [[5, 6], [2, 3], [3, 0], [7, 7.5]].each { List<Number> p ->
            [-1e-9, 1e-9].each { double d -> points << [id: id++, x: (Object) (p[0].doubleValue() + d), y: (Object) (p[1].doubleValue() - d)] }
        }
        points << [id: id++, x: null, y: (Object) 1d]
        JoinTest.write(dir.resolve('points.parquet'), 'message points { required int32 id; optional double x; optional double y; }', points)
    }

    static Query pointsQ() { Query.parquet(dir.resolve('points.parquet')).batchSize(1024) }

    static Geometry jts(String wkt) {
        if (wkt.startsWith('ENVELOPE')) return new WKTReader().read('POLYGON ((2 1, 8 1, 8 7, 2 7, 2 1))')
        new WKTReader().read(wkt)
    }

    static boolean expected(String op, Geometry p, Geometry shape) {
        switch (op) {
            case 'intersects': return p.intersects(shape)
            case 'contains': return p.contains(shape)
            case 'within': return p.within(shape)
            case 'overlaps': return p.overlaps(shape)
            case 'touches': return p.touches(shape)
            case 'crosses': return p.crosses(shape)
            case 'equals': return p.equalsTopo(shape)
            case 'disjoint': return p.disjoint(shape)
        }
        throw new IllegalArgumentException(op)
    }

    @Test
    void everyPredicateAgreesWithJts() {
        def gf = new GeometryFactory()
        int checked = 0, boundary = 0
        SHAPES.each { String name, String wkt ->
            def shape = jts(wkt)
            Spatial.PREDICATES.each { String op ->
                def ids = pointsQ().filter(Spatial.relate(op, 'x', 'y', wkt)).keep(['id']).execute(new CpuBackend()).rows*.id as Set
                def expr = Spatial.relate(op, 'x', 'y', wkt)
                points.each { Map<String, Object> p ->
                    if (p.x == null || p.y == null) { assertFalse(ids.contains(p.id), "$name $op: NULL point selected"); return }
                    def point = gf.createPoint(new Coordinate((double) p.x, (double) p.y))
                    boolean want = expected(op, point, shape)
                    assertEquals(want, ids.contains(p.id), "$name: ${op}(POINT (${p.x} ${p.y})) in a kernel")
                    assertEquals(want, RowEvaluator.eval(expr, p), "$name: ${op}(POINT (${p.x} ${p.y})) on the host")
                    checked++
                    if (op == 'touches' && want) boundary++
                }
            }
        }
        assertTrue(boundary > 100, "points on boundaries: $boundary")
        assertTrue(checked > 100_000)
    }

    @Test
    void theShapeFirstFormIsTheConverse() {
        def gf = new GeometryFactory()
        String wkt = SHAPES.holed
        def shape = jts(wkt)
        def ids = pointsQ().filter(Spatial.contains(wkt, 'x', 'y')).keep(['id']).execute(new CpuBackend()).rows*.id as Set
        points.findAll { it.x != null && it.y != null }.each { p ->
            assertEquals(shape.contains(gf.createPoint(new Coordinate((double) p.x, (double) p.y))), ids.contains(p.id), "contains(shape, POINT (${p.x} ${p.y}))")
        }
    }

    @Test
    void distancesAgreeWithJtsAndSedonasHaversine() {
        def gf = new GeometryFactory()
        def centre = gf.createPoint(new Coordinate(5, 5))
        def r = pointsQ().filter('x != null').project(id: 'id', d: Spatial.distance('x', 'y', 5, 5),
                s: Spatial.distanceSphere('x', 'y', 5, 5)).execute(new CpuBackend())
        def byId = points.collectEntries { [it.id, it] }
        r.rows.each { row ->
            def p = byId[row.id]
            double want = gf.createPoint(new Coordinate((double) p.x, (double) p.y)).distance(centre)
            assertEquals(want, (double) row.d, 1e-12 * Math.max(1, want), "distance of ${p.x} ${p.y}")
            assertEquals(haversine((double) p.x, (double) p.y, 5, 5), (double) row.s, 1e-6, "sphere distance of ${p.x} ${p.y}")
        }
        // within 3 of (5, 5), inclusive, away from the threshold's last bits
        long want = points.count { it.x != null && Math.hypot((double) it.x - 5, (double) it.y - 5) <= 3 }
        def n = pointsQ().filter(Spatial.dwithin('x', 'y', 5, 5, 3)).aggregate([], count()).execute(new CpuBackend())
        assertEquals(want, ((Number) n.rows[0].count).longValue())
    }

    /** Sedona's Haversine.distance, as it computes it */
    static double haversine(double lon1, double lat1, double lon2, double lat2) {
        double latDistance = Math.toRadians(lat2 - lat1), lngDistance = Math.toRadians(lon2 - lon1)
        double a = Math.sin(latDistance / 2) * Math.sin(latDistance / 2) +
                Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2)) * Math.sin(lngDistance / 2) * Math.sin(lngDistance / 2)
        Spatial.EARTH_RADIUS * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a))
    }

    @Test
    void rowGroupsOutsideTheShapesBoxAreSkipped() {
        // points sorted by x across many row groups: a shape in one corner reads few of them
        def rnd = new Random(9)
        List<Map<String, Object>> sorted = (0..<200_000).collect { int i -> [id: i, x: (Object) (i / 2000d), y: (Object) (rnd.nextDouble() * 100)] as Map<String, Object> }
        def file = dir.resolve('sorted.parquet')
        JoinTest.write(file, 'message sorted { required int32 id; required double x; required double y; }', sorted)
        def gf = new GeometryFactory()
        String wkt = 'POLYGON ((10 10, 20 10, 15 30, 10 10))'
        def shape = jts(wkt)
        ['within', 'intersects', 'touches', 'overlaps', 'disjoint'].each { String op ->
            def r = Query.parquet(file).filter(Spatial.relate(op, 'x', 'y', wkt)).keep(['id']).execute(new CpuBackend())
            def want = sorted.findAll { expected(op, gf.createPoint(new Coordinate((double) it.x, (double) it.y)), shape) }*.id as Set
            assertEquals(want, r.rows*.id as Set, "$op: the rows")
            def scan = r.profile.find { it.contains('ParquetScan') }
            def some = scan =~ /(\d+) of (\d+) row group\(s\) pruned/, all = scan =~ /all (\d+) row group\(s\) pruned/
            if (op == 'disjoint') assertFalse(scan.contains('pruned'), scan)           // most rows are disjoint
            else if (op == 'overlaps') assertTrue(all.find() && (all.group(1) as int) == 16, scan)   // never true for a point
            else assertTrue(some.find() && (some.group(1) as int) == 13 && (some.group(2) as int) == 16, "$op: $scan")   // x in 10..20 of 0..100
        }
    }

    @Test
    void shapesParseAndRefuse() {
        assertTrue(Shape.parse('POINT (1 2)').point)
        assertEquals(2, Shape.parse(SHAPES.multi).polygons.size())
        assertEquals([2d, 1d, 8d, 7d], Shape.parse(SHAPES.box).box as List)
        assertThrows(IllegalArgumentException) { Shape.parse('POLYGON ((0 0, 1 0, 1 1, 0 0.5))') }      // not closed
        assertThrows(IllegalArgumentException) { Shape.parse('LINESTRING (0 0, 1 1)') }
        assertThrows(IllegalArgumentException) { Shape.parse('POLYGON EMPTY') }
        assertThrows(IllegalArgumentException) { Spatial.relate('near', 'x', 'y', 'POINT (0 0)') }
    }
}
