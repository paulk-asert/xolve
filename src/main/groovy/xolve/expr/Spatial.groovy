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
package xolve.expr

import groovy.transform.CompileStatic
import groovy.transform.EqualsAndHashCode
import groovy.transform.TupleConstructor

/**
 * Spatial predicates and distances over points held as two numeric columns (or expressions),
 * against a constant {@link Shape}: the minimal subset that Apache Wayang's
 * {@code SpatialFilterOperator} and Apache Sedona's {@code ST_} functions share, with their
 * OGC (JTS) semantics. Coordinates are computed in double.
 * <pre>
 * Query.parquet('trips').filter(Spatial.within('lon', 'lat', 'POLYGON ((...))'))
 * Query.parquet('trips').filter(Spatial.dwithin('x', 'y', 5, 5, 3))
 * </pre>
 */
@CompileStatic
class Spatial {
    /** Wayang's SpatialPredicate names, and Sedona's ST_ functions, plus DISJOINT */
    static final List<String> PREDICATES = ['intersects', 'contains', 'within', 'overlaps', 'touches', 'crosses', 'equals', 'disjoint']

    /** Sedona's ST_DistanceSphere radius: the mean earth radius, in metres */
    static final double EARTH_RADIUS = 6371008.0d

    /** {@code op(point(x, y), shape)} */
    static Expr relate(String op, Object x, Object y, Object shape) {
        String o = op.toLowerCase()
        if (!(o in PREDICATES)) throw new IllegalArgumentException("spatial predicate $op: one of $PREDICATES")
        def s = shape instanceof Shape ? (Shape) shape : Shape.parse(shape.toString())
        if (o == 'disjoint') return new Not(new SpatialRelate('intersects', expr(x), expr(y), s))
        new SpatialRelate(o, expr(x), expr(y), s)
    }

    /** {@code op(shape, point(x, y))}: the same with the arguments the other way round */
    static Expr relate(String op, Object shape, Object x, Object y, boolean shapeFirst) {
        if (!shapeFirst) return relate(op, x, y, shape)
        String o = op.toLowerCase()
        relate(o == 'contains' ? 'within' : o == 'within' ? 'contains' : o, x, y, shape)
    }

    static Expr within(Object x, Object y, Object shape) { relate('within', x, y, shape) }

    static Expr intersects(Object x, Object y, Object shape) { relate('intersects', x, y, shape) }

    static Expr touches(Object x, Object y, Object shape) { relate('touches', x, y, shape) }

    /** the shape contains the point (strictly inside: not on its boundary) */
    static Expr contains(Object shape, Object x, Object y) { relate('contains', shape, x, y, true) }

    /** planar distance from point(x, y) to point(px, py), as JTS computes it */
    static Expr distance(Object x, Object y, double px, double py) {
        def dx = new Arith('-', dbl(x), lit(px)), dy = new Arith('-', dbl(y), lit(py))
        new Call('sqrt', [(Expr) new Arith('+', new Arith('*', dx, dx), new Arith('*', dy, dy))], 'double')
    }

    /** within distance d (inclusive) of point(px, py) */
    static Expr dwithin(Object x, Object y, double px, double py, double d) {
        new Cmp('<=', distance(x, y, px, py), lit(d))
    }

    /** the great-circle distance in metres between (lon, lat) and (plon, plat), in degrees: Sedona's haversine */
    static Expr distanceSphere(Object lon, Object lat, double plon, double plat, double radius = EARTH_RADIUS) {
        double rad = Math.PI / 180d
        def half = { Expr degrees -> new Call('sin', [(Expr) new Arith('*', degrees, lit(rad / 2d))], 'double') }
        def dlat = half(new Arith('-', dbl(lat), lit(plat)))
        def dlon = half(new Arith('-', dbl(lon), lit(plon)))
        Expr cosLat = new Call('cos', [(Expr) new Arith('*', dbl(lat), lit(rad))], 'double')
        Expr a = new Arith('+', new Arith('*', dlat, dlat),
                new Arith('*', new Arith('*', cosLat, lit(Math.cos(plat * rad))), new Arith('*', dlon, dlon)))
        new Arith('*', lit(2d * radius), new Call('asin', [(Expr) new Call('sqrt', [a], 'double')], 'double'))
    }

    private static Expr expr(Object o) { o instanceof Expr ? (Expr) o : new Col(o.toString()) }

    private static Expr dbl(Object o) { new Cast(expr(o), 'double') }

    private static Expr lit(double v) { new Lit(v, 'double') }
}

/**
 * {@code op(point(x, y), shape)} for one of OGC's predicates, with JTS's answers for a point
 * against a point or polygons: intersects (not exterior), within (interior), touches (boundary),
 * contains and equals (only for a shape that is that same point), overlaps and crosses (never,
 * for a point). NULL if x or y is.
 */
@CompileStatic
@TupleConstructor
@EqualsAndHashCode
class SpatialRelate extends Expr {
    String op
    Expr x, y
    Shape shape

    boolean isPredicate() { true }

    void collectColumns(Set<String> into) { x.collectColumns(into); y.collectColumns(into) }

    String toString() { "st_$op(point($x, $y), $shape)" }

    /** the answer for a point at location loc (Shape.EXTERIOR, BOUNDARY or INTERIOR) */
    boolean holds(int loc) {
        switch (op) {
            case 'intersects': return loc != Shape.EXTERIOR
            case 'within': return loc == Shape.INTERIOR
            case 'touches': return !shape.point && loc == Shape.BOUNDARY
            case 'contains':
            case 'equals': return shape.point && loc == Shape.INTERIOR
            default: return false                                  // overlaps, crosses
        }
    }
}
