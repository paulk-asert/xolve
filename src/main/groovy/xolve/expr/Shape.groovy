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

/**
 * A constant geometry a query tests points against: a point, or polygons (with holes; a
 * multipolygon is several). Read from WKT ({@code POINT}, {@code POLYGON}, {@code MULTIPOLYGON},
 * and {@code ENVELOPE(minx, maxx, maxy, miny)} as CQL writes it), or made from a box.
 * <p>
 * {@link #locate} places a point as JTS's {@code PointLocator} does for valid polygons:
 * a ring is walked with JTS's ray-crossing rules ({@code RayCrossingCounter}), so a point on an
 * edge or a vertex is on the BOUNDARY, inside a shell and outside its holes INTERIOR, else
 * EXTERIOR. Generated kernels do the same arithmetic, in the same order. The one difference:
 * which side of an edge a point is on is decided in double precision, where JTS falls back to
 * double-double arithmetic for points within rounding error of the edge's line.
 */
@CompileStatic
@EqualsAndHashCode(includes = ['wkt'])
class Shape implements Serializable {
    static final int EXTERIOR = 0, BOUNDARY = 1, INTERIOR = 2

    /** 'point' or 'polygons' */
    final String kind
    final double px, py
    /** each polygon: its rings (the shell, then holes), each as closed x0 y0 x1 y1 ... xn yn (= x0 y0) */
    final List<List<double[]>> polygons
    /** the bounding box: minx, miny, maxx, maxy */
    final double[] box
    final String wkt

    private Shape(String kind, double px, double py, List<List<double[]>> polygons, String wkt) {
        this.kind = kind; this.px = px; this.py = py; this.polygons = polygons; this.wkt = wkt
        double minx = Double.POSITIVE_INFINITY, miny = Double.POSITIVE_INFINITY, maxx = Double.NEGATIVE_INFINITY, maxy = Double.NEGATIVE_INFINITY
        if (kind == 'point') { minx = maxx = px; miny = maxy = py }
        polygons?.each { List<double[]> p ->
            double[] shell = p[0]
            for (int i = 0; i < shell.length; i += 2) {
                minx = Math.min(minx, shell[i]); maxx = Math.max(maxx, shell[i])
                miny = Math.min(miny, shell[i + 1]); maxy = Math.max(maxy, shell[i + 1])
            }
        }
        box = [minx, miny, maxx, maxy] as double[]
    }

    boolean isPoint() { kind == 'point' }

    static Shape point(double x, double y) { new Shape('point', x, y, null, "POINT ($x $y)") }

    static Shape box(double minx, double miny, double maxx, double maxy) {
        if (!(minx <= maxx && miny <= maxy)) throw new IllegalArgumentException("an empty box: $minx $miny $maxx $maxy")
        double[] ring = [minx, miny, maxx, miny, maxx, maxy, minx, maxy, minx, miny] as double[]
        new Shape('polygons', 0, 0, [[ring]], "POLYGON (($minx $miny, $maxx $miny, $maxx $maxy, $minx $maxy, $minx $miny))")
    }

    /** the edges, in ring order, as x1 y1 x2 y2 quadruples: what a kernel loops over */
    double[] segments() {
        List<Double> out = []
        polygons.each { List<double[]> p ->
            p.each { double[] ring -> for (int i = 2; i < ring.length; i += 2) out.addAll([ring[i - 2], ring[i - 1], ring[i], ring[i + 1]] as List<Double>) }
        }
        out as double[]
    }

    int getEdges() { polygons == null ? 0 : (int) polygons.sum(0) { List<double[]> p -> p.sum(0) { double[] r -> r.length.intdiv(2) - 1 } } }

    // ---- point location, as kernels compute it

    int locate(double x, double y) {
        if (point) return x == px && y == py ? INTERIOR : EXTERIOR
        if (x < box[0] || x > box[2] || y < box[1] || y > box[3]) return EXTERIOR
        boolean onBoundary = false
        for (List<double[]> p : polygons) {
            int shell = ring(p[0], x, y)
            if (shell == EXTERIOR) continue
            if (shell == BOUNDARY) { onBoundary = true; continue }
            int loc = INTERIOR
            for (int h = 1; h < p.size(); h++) {
                int hole = ring(p[h], x, y)
                if (hole == BOUNDARY) { loc = BOUNDARY; break }
                if (hole == INTERIOR) { loc = EXTERIOR; break }
            }
            if (loc == INTERIOR) return INTERIOR
            if (loc == BOUNDARY) onBoundary = true
        }
        onBoundary ? BOUNDARY : EXTERIOR
    }

    /** JTS's RayCrossingCounter over one closed ring */
    static int ring(double[] r, double x, double y) {
        int crossings = 0
        for (int i = 2; i < r.length; i += 2) {
            double x1 = r[i - 2], y1 = r[i - 1], x2 = r[i], y2 = r[i + 1]
            if (x1 < x && x2 < x) continue
            if (x == x2 && y == y2) return BOUNDARY
            if (y1 == y && y2 == y) {
                if (Math.min(x1, x2) <= x && x <= Math.max(x1, x2)) return BOUNDARY
                continue
            }
            if ((y1 > y && y2 <= y) || (y2 > y && y1 <= y)) {
                double det = (x2 - x1) * (y - y1) - (y2 - y1) * (x - x1)
                if (det == 0d) return BOUNDARY
                int orient = det > 0d ? 1 : -1
                if (y2 < y1) orient = -orient
                if (orient > 0) crossings++
            }
        }
        (crossings & 1) == 1 ? INTERIOR : EXTERIOR
    }

    String toString() { wkt.length() > 60 ? wkt.substring(0, 57) + '...' : wkt }

    // ---- WKT

    static Shape parse(String text) {
        def r = new Reader(text.trim())
        String tag = r.word()
        Shape s
        switch (tag) {
            case 'POINT':
                r.open(); double x = r.number(), y = r.number(); r.close()
                s = point(x, y)
                break
            case 'POLYGON':
                s = new Shape('polygons', 0, 0, [r.polygon()], text.trim())
                break
            case 'MULTIPOLYGON':
                List<List<double[]>> ps = []
                r.open()
                while (true) { ps << r.polygon(); if (!r.comma()) break }
                r.close()
                s = new Shape('polygons', 0, 0, ps, text.trim())
                break
            case 'ENVELOPE':                                             // CQL: minx, maxx, maxy, miny
                r.open(); double minx = r.number(); r.comma(); double maxx = r.number(); r.comma()
                double maxy = r.number(); r.comma(); double miny = r.number(); r.close()
                s = box(minx, miny, maxx, maxy)
                break
            default:
                throw new IllegalArgumentException("a shape: POINT, POLYGON, MULTIPOLYGON or ENVELOPE, not '${text.take(40)}'")
        }
        r.end()
        s
    }

    @CompileStatic
    private static class Reader {
        final String s
        int i

        Reader(String s) { this.s = s }

        private void space() { while (i < s.length() && Character.isWhitespace(s.charAt(i))) i++ }

        String word() {
            space()
            int start = i
            while (i < s.length() && Character.isLetter(s.charAt(i))) i++
            String w = s.substring(start, i).toUpperCase()
            space()
            if (s.startsWith('EMPTY', i) || s.startsWith('empty', i)) throw new IllegalArgumentException("an empty $w")
            w
        }

        void open() { expect('(' as char) }

        void close() { expect(')' as char) }

        boolean comma() {
            space()
            if (i < s.length() && s.charAt(i) == (',' as char)) { i++; return true }
            false
        }

        void end() { space(); if (i != s.length()) throw new IllegalArgumentException("unexpected '${s.substring(i).take(20)}' in WKT") }

        private void expect(char c) {
            space()
            if (i >= s.length() || s.charAt(i) != c) throw new IllegalArgumentException("expected '$c' at ${i} in WKT '${s.take(60)}'")
            i++
        }

        double number() {
            space()
            int start = i
            while (i < s.length() && numeric(s.charAt(i))) i++
            if (start == i) throw new IllegalArgumentException("expected a number at $i in WKT '${s.take(60)}'")
            Double.parseDouble(s.substring(start, i))
        }

        private static boolean numeric(char c) {
            Character.isDigit(c) || c == ('-' as char) || c == ('+' as char) || c == ('.' as char) || c == ('e' as char) || c == ('E' as char)
        }

        List<double[]> polygon() {
            List<double[]> rings = []
            open()
            while (true) {
                open()
                List<Double> xy = []
                while (true) { xy << number(); xy << number(); if (!comma()) break }
                close()
                double[] ring = xy as double[]
                int n = ring.length
                if (n < 8) throw new IllegalArgumentException('a ring needs at least 4 points')
                if (ring[0] != ring[n - 2] || ring[1] != ring[n - 1]) throw new IllegalArgumentException('a ring must be closed (its last point its first)')
                rings << ring
                if (!comma()) break
            }
            close()
            rings
        }
    }
}
