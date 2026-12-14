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
package xolve.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import scala.jdk.javaapi.CollectionConverters

import java.nio.file.Path

/**
 * Apache Sedona's ST_ functions under Spark, run by Sedona alone and offloaded to Xolve, compared row
 * by row: every predicate against shapes with holes and several polygons, points on edges and
 * vertices (a quarter-unit grid), distances, DWithin and the haversine.
 */
class SparkSedonaTest {
    static SparkSession spark
    @TempDir
    static Path dir

    static final String HOLED = 'POLYGON ((0 0, 10 0, 10 10, 5 6, 0 10, 0 0), (2 2, 4 2, 4 4, 2 4, 2 2))'
    static final String MULTI = 'MULTIPOLYGON (((0 0, 3 0, 3 3, 0 3, 0 0)), ((5 5, 9 5, 7 9, 5 5), (6 6, 8 6, 7 7.5, 6 6)))'
    static final String TRIANGLE = 'POLYGON ((1 1, 9 2.5, 3.25 8.75, 1 1))'

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master('local[2]').appName('xolve-sedona')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.xolve.backend', 'cpu')
                .config('spark.sql.ansi.enabled', 'false')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        registerSedona(spark)
        spark.conf().set('spark.xolve.enabled', 'false')
        def grid = spark.range(49 * 49).selectExpr('CAST(id AS INT) id', 'CAST(id % 49 AS DOUBLE) * 0.25 - 1 AS x', 'CAST(FLOOR(id / 49) AS DOUBLE) * 0.25 - 1 AS y')
        def random = spark.range(5000).selectExpr('CAST(id + 10000 AS INT) id', 'RAND(1) * 12 - 1 AS x', 'IF(id = 0, NULL, RAND(2) * 12 - 1) AS y')
        grid.union(random).write().mode('overwrite').parquet(dir.resolve('points').toString())
        spark.read().parquet(dir.resolve('points').toString()).createOrReplaceTempView('points')
    }

    /**
     * Sedona's functions, registered as Spark 4.3 wants them (system.builtin.*): Sedona 1.9's newest
     * build is for Spark 4.1, whose registry took bare names, so its own SedonaSqlExtensions fails here.
     */
    static void registerSedona(SparkSession spark) {
        Class.forName('org.apache.spark.sql.sedona_sql.UDT.UdtRegistratorWrapper').getMethod('registerAll').invoke(null)
        def catalog = Class.forName('org.apache.sedona.sql.UDF.Catalog$').getField('MODULE$').get(null)
        def registry = spark.sessionState().functionRegistry()
        CollectionConverters.asJava(catalog.expressions()).each { t ->
            FunctionIdentifier id = t._1()
            registry.registerFunction(new FunctionIdentifier(id.funcName(), scala.Option.apply('builtin'), scala.Option.apply('system')), t._2(), t._3())
        }
    }

    @AfterAll
    static void stop() { spark?.stop() }

    static List<List<Object>> rows(String sql, boolean engine) {
        spark.conf().set('spark.xolve.enabled', engine.toString())
        spark.sql(sql).collectAsList().collect { r -> (0..<r.size()).collect { r.get(it) } }.sort { it.toString() }
    }

    /** Sedona alone and offloaded to Xolve: the same rows (doubles within 1e-12 relative) */
    static void same(String sql, boolean offloaded = true) {
        def expected = rows(sql, false)
        XolvePlanning.decisions.clear()
        def actual = rows(sql, true)
        assert XolvePlanning.decisions.any { it.startsWith('offload') } == offloaded, "$sql: ${XolvePlanning.decisions}"
        assert expected.size() == actual.size(), "$sql: Sedona ${expected.size()} rows, Xolve ${actual.size()}"
        assert expected.size() > 0, "$sql: no rows to compare"
        expected.eachWithIndex { List<Object> e, int i ->
            def a = actual[i]
            e.eachWithIndex { Object v, int c ->
                if (v instanceof Double) assert Math.abs((double) v - (double) a[c]) <= 1e-12 * Math.max(1d, Math.abs((double) v)), "$sql row $i: $e vs $a"
                else assert v == a[c], "$sql row $i: $e vs $a"
            }
        }
    }

    @Test
    void everyPredicateAgreesWithSedona() {
        ['ST_Contains', 'ST_Within', 'ST_Intersects', 'ST_Touches', 'ST_Overlaps', 'ST_Crosses', 'ST_Equals', 'ST_Disjoint'].each { String fn ->
            // a predicate that never holds for a point (overlaps, crosses...) still has to be offloaded and select nothing
            [[HOLED, false], [MULTI, true], [TRIANGLE, false]].each { List c ->
                String geom = "ST_GeomFromWKT('${c[0]}')"
                String sql = c[1] ? "SELECT id FROM points WHERE ${fn}($geom, ST_Point(x, y)) OR id = 0" : "SELECT id FROM points WHERE ${fn}(ST_Point(x, y), $geom) OR id = 0"
                same(sql)
            }
        }
    }

    @Test
    void envelopesPointsAndDistances() {
        same('SELECT id FROM points WHERE ST_Intersects(ST_PolygonFromEnvelope(2.0, 1.0, 8.0, 7.0), ST_Point(x, y))')
        same('SELECT id FROM points WHERE ST_Equals(ST_Point(x, y), ST_Point(4.0, 2.0)) OR id = 1')
        same('SELECT id, ST_Distance(ST_Point(x, y), ST_Point(5.0, 5.0)) AS d, ST_X(ST_Point(x, y)) AS px FROM points WHERE ST_DWithin(ST_Point(x, y), ST_Point(5.0, 5.0), 3.0)')
        same('SELECT id, ST_DistanceSphere(ST_Point(x, y), ST_Point(5.0, 5.0)) AS s FROM points WHERE id < 200')
    }

    @Test
    void whatXolveCannotRunStaysWithSedona() {
        same('SELECT id FROM points WHERE ST_Contains(ST_Point(x, y), ST_Point(y, x))', false)
        same("SELECT id FROM points WHERE ST_Intersects(ST_GeomFromWKT('LINESTRING (0 0, 10 10)'), ST_Point(x, y))", false)
        assert XolvePlanning.decisions.any { it.contains('LINESTRING') || it.contains('geometry') }, "${XolvePlanning.decisions}"
    }
}
