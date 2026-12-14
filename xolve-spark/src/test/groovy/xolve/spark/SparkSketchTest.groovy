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

import org.apache.datasketches.hll.HllSketch
import org.apache.datasketches.hll.Union
import org.apache.spark.sql.Row
import org.apache.spark.sql.RowFactory
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.DataTypes
import org.apache.spark.sql.types.StructField
import xolve.Query
import xolve.exec.CpuBackend
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

import static xolve.ops.HashAggregate.approxCountDistinct
import static xolve.ops.HashAggregate.hllSketch
import static org.junit.jupiter.api.Assertions.assertEquals

/**
 * Xolve's HLL sketches against Spark's own hll_sketch_agg over the same Parquet: the same registers
 * (each sketch adds nothing to the other in a union), and Spark reads Xolve's bytes. INT, BIGINT and
 * string columns.
 */
class SparkSketchTest {
    static SparkSession spark
    @TempDir
    static Path dir

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master('local[2]').appName('xolve-sketches')
                .config('spark.ui.enabled', 'false').getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        spark.range(90_000).selectExpr('CAST(id % 8 AS INT) region', 'CAST((id * 7919) % (3000 * (id % 8 + 1)) AS INT) user',
                'CAST(id % 2477 AS BIGINT) * 10000000000 acct', "CONCAT('customer ', CAST(id % 5003 AS STRING)) name")
                .repartition(3).write().mode('overwrite').parquet(dir.resolve('t').toString())
        spark.read().parquet(dir.resolve('t').toString()).createOrReplaceTempView('t')
    }

    @AfterAll
    static void stop() { spark?.stop() }

    /**
     * The composite estimate of a union of sketches: it reads only the registers. (The plain estimate
     * of one sketch built in a single pass uses HLL's order-dependent HIP estimator, and a merged
     * sketch, as Spark's of 3 partitions is, can't: compare registers, not estimators.)
     */
    static double union(byte[]... sketches) {
        def u = new Union(12)
        sketches.each { u.update(HllSketch.heapify(it)) }
        u.result.compositeEstimate
    }

    @Test
    void xolvesSketchesHaveSparksRegisters() {
        Map<Integer, Map> fromSpark = [:]
        spark.sql('SELECT region, hll_sketch_agg(user) u, hll_sketch_agg(acct) a, hll_sketch_agg(name) n FROM t GROUP BY region')
                .collectAsList().each { Row r -> fromSpark[r.getInt(0)] = [user: (byte[]) r.get(1), acct: (byte[]) r.get(2), name: (byte[]) r.get(3)] }
        def files = new File(dir.resolve('t').toString()).listFiles().findAll { it.name.endsWith('.parquet') }*.toPath()
        def engine = Query.parquet(files as Object[])
                .aggregate(['region'], hllSketch('user'), hllSketch('acct'), hllSketch('name'), approxCountDistinct('user'))
                .execute(new CpuBackend()).rows
        assertEquals(8, engine.size())
        engine.each { Map x ->
            def s = fromSpark[((Number) x.region).intValue()]
            [user: 'hll_user', acct: 'hll_acct', name: 'hll_name'].each { String col, String alias ->
                byte[] mine = (byte[]) x[alias], theirs = (byte[]) s[col]
                // identical registers: the same composite estimate alone and together, either way round
                assertEquals(union(theirs), union(mine), 0d, "region ${x.region}, $col: the registers differ")
                assertEquals(union(theirs), union(theirs, mine), 0d, "region ${x.region}, $col: Xolve's adds to Spark's")
                assertEquals(union(mine), union(mine, theirs), 0d, "region ${x.region}, $col: Spark's adds to Xolve's")
            }
        }
        // and Spark reads Xolve's bytes: its estimate of each is Xolve's own
        def schema = DataTypes.createStructType([DataTypes.createStructField('region', DataTypes.IntegerType, false),
                DataTypes.createStructField('s', DataTypes.BinaryType, false)] as StructField[])
        def df = spark.createDataFrame(engine.collect { RowFactory.create(((Number) it.region).intValue(), it.hll_user) }, schema)
        df.createOrReplaceTempView('xolve')
        def sparkReads = spark.sql('SELECT region, hll_sketch_estimate(s) e FROM xolve').collectAsList()
                .collectEntries { Row r -> [r.getInt(0), r.getLong(1)] }
        engine.each { assertEquals(it.approx_distinct_user, sparkReads[((Number) it.region).intValue()], "region ${it.region}") }
    }
}
