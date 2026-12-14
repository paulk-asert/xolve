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

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import xolve.exec.Backend
import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import xolve.expr.Vectors
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.*

/**
 * Vector search in kernels: embeddings stored as float32 vectors in Parquet, scored by cosine, dot
 * product or Euclidean distance against a query, filtered on another column, the best k chosen;
 * checked against the same arithmetic done row by row on the host.
 */
class VectorTest {
    @TempDir
    static Path dir
    static final int DIM = 32, ROWS = 20_000
    static List<Map<String, Object>> rows

    @BeforeAll
    static void data() {
        def rnd = new Random(17)
        rows = (0..<ROWS).collect { int i ->
            float[] v = new float[DIM]
            for (int j = 0; j < DIM; j++) v[j] = (float) rnd.nextGaussian()
            [id: i, category: i % 5, emb: (i % 97 == 0 ? null : v)] as Map<String, Object>
        }
        write(dir.resolve('docs.parquet'), rows)
    }

    static byte[] bytes(float[] v) {
        def b = ByteBuffer.allocate(v.length * 4).order(ByteOrder.LITTLE_ENDIAN)
        v.each { b.putFloat(it) }
        b.array()
    }

    static void write(Path path, List<Map<String, Object>> rows, int dim = DIM) {
        def type = MessageTypeParser.parseMessageType("message docs { required int32 id; required int32 category; optional fixed_len_byte_array(${dim * 4}) emb; }")
        def factory = new SimpleGroupFactory(type)
        def writer = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration())
                .withType(type).withDictionaryEncoding(false).withRowGroupSize(256 * 1024L).build()
        rows.each { r ->
            def g = factory.newGroup().append('id', (int) r.id).append('category', (int) r.category)
            if (r.emb != null) g.append('emb', Binary.fromConstantByteArray(bytes((float[]) r.emb)))
            writer.write(g)
        }
        writer.close()
    }

    static float[] query(long seed) {
        def rnd = new Random(seed)
        float[] q = new float[DIM]
        for (int j = 0; j < DIM; j++) q[j] = (float) rnd.nextGaussian()
        q
    }

    /** the k best of category 2, by brute force on the host */
    static List<List<Object>> expected(String metric, float[] q, int k) {
        def scored = rows.findAll { it.category == 2 && it.emb != null }.collect { r ->
            [r.id, Vectors.similarity(metric, ((float[]) r.emb).toList(), q)] as List<Object>
        }
        def order = metric == 'euclidean' ? scored.sort { a, b -> (a[1] as Float) <=> (b[1] as Float) } : scored.sort { a, b -> (b[1] as Float) <=> (a[1] as Float) }
        order.take(k)
    }

    static Result search(String metric, float[] q, int k, Backend backend) {
        def score = metric == 'cosine' ? Vectors.cosine('emb', q) : metric == 'dot' ? Vectors.dot('emb', q) : Vectors.euclidean('emb', q)
        Query.parquet(dir.resolve('docs.parquet')).filter('category == 2')
                .project(id: 'id', score: score).topK(k, 'score', metric != 'euclidean').execute(backend)
    }

    static void check(String metric, Result r, List<List<Object>> want) {
        assertEquals(want*.get(0), r.rows*.id, "$metric: the ids, best first")
        r.rows.eachWithIndex { row, int i ->
            float e = want[i][1] as float, a = row.score as float
            assertTrue(Math.abs(e - a) <= 1e-5f * Math.max(1f, Math.abs(e)), "$metric row $i: $e vs $a")
        }
    }

    @Test
    void cosineDotAndEuclideanAgreeWithTheHost() {
        ['cosine', 'dot', 'euclidean'].eachWithIndex { String metric, int i ->
            def q = query(100 + i)
            def r = search(metric, q, 10, new CpuBackend())
            check(metric, r, expected(metric, q, 10))
            def plan = r.profile.join('\n')
            assertTrue(plan.contains("TopK[10 by score ${metric == 'euclidean' ? 'ASC' : 'DESC'}]"), plan)
            assertTrue(plan.contains('FilterProject[filter (category == 2), compute [score]]'), plan)   // one kernel: filter and score
        }
    }

    @Test
    void aQueryOfTheWrongSizeAndAVectorUsedAsANumberAreRefused() {
        def e = assertThrows(IllegalArgumentException) { search('cosine', new float[DIM + 1], 3, new CpuBackend()) }
        assertTrue(e.message.contains("${DIM + 1} dimensions"), e.message)
        def u = assertThrows(UnsupportedOperationException) {
            Query.parquet(dir.resolve('docs.parquet')).project(x: 'emb * 2').execute(new CpuBackend())
        }
        assertTrue(u.message.contains('vector column emb'), u.message)
    }

    /**
     * Spark's arithmetic (VectorSimilarity.SPARK): double sums in blocks of eight, rounded to float,
     * bit for bit what the host computes, with 21 dimensions (two blocks and a tail); a zero vector's
     * cosine is NULL. The float variant (SPARK_FLOAT) keeps Spark's NULLs.
     */
    @Test
    void sparksArithmeticIsReproducedBitForBit() {
        int dim = 21
        def rnd = new Random(23)
        def data = (0..<3000).collect { int i ->
            float[] v = new float[dim]
            if (i % 211 != 5) for (int j = 0; j < dim; j++) v[j] = (float) (rnd.nextGaussian() * (i % 7 == 0 ? 1e3 : 1))
            [id: i, category: 0, emb: (i % 101 == 3 ? null : v)] as Map<String, Object>
        }
        def path = dir.resolve('spark-dialect.parquet')
        write(path, data, dim)
        float[] q = new float[dim]
        for (int j = 0; j < dim; j++) q[j] = (float) rnd.nextGaussian()
        ['cosine', 'dot', 'euclidean'].each { String metric ->
            def r = Query.parquet(path).project(id: 'id', score: new xolve.expr.VectorSimilarity(metric, new xolve.expr.Col('emb'), q, 'spark'))
                    .execute(new CpuBackend())
            assertEquals(data.size(), r.rows.size())
            r.rows.each { row ->
                def emb = (float[]) data[row.id as int].emb
                Float want = emb == null ? null : Vectors.sparkSimilarity(metric, emb, q)
                if (want == null) assertNull(row.score, "$metric row $row.id")
                else assertEquals(Float.floatToRawIntBits(want), Float.floatToRawIntBits(row.score as float), "$metric row $row.id: $want vs $row.score")
            }
            assertTrue(r.rows.any { it.score == null && data[it.id as int].emb != null } == (metric == 'cosine'), "$metric: a zero vector's NULL")
        }
        def f = Query.parquet(path).project(id: 'id', score: new xolve.expr.VectorSimilarity('cosine', new xolve.expr.Col('emb'), q, 'spark-float'))
                .execute(new CpuBackend())
        f.rows.each { row ->
            def emb = (float[]) data[row.id as int].emb
            Float want = emb == null ? null : Vectors.sparkSimilarity('cosine', emb, q)
            if (want == null) assertNull(row.score, "row $row.id")
            else assertTrue(Math.abs(want - (row.score as float)) <= 1e-5f, "row $row.id: $want vs $row.score")
        }
    }

    /** the same searches on the device: gradle testVectorGpu */
    static void main(String[] args) {
        dir = java.nio.file.Files.createTempDirectory('xolve-vectors')
        data()
        def gpu = new TornadoBackend(minCostForGpu: 0)
        ['cosine', 'dot', 'euclidean'].eachWithIndex { String metric, int i ->
            def q = query(100 + i)
            def cpu = search(metric, q, 10, new CpuBackend()), dev = search(metric, q, 10, gpu)
            println "$metric: ${dev.profile.find { it.contains('FilterProject') }.trim()}"
            assert dev.profile.join('\n').contains('on tornado')
            check(metric, dev, expected(metric, q, 10))
            assert cpu.rows*.id == dev.rows*.id
        }
        println 'vector search on the device agrees with the host'
    }
}
