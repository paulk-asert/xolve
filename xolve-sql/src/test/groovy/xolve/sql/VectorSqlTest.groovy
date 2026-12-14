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
package xolve.sql

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import xolve.ai.TextEmbedder
import xolve.exec.CpuBackend
import xolve.expr.Vectors
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.*

/**
 * Vector search in Xolve SQL: the similarity functions against a constant vector (an ARRAY literal,
 * EMBED of a text, a parameter), filtered, ORDER BY score LIMIT k as Xolve's top-k, NULL vectors
 * where SQL puts them. Each answer is checked against the same arithmetic done row by row.
 */
class VectorSqlTest {
    @TempDir
    static Path dir
    static final int DIM = 24, ROWS = 6000
    static final List<String> WORDS = ['rain', 'storm', 'ocean', 'desert', 'sun', 'forest', 'river', 'snow', 'city', 'night',
                                       'wind', 'mountain']
    static List<Map<String, Object>> docs
    static XolveSql sql

    /** words hashed into DIM dimensions, normalised: similar texts, similar vectors; records what it embedded */
    static class HashEmbedder implements TextEmbedder {
        final List<String> seen = []
        String getName() { 'hash' }
        int getDimensions() { DIM }

        List<float[]> embed(List<String> texts) {
            seen.addAll(texts)
            texts.collect { String t -> t == null ? null : vector(t) }
        }

        static float[] vector(String t) {
            float[] v = new float[DIM]
            t.toLowerCase().split(/\W+/).findAll().each { String w ->
                def rnd = new Random(w.hashCode())
                for (int j = 0; j < DIM; j++) v[j] += (float) rnd.nextGaussian()
            }
            float n = Vectors.norm(v)
            if (n > 0) for (int j = 0; j < DIM; j++) v[j] /= n
            v
        }
    }

    @BeforeAll
    static void data() {
        def rnd = new Random(3)
        docs = (0..<ROWS).collect { int i ->
            String title = (0..<3).collect { WORDS[rnd.nextInt(WORDS.size())] }.join(' ')
            [id: i, category: i % 4, title: title, emb: i % 53 == 0 ? null : HashEmbedder.vector(title)] as Map<String, Object>
        }
        def path = dir.resolve('docs.parquet')
        def type = MessageTypeParser.parseMessageType(
                "message docs { required int32 id; required int32 category; required binary title (UTF8); optional fixed_len_byte_array(${DIM * 4}) emb; }")
        def f = new SimpleGroupFactory(type)
        def w = ExampleParquetWriter.builder(new LocalOutputFile(path)).withConf(new PlainParquetConfiguration()).withType(type)
                .withDictionaryEncoding(false).withRowGroupSize(128 * 1024L).build()
        docs.each { d ->
            def g = f.newGroup().append('id', (int) d.id).append('category', (int) d.category).append('title', (String) d.title)
            if (d.emb != null) {
                def b = ByteBuffer.allocate(DIM * 4).order(ByteOrder.LITTLE_ENDIAN)
                ((float[]) d.emb).each { b.putFloat(it) }
                g.append('emb', Binary.fromConstantByteArray(b.array()))
            }
            w.write(g)
        }
        w.close()
        xolve.vectors.VectorIndex.build(path, 'emb', dir.resolve('docs_ivf'), lists: 16, seed: 3)
        sql = new XolveSql().table('docs', path).table('docs_ivf', dir.resolve('docs_ivf')).model('hash', new HashEmbedder())
    }

    static String array(float[] q) { 'ARRAY[' + q.collect { String.valueOf(it) }.join(', ') + ']' }

    /** ids and scores by brute force: the rows a filter keeps, scored, best first (ties by id), NULL vectors as nulls say */
    static List<List<Object>> expected(String metric, float[] q, int k, Closure<Boolean> keep, boolean descending = true, String nulls = 'last') {
        def kept = docs.findAll(keep)
        def scored = kept.findAll { it.emb != null }.collect { d ->
            float s = metric == 'cosine_distance' ? 1f - Vectors.similarity('cosine', ((float[]) d.emb).toList(), q)
                    : Vectors.similarity(metric, ((float[]) d.emb).toList(), q)
            [d.id, s] as List<Object>
        }.sort { a, b -> descending ? ((Float) b[1]) <=> ((Float) a[1]) ?: (a[0] <=> b[0]) : ((Float) a[1]) <=> ((Float) b[1]) ?: (a[0] <=> b[0]) }
        def nullRows = kept.findAll { it.emb == null }.collect { [it.id, null] as List<Object> }
        (nulls == 'first' ? nullRows + scored : scored + nullRows).take(k)
    }

    static void sameScores(List<List<Object>> want, List<List<Object>> got) {
        assertEquals(want.size(), got.size(), "rows: $got")
        want.eachWithIndex { List<Object> w, int i ->
            def g = got[i]
            if (w[1] == null) { assertNull(g[1], "row $i: $g"); return }
            assertEquals(((Number) w[1]).floatValue(), ((Number) g[1]).floatValue(), 1e-5f, "row $i: $w against $g")
            assertEquals(w[0], g[0], "row $i: $w against $g")
        }
    }

    @Test
    void eachMetricAgainstAnArrayLiteralFilteredTopK() {
        float[] q = HashEmbedder.vector('storm ocean')
        [COSINE_SIMILARITY: ['cosine', true], INNER_PRODUCT: ['dot', true], L2_DISTANCE: ['euclidean', false],
         COSINE_DISTANCE: ['cosine_distance', false]].each { String fn, List m ->
            String dir = m[1] ? 'DESC' : 'ASC'
            def r = sql.execute("SELECT id, $fn(emb, ${array(q)}) AS score FROM docs WHERE category = 2 ORDER BY score $dir NULLS LAST LIMIT 10",
                    new CpuBackend())
            sameScores(expected((String) m[0], q, 10, { it.category == 2 }, (boolean) m[1]), r.rows)
            assertTrue(r.profile.any { it.contains('TopK[10 by') }, r.profile.join('\n'))
        }
    }

    @Test
    void embedMakesTheQueryVectorOnceWhilePlanning() {
        def embedder = (HashEmbedder) sql.models.hash
        int before = embedder.seen.size()
        String q = "SELECT id, title, COSINE_SIMILARITY(emb, EMBED('snow mountain')) AS score FROM docs ORDER BY score DESC NULLS LAST LIMIT 5"
        def r = sql.execute(q, new CpuBackend())
        sameScores(expected('cosine', HashEmbedder.vector('snow mountain'), 5, { true }), r.rows.collect { [it[0], it[2]] })
        assertTrue(r.rows.every { ((String) it[1]).contains('snow') || ((String) it[1]).contains('mountain') }, r.rows.toString())
        assertEquals(before + 1, embedder.seen.size())
        sql.execute(q, new CpuBackend())                          // asked again: embedded already
        assertEquals(before + 1, embedder.seen.size())
        assertTrue(r.plan.calcitePlan.contains("EMBED('snow mountain')"), r.plan.calcitePlan)
    }

    @Test
    void nullVectorsGoWhereSqlPutsThem() {
        float[] q = HashEmbedder.vector('snow')
        // DESC puts NULLs first by default: the NULL vectors of category 1 come before the best scores
        def first = sql.execute("SELECT id, COSINE_SIMILARITY(emb, ${array(q)}) AS score FROM docs WHERE category = 1 ORDER BY score DESC LIMIT 8",
                new CpuBackend())
        def want = expected('cosine', q, 8, { it.category == 1 }, true, 'first')
        assertEquals(want.collect { it[1] == null }, first.rows.collect { it[1] == null })
        sameScores(want.findAll { it[1] != null }, first.rows.findAll { it[1] != null })
        // NULLS LAST with fewer scores than the limit: the NULL vectors fill it
        def last = sql.execute("SELECT id, COSINE_SIMILARITY(emb, ${array(q)}) AS score FROM docs WHERE id < 160 ORDER BY score DESC NULLS LAST LIMIT 200",
                new CpuBackend())
        def wantLast = expected('cosine', q, 200, { it.id < 160 })
        assertEquals(160, last.rows.size())
        assertEquals(wantLast.collect { it[1] == null }, last.rows.collect { it[1] == null })
        assertEquals(4, last.rows.count { it[1] == null })         // ids 0, 53, 106 and 159
        // and IS NOT NULL leaves them out
        def notNull = sql.execute("SELECT id, COSINE_SIMILARITY(emb, ${array(q)}) AS score FROM docs WHERE emb IS NOT NULL AND category = 1 ORDER BY score DESC LIMIT 8",
                new CpuBackend())
        sameScores(expected('cosine', q, 8, { it.category == 1 && it.emb != null }), notNull.rows)
    }

    @Test
    void aVectorParameterAndTheVectorItself() {
        float[] q = HashEmbedder.vector('desert sun')
        String bound = XolveSql.bind('SELECT id, emb, COSINE_SIMILARITY(emb, ?) AS score FROM docs WHERE id < ? ORDER BY score DESC NULLS LAST LIMIT 3', [q, 200])
        def r = sql.execute(bound, new CpuBackend())
        sameScores(expected('cosine', q, 3, { it.id < 200 }), r.rows.collect { [it[0], it[2]] })
        // the embedding comes back as a list of floats
        def d = docs.find { it.id == r.rows[0][0] }
        assertEquals(((float[]) d.emb).toList(), ((List) r.rows[0][1]).collect { ((Number) it).floatValue() })
        assertEquals([org.apache.calcite.sql.type.SqlTypeName.ARRAY, org.apache.calcite.sql.type.SqlTypeName.INTEGER],
                sql.parameterTypes('SELECT id FROM docs WHERE COSINE_SIMILARITY(emb, ?) > 0.5 AND id < ?'))
    }

    @Test
    void scoresInAFilterAndAGroupBy() {
        float[] q = HashEmbedder.vector('forest river')
        def r = sql.execute("SELECT category, COUNT(*) AS n FROM docs WHERE COSINE_SIMILARITY(emb, ${array(q)}) > 0.5 GROUP BY category",
                new CpuBackend())
        def want = docs.findAll { it.emb != null && Vectors.similarity('cosine', ((float[]) it.emb).toList(), q) > 0.5f }.countBy { it.category }
        assertEquals(want, r.rows.collectEntries { [(it[0]): ((Number) it[1]).intValue()] })
    }

    @Test
    void whatCantBeDoneIsRefusedWithTheReason() {
        [
            "SELECT id FROM docs WHERE COSINE_SIMILARITY(emb, emb) > 0.5": 'against a constant vector',
            "SELECT id FROM docs WHERE emb = ARRAY[1.0, 2.0]": 'read only by a similarity function',
            "SELECT id, COSINE_SIMILARITY(category, ARRAY[1.0]) AS s FROM docs": 'is not a vector column',
            "SELECT id, EMBED(title) AS e FROM docs": 'EMBED only as',
            "SELECT id, COSINE_SIMILARITY(emb, EMBED(title)) AS s FROM docs": 'must be a string literal',
            "SELECT id, COSINE_SIMILARITY(emb, EMBED('x', 'nobody')) AS s FROM docs": "no model 'nobody'",
        ].each { String q, String reason ->
            def e = assertThrows(RexToXolve.Refused, { sql.plan(q) }, q)
            assertTrue(e.message.contains(reason), "$q: ${e.message}")
        }
        def none = assertThrows(RexToXolve.Refused) {
            new XolveSql().table('docs', dir.resolve('docs.parquet')).plan("SELECT id, COSINE_SIMILARITY(emb, EMBED('x')) AS s FROM docs")
        }
        assertTrue(none.message.contains('no model (a TextEmbedder)'), none.message)
    }

    @Test
    void topKForAnyNumericOrderByLimit() {
        def r = sql.execute('SELECT id, category FROM docs WHERE category < 3 ORDER BY id DESC LIMIT 4', new CpuBackend())
        assertEquals(docs.findAll { it.category < 3 }*.id.sort().reverse().take(4), r.rows.collect { it[0] })
        assertTrue(r.plan.explain().contains('top 4 by id DESC'), r.plan.explain())
    }

    @Test
    void anApproximateTopKProbesTheIndex() {
        float[] q = HashEmbedder.vector('rain storm')
        String query = "SELECT id, title, COSINE_SIMILARITY_APPROXIMATE(emb, EMBED('rain storm'), 4) AS score FROM docs_ivf ORDER BY score DESC LIMIT 10"
        def plan = sql.plan(query)
        assertTrue(plan.explain().contains('vector index: probing 4 of 16 lists'), plan.explain())
        assertTrue(plan.query.files.size() <= 4, plan.query.files.toString())
        def r = sql.execute(query, new CpuBackend())
        // the scores are exact; recall is what the probe costs
        r.rows.each { row ->
            def d = docs.find { it.id == row[0] }
            assertEquals(Vectors.similarity('cosine', ((float[]) d.emb).toList(), q), ((Number) row[2]).floatValue(), 1e-5f)
        }
        def want = expected('cosine', q, 10, { true })*.getAt(0)
        double recall = r.rows.collect { it[0] }.intersect(want).size() / 10d
        println "SQL IVF: recall@10 $recall probing 4 of 16 lists"
        assertTrue(recall >= 0.8, "recall $recall")
        // a filter still applies, within the probed lists; and nprobe defaults to sqrt(lists)
        def filtered = sql.execute("SELECT id, COSINE_SIMILARITY_APPROXIMATE(emb, EMBED('rain storm')) AS score FROM docs_ivf WHERE category = 1 " +
                "ORDER BY score DESC LIMIT 5", new CpuBackend())
        assertTrue(filtered.rows.every { docs.find { d -> d.id == it[0] }.category == 1 })
        assertTrue(filtered.plan.explain().contains('probing 4 of 16 lists'), filtered.plan.explain())
        // the same table, exactly: every list read
        def exact = sql.execute("SELECT id, COSINE_SIMILARITY(emb, EMBED('rain storm')) AS score FROM docs_ivf ORDER BY score DESC NULLS LAST LIMIT 10", new CpuBackend())
        sameScores(expected('cosine', q, 10, { true }), exact.rows)
    }

    @Test
    void anApproximateSimilarityIsRefusedWhereNoIndexCanServeIt() {
        [
            "SELECT id FROM docs_ivf WHERE COSINE_SIMILARITY_APPROXIMATE(emb, EMBED('x')) > 0.5": 'only as the ORDER BY key',
            "SELECT id, COSINE_SIMILARITY_APPROXIMATE(emb, EMBED('x')) AS s FROM docs_ivf": 'only as the ORDER BY key of a LIMIT',
            "SELECT id, COSINE_SIMILARITY_APPROXIMATE(emb, EMBED('x')) AS s FROM docs ORDER BY s DESC LIMIT 3": 'has no vector index',
            "SELECT id, COSINE_SIMILARITY_APPROXIMATE(emb, EMBED('x')) AS s FROM docs_ivf ORDER BY s ASC LIMIT 3": 'best first (DESC)',
            "SELECT id, L2_DISTANCE_APPROXIMATE(emb, EMBED('x')) AS s FROM docs_ivf ORDER BY s ASC LIMIT 3": 'built for cosine, not euclidean',
            "SELECT id, COSINE_SIMILARITY_APPROXIMATE(emb, EMBED('x'), 0) AS s FROM docs_ivf ORDER BY s DESC LIMIT 3": 'nprobe of at least 1',
        ].each { String q, String reason ->
            def e = assertThrows(RexToXolve.Refused, { sql.plan(q) }, q)
            assertTrue(e.message.contains(reason), "$q: ${e.message}")
        }
    }
}
