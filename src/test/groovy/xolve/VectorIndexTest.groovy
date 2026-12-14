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
import xolve.expr.Vectors
import xolve.vectors.VectorIndex
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Files
import java.nio.file.Path

import static xolve.ops.HashAggregate.count
import static org.junit.jupiter.api.Assertions.*

/**
 * An IVF index: the table clustered by k-means into list files, every row and column kept (the
 * directory is still a table, exact search over it the same as over the source); an approximate
 * search reads only the lists nearest the query. The vectors are clustered, as embeddings are.
 */
class VectorIndexTest {
    @TempDir
    static Path dir
    static final int DIM = 32, CENTRES = 20, PER = 600
    static List<Map<String, Object>> rows
    static float[][] centres
    static VectorIndex index

    @BeforeAll
    static void data() {
        def rnd = new Random(23)
        centres = new float[CENTRES][DIM]
        for (int c = 0; c < CENTRES; c++) for (int j = 0; j < DIM; j++) centres[c][j] = (float) rnd.nextGaussian()
        rows = []
        int id = 0
        for (int c = 0; c < CENTRES; c++) for (int i = 0; i < PER; i++) {
            float[] v = new float[DIM]
            for (int j = 0; j < DIM; j++) v[j] = (float) (centres[c][j] + 0.25 * rnd.nextGaussian())
            rows << ([id: id, category: id % 3, emb: id % 211 == 0 ? null : v] as Map<String, Object>)
            id++
        }
        Collections.shuffle(rows, rnd)
        VectorTest.write(dir.resolve('src.parquet'), rows.collect { r -> [id: r.id, category: r.category, emb: r.emb] as Map<String, Object> })
        index = VectorIndex.build(dir.resolve('src.parquet'), 'emb', dir.resolve('ivf'), lists: 40, seed: 5)
    }

    static List<Integer> exactTop(float[] q, int k, Closure<Boolean> keep = { true }) {
        rows.findAll { it.emb != null && keep(it) }.collect { [it.id, Vectors.similarity('cosine', ((float[]) it.emb).toList(), q)] }
                .sort { a, b -> (b[1] as Float) <=> (a[1] as Float) ?: (a[0] as Integer) <=> (b[0] as Integer) }.take(k).collect { (Integer) it[0] }
    }

    static List<Integer> search(Query q, float[] v, int k) {
        q.project(id: 'id', score: Vectors.cosine('emb', v)).topK(k, 'score').execute(new CpuBackend()).rows.collect { (Integer) it.id }
    }

    @Test
    void theIndexIsTheTableClusteredEveryRowKept() {
        assertEquals(40, index.lists)
        assertEquals((long) rows.size(), index.totalRows)
        // the description and centroids start with '_': the directory reads as the table
        def all = Query.parquet(dir.resolve('ivf')).aggregate([], count()).execute(new CpuBackend())
        assertEquals((long) rows.size(), ((Number) all.rows[0].count).longValue())
        assertTrue(Files.exists(dir.resolve('ivf').resolve(VectorIndex.DESCRIPTION)))
        // the vectors come back as written, NULLs included
        def back = Query.parquet(dir.resolve('ivf')).execute(new CpuBackend()).rows.collectEntries { [(it.id): it.emb] }
        rows.each { r ->
            if (r.emb == null) assertNull(back[r.id])
            else assertEquals(((float[]) r.emb).toList(), ((List) back[r.id]).collect { ((Number) it).floatValue() })
        }
        // and it opens again as it was built
        def reopened = VectorIndex.open(dir.resolve('ivf'))
        assertEquals(index.files, reopened.files)
        assertEquals(index.centroids*.toList(), reopened.centroids*.toList())
    }

    @Test
    void exactOverTheIndexIsExactOverTheSource() {
        float[] q = VectorTest.query(3)
        assertEquals(exactTop(q, 10), search(Query.parquet(dir.resolve('ivf')), q, 10))
        assertEquals(exactTop(q, 10), search(Query.parquet(dir.resolve('src.parquet')), q, 10))
    }

    @Test
    void probingFewListsFindsTheNeighboursOfAClusteredQuery() {
        double recall = 0
        long probed = 0
        int queries = 0
        for (int c = 0; c < CENTRES; c += 2) {
            def rnd = new Random(100 + c)
            float[] q = new float[DIM]
            for (int j = 0; j < DIM; j++) q[j] = (float) (centres[c][j] + 0.25 * rnd.nextGaussian())
            def want = exactTop(q, 10)
            def got = search(index.query(q, 4), q, 10)
            recall += (got.intersect(want).size() / 10d)
            probed += index.rowsProbed(q, 4)
            queries++
        }
        recall /= queries
        double read = probed / (double) (queries * rows.size())
        println String.format('IVF: recall@10 %.3f probing 4 of 40 lists, %.1f%% of the rows read', recall, 100 * read)
        assertTrue(recall >= 0.95, "recall $recall")
        assertTrue(read < 0.25, "read $read of the rows")
        // a filter still applies within the probed lists
        float[] q = centres[4]
        def filtered = index.query(q, 4).filter('category == 1').project(id: 'id', score: Vectors.cosine('emb', q)).topK(5, 'score')
                .execute(new CpuBackend()).rows.collect { (Integer) it.id }
        assertTrue(filtered.every { (int) it % 3 == 1 })
        assertEquals(exactTop(q, 5, { it.category == 1 }), filtered)
    }

    @Test
    void anIndexNeedsAnEmptyTargetAndAKnownMetric() {
        assertThrows(IllegalArgumentException) { VectorIndex.build(dir.resolve('src.parquet'), 'emb', dir.resolve('ivf')) }
        assertThrows(IllegalArgumentException) { VectorIndex.build(dir.resolve('src.parquet'), 'emb', dir.resolve('x'), metric: 'manhattan') }
    }
}
