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

import xolve.ai.TextEmbedder
import xolve.exec.CpuBackend
import xolve.expr.Vectors
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/**
 * Query.embed: a string column's embeddings into a vector column, for the selected rows only,
 * NULL for NULL texts, and read by a similarity kernel in the same query.
 */
class EmbedTest {
    @TempDir
    static Path dir
    static List<Map<String, Object>> rows

    /** deterministic: a text's vector is its length and its first two characters, as floats */
    static class FakeEmbedder implements TextEmbedder {
        int calls, texts
        String getName() { 'fake' }
        int getDimensions() { 3 }
        List<float[]> embed(List<String> ts) {
            calls++
            texts += ts.size()
            ts.collect { String t -> t == null ? null : [t.length(), (int) t.charAt(0), (int) t.charAt(1)] as float[] }
        }
    }

    @BeforeAll
    static void data() {
        SalesData.write(dir, 20_000, 1, 3, 64 * 1024)
        rows = SalesData.rows(20_000, 3, 0).toList()
    }

    @Test
    void embedsTheSelectedRowsIntoAVectorColumn() {
        def model = new FakeEmbedder()
        def r = Query.parquet(dir).filter('price > 190').embed('v', 'review', model).project(id: 'id', review: 'review', v: 'v')
                .execute(new CpuBackend())
        def want = rows.findAll { (it.price as float) > 190 }
        assert r.rows.size() == want.size()
        def byId = want.collectEntries { [it.id, it] }
        r.rows.each { Map row ->
            String text = byId[row.id].review
            if (text == null) assert row.v == null
            else assert (row.v as List<Float>) == [(float) text.length(), (float) text.charAt(0), (float) text.charAt(1)]
        }
        // only the filtered rows' texts reach the model
        assert model.texts == want.count { it.review != null }
        assert r.outputFields.v.type.toString().contains('FixedSizeList')
    }

    @Test
    void aSimilarityKernelReadsTheEmbeddings() {
        float[] q = [20f, 66f, 114f] as float[]     // 'Br...': near 'Broke after a week'
        def r = Query.parquet(dir).filter('review != null').embed('v', 'review', new FakeEmbedder())
                .project(id: 'id', review: 'review', score: Vectors.cosine('v', q)).execute(new CpuBackend())
        assert r.rows && r.rows.every { it.score != null }
        def best = r.rows.max { it.score as double }
        assert best.review == 'Broke after a week'
    }
}
