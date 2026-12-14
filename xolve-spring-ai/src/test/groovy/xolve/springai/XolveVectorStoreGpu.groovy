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
package xolve.springai

import xolve.exec.CpuBackend
import xolve.exec.TornadoBackend
import org.springframework.ai.vectorstore.SearchRequest

import java.nio.file.Files

/** gradle :xolve-spring-ai:vectorStoreGpu: the store's searches on the device, the same documents and scores as on the CPU */
class XolveVectorStoreGpu {
    static void main(String[] args) {
        XolveVectorStoreTest.corpus()
        def dir = Files.createTempDirectory('xolve-store')
        def gpu = XolveVectorStore.builder(XolveVectorStoreTest.model, dir)
                .metadata(category: 'string', year: 'int', rating: 'double', published: 'boolean')
                .backend(new TornadoBackend(minCostForGpu: 0)).build()
        gpu.add(XolveVectorStoreTest.documents)
        // a store reads its directory's state when opened: open the CPU one on what the GPU one wrote
        def cpu = XolveVectorStore.builder(XolveVectorStoreTest.model, dir)
                .metadata(category: 'string', year: 'int', rating: 'double', published: 'boolean')
                .backend(new CpuBackend()).build()
        int n = 0
        XolveVectorStoreTest.QUERIES.each { String q ->
            XolveVectorStoreTest.FILTERS.each { f ->
                def b = SearchRequest.builder().query(q).topK(7)
                if (f != null) b.filterExpression(f)
                def r = b.build()
                def d = gpu.similaritySearch(r), c = cpu.similaritySearch(r)
                assert d*.id == c*.id: "$q $f: ${d*.id} vs ${c*.id}"
                d.eachWithIndex { doc, int i -> assert Math.abs(doc.score - c[i].score) < 1e-5 }
                n++
            }
        }
        println "$n searches on the device agree with the CPU"
    }
}
