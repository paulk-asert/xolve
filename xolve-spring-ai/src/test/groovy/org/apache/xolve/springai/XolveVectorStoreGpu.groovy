package org.apache.xolve.springai

import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.exec.TornadoBackend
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
