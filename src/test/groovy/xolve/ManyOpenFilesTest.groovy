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

import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend
import xolve.io.ParquetBatchWriter
import xolve.io.SalesData

import java.nio.file.Path

/** What a table's partitions need of the Parquet writer: many files open at once, each taking little until it has much. */
class ManyOpenFilesTest {
    @TempDir
    Path dir

    @Test
    void filesOfOneThreadShareCompressors() {
        SalesData.write(dir.resolve('sales'), 3_000, 1)
        def all = Query.parquet(dir.resolve('sales')).execute(new CpuBackend()).rows
        ['snappy', 'zstd', 'gzip'].each { String codec ->
            def out = dir.resolve(codec)
            java.nio.file.Files.createDirectories(out)
            new RootAllocator().withCloseable { a ->
                Query.parquet(dir.resolve('sales')).build(new CpuBackend(), a).withCloseable { root ->
                    new ParquetBatchWriter.SharedCodecs().withCloseable { codecs ->
                        def files = (0..<20).collect { new ParquetBatchWriter(out.resolve("${it}.parquet"), root.outputFields, [compression: codec, codecs: codecs]) }
                        def b
                        while ((b = root.next()) != null) {
                            files.eachWithIndex { f, i ->
                                def rows = (0..<b.rowCount).findAll { it % 20 == i } as int[]
                                f.write(b, rows, rows.length)
                            }
                        }
                        files*.close()                  // one closing leaves the compressors for the rest
                    }
                }
            }
            assert Query.parquet(out).execute(new CpuBackend()).rows.sort { it.id } == all.sort { it.id }, codec
        }
    }

    @Test
    void aBufferGrowsAndLosesNothing() {
        def random = new Random(5)
        def got = new ByteArrayOutputStream(), want = new ByteArrayOutputStream()
        def out = new ParquetBatchWriter.GrowingBuffer(got, 5_000)
        3_000.times {
            byte[] bytes = new byte[random.nextInt(50) == 0 ? 4_990 + random.nextInt(20) : random.nextInt(700)]
            random.nextBytes(bytes)
            int from = bytes.length ? random.nextInt(bytes.length) : 0
            [out, want].each { it.write(bytes, from, bytes.length - from); it.write(bytes.length) }
            if (it % 500 == 0) { out.flush(); assert got.size() == want.size() }
        }
        out.close()
        assert Arrays.equals(got.toByteArray(), want.toByteArray())
    }
}
