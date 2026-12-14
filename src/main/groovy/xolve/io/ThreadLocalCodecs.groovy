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
package xolve.io

import groovy.transform.CompileStatic
import org.apache.parquet.bytes.BytesInput
import org.apache.parquet.compression.CompressionCodecFactory
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.hadoop.CodecFactory
import org.apache.parquet.hadoop.metadata.CompressionCodecName

import java.nio.ByteBuffer
import java.util.concurrent.CopyOnWriteArrayList

/**
 * Parquet's CodecFactory keeps one decompressor per codec, which is not thread-safe, and pages
 * are decompressed lazily, when a column reads them. The scan decodes columns on several threads,
 * so each thread gets its own factory. A file reader's close doesn't release them: the scan does,
 * once every page it read has been decoded.
 */
@CompileStatic
class ThreadLocalCodecs implements CompressionCodecFactory {
    private final List<CodecFactory> all = new CopyOnWriteArrayList<>()
    private final ThreadLocal<CodecFactory> local = ThreadLocal.withInitial {
        def f = new CodecFactory(new PlainParquetConfiguration(), 64 * 1024)
        all << f
        f
    }

    BytesInputCompressor getCompressor(CompressionCodecName codec) {
        throw new UnsupportedOperationException('read only')
    }

    BytesInputDecompressor getDecompressor(CompressionCodecName codec) {
        new BytesInputDecompressor() {
            BytesInput decompress(BytesInput bytes, int size) throws IOException {
                // materialize now, on this thread, while its decompressor is not in use elsewhere
                BytesInput.from(local.get().getDecompressor(codec).decompress(bytes, size).toByteArray())
            }

            void decompress(ByteBuffer input, int compressedSize, ByteBuffer output, int decompressedSize) throws IOException {
                local.get().getDecompressor(codec).decompress(input, compressedSize, output, decompressedSize)
            }

            void release() {}
        }
    }

    /** called by each file reader's close: the scan releases the factories itself */
    void release() {}

    void releaseAll() {
        all.each { it.release() }
        all.clear()
    }
}
