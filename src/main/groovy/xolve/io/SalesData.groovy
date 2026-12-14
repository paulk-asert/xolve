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
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetWriter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.MessageTypeParser

import java.nio.file.Files
import java.nio.file.Path

/** Writes a synthetic sales data set as Parquet, deterministic for a given seed. */
@CompileStatic
class SalesData {
    static final MessageType SCHEMA = MessageTypeParser.parseMessageType('''
        message sales {
          required int32 id;
          required int32 region;
          required float price;
          optional float qty;
          required float tax;
          required binary category (UTF8);
          optional binary review (UTF8);
        }''')

    static final List<String> CATEGORIES = ['books', 'games', 'garden', 'kitchen', 'music', 'outdoor', 'toys']
    static final List<String> REVIEWS = ['Arrived quickly, works as described', 'Broke after a week',
                                         'Great value for money', 'Not what the picture showed', 'Would buy again']

    /** The rows, as maps, for a given seed: lets tests compute expected answers independently. */
    static Iterator<Map<String, Object>> rows(int count, long seed = 42, int firstId = 0) {
        def random = new Random(seed)
        int id = firstId
        new Iterator<Map<String, Object>>() {
            int produced = 0
            boolean hasNext() { produced < count }
            Map<String, Object> next() {
                produced++
                Map<String, Object> r = [id: id++, region: random.nextInt(8),
                        price: (float) (1 + random.nextInt(20000) / 100.0d),
                        tax: (float) (random.nextInt(4) * 0.05d),
                        category: CATEGORIES[random.nextInt(CATEGORIES.size())]] as Map<String, Object>
                r.qty = random.nextInt(10) != 0 ? (Object) (float) (1 + random.nextInt(20)) : null   // ~10% null
                r.review = random.nextInt(1000) == 0 ? REVIEWS[random.nextInt(REVIEWS.size())] : null
                r
            }
        }
    }

    /**
     * Writes {@code files} files of {@code rowsPerFile} rows; file f uses seed {@code seed + f}. Row
     * groups hold about {@code rowGroupBytes} (uncompressed) each.
     */
    static List<Path> write(Path dir, int rowsPerFile, int files = 1, long seed = 42, long rowGroupBytes = 32L * 1024 * 1024) {
        Files.createDirectories(dir)
        def factory = new SimpleGroupFactory(SCHEMA)
        (0..<files).collect { int f ->
            def path = dir.resolve(String.format('part-%05d.parquet', f))
            Files.deleteIfExists(path)
            ParquetWriter writer = ExampleParquetWriter.builder(new LocalOutputFile(path))
                    .withConf(new PlainParquetConfiguration())
                    .withType(SCHEMA)
                    .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                    .withRowGroupSize(rowGroupBytes)
                    .build()
            try {
                def it = rows(rowsPerFile, seed + f, f * rowsPerFile)
                while (it.hasNext()) {
                    def r = it.next()
                    def g = factory.newGroup()
                            .append('id', (int) r.id)
                            .append('region', (int) r.region)
                            .append('price', (float) r.price)
                            .append('tax', (float) r.tax)
                            .append('category', (String) r.category)
                    if (r.qty != null) g.append('qty', (float) r.qty)
                    if (r.review != null) g.append('review', (String) r.review)
                    writer.write(g)
                }
            } finally {
                writer.close()
            }
            path
        }
    }
}
