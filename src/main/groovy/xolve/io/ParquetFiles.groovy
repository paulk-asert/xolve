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
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetWriter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.MessageTypeParser
import org.apache.parquet.schema.PrimitiveType

import java.nio.file.Files
import java.nio.file.Path

/** Writes rows (maps) to a local Parquet file, without Hadoop's Configuration. */
@CompileStatic
class ParquetFiles {
    static MessageType schema(String text) { MessageTypeParser.parseMessageType(text) }

    static Path write(Path file, MessageType schema, Iterator<Map<String, Object>> rows) {
        Files.createDirectories(file.parent)
        Files.deleteIfExists(file)
        def factory = new SimpleGroupFactory(schema)
        ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(32L * 1024 * 1024)
                .build()
        try {
            while (rows.hasNext()) {
                def row = rows.next()
                Group g = factory.newGroup()
                schema.fields.each { f ->
                    def v = row[f.name]
                    if (v == null) return
                    switch (f.asPrimitiveType().primitiveTypeName) {
                        case PrimitiveType.PrimitiveTypeName.FLOAT: g.append(f.name, ((Number) v).floatValue()); break
                        case PrimitiveType.PrimitiveTypeName.DOUBLE: g.append(f.name, ((Number) v).doubleValue()); break
                        case PrimitiveType.PrimitiveTypeName.INT32: g.append(f.name, ((Number) v).intValue()); break
                        case PrimitiveType.PrimitiveTypeName.INT64: g.append(f.name, ((Number) v).longValue()); break
                        default: g.append(f.name, v.toString())
                    }
                }
                writer.write(g)
            }
        } finally {
            writer.close()
        }
        file
    }
}
