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
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.parquet.column.ParquetProperties
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetWriter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import xolve.ops.ParquetScan
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/**
 * The page decoder against parquet-column's ColumnReader, cell by cell (bit patterns for floating
 * point), over files written every way that matters: data page v1 and v2, dictionary and plain,
 * dictionaries that overflow mid-chunk into plain pages, nulls, compression, small pages and row
 * groups, and batches that straddle all of those boundaries. v2 files also have DELTA-encoded
 * chunks, which must fall back to the ColumnReader within the same scan.
 */
class ParquetScanTest {
    @TempDir
    Path tmp

    static final def SCHEMA = MessageTypeParser.parseMessageType('''
        message t {
          required int32 id;
          optional float f;
          required float r;
          optional double d;
          optional int32 i;
          optional binary s (UTF8);
          required double rd;
        }''')

    @Test
    void pageDecoderMatchesColumnReader() {
        int rows = 50_000
        def variants = [
            [name: 'v1-dict', version: ParquetProperties.WriterVersion.PARQUET_1_0, dict: true, codec: CompressionCodecName.UNCOMPRESSED],
            [name: 'v1-plain', version: ParquetProperties.WriterVersion.PARQUET_1_0, dict: false, codec: CompressionCodecName.GZIP],
            [name: 'v2-dict', version: ParquetProperties.WriterVersion.PARQUET_2_0, dict: true, codec: CompressionCodecName.SNAPPY],
            [name: 'v2-plain', version: ParquetProperties.WriterVersion.PARQUET_2_0, dict: false, codec: CompressionCodecName.UNCOMPRESSED],
        ]
        variants.each { v ->
            Path file = write(tmp.resolve("${v.name}.parquet"), rows, v)
            def byPages = [] as Set
            [1000, 65536].each { int batch ->
                def expected = scanAll(file, false, batch, null)
                def actual = scanAll(file, true, batch, byPages)
                assert actual.size() == rows && expected.size() == rows
                for (int r = 0; r < rows; r++) {
                    assert actual[r] == expected[r], "${v.name} batch $batch row $r"
                }
            }
            assert byPages.contains('pages'), "${v.name}: the page decoder was never used"
        }
    }

    /**
     * Scan-wide string codes (StringCodes) over the same files: dictionary pages, plain pages after a
     * dictionary overflows, and plain-only files, by the page decoder and by ColumnReader. Each row's
     * code is -1 exactly when it is NULL, else names its own string, one code per distinct string.
     */
    @Test
    void stringCodesNameEachRowsString() {
        [[name: 'v1-dict', version: ParquetProperties.WriterVersion.PARQUET_1_0, dict: true, codec: CompressionCodecName.UNCOMPRESSED],
         [name: 'v2-plain', version: ParquetProperties.WriterVersion.PARQUET_2_0, dict: false, codec: CompressionCodecName.UNCOMPRESSED]].each { v ->
            Path file = write(tmp.resolve("codes-${v.name}.parquet"), 30_000, v)
            [true, false].each { boolean fast ->
                new RootAllocator().withCloseable { alloc ->
                    def scan = new ParquetScan([file], ['id', 's'], alloc, 4096)
                    scan.fastDecoder = fast
                    scan.codedColumns = ['s'] as Set
                    Map<String, Integer> codeOf = [:]
                    int rows = 0
                    try {
                        def b
                        while ((b = scan.next()) != null) {
                            def sv = (VarCharVector) b.vector('s')
                            def sc = b.stringCodes['s']
                            for (int r = 0; r < b.rowCount; r++, rows++) {
                                int code = sc.codes[r]
                                if (sv.isNull(r)) { assert code == -1, "${v.name} fast=$fast row $rows"; continue }
                                String str = new String(sv.get(r), 'UTF-8')
                                assert new String(sc.values[code], 'UTF-8') == str, "${v.name} fast=$fast row $rows"
                                assert codeOf.computeIfAbsent(str) { code } == code
                            }
                        }
                    } finally {
                        scan.close()
                    }
                    assert rows == 30_000
                    assert codeOf.values().toSet().size() == codeOf.size()   // one code per distinct string
                }
            }
        }
    }

    static Path write(Path file, int rows, Map v) {
        def random = new Random(7)
        def factory = new SimpleGroupFactory(SCHEMA)
        ParquetWriter<Group> w = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withConf(new PlainParquetConfiguration()).withType(SCHEMA)
                .withWriterVersion((ParquetProperties.WriterVersion) v.version)
                .withDictionaryEncoding((boolean) v.dict)
                .withDictionaryPageSize(8 * 1024)          // the random columns overflow it: dictionary, then plain pages
                .withPageSize(4 * 1024)
                .withRowGroupSize(256L * 1024)
                .withCompressionCodec((CompressionCodecName) v.codec)
                .build()
        try {
            for (int r = 0; r < rows; r++) {
                Group g = factory.newGroup().append('id', r)
                if (random.nextInt(7) != 0) g.append('f', (float) (random.nextInt(50) == 0 ? Float.NaN : random.nextInt(30) * 0.5f))
                g.append('r', (float) (random.nextFloat() * 1000f))
                if (r % 1000 >= 10) g.append('d', random.nextGaussian())    // nulls in runs
                if (random.nextBoolean()) g.append('i', random.nextInt(1 << 20) - (1 << 19))
                if (random.nextInt(5) != 0) g.append('s', random.nextInt(3) == 0 ? "s${random.nextInt(100000)}".toString() : ['a', 'bb', ''][random.nextInt(3)])
                g.append('rd', r % 3 == 0 ? -0.0d : r * 1.5d)
                w.write(g)
            }
        } finally {
            w.close()
        }
        file
    }

    /** every row as a list of comparable cells */
    static List<List> scanAll(Path file, boolean fast, int batchSize, Set decodedBy) {
        List<List> out = []
        new RootAllocator().withCloseable { alloc ->
            def scan = new ParquetScan([file], null, alloc, batchSize)
            scan.fastDecoder = fast
            try {
                def b
                while ((b = scan.next()) != null) {
                    decodedBy?.addAll(scan.decodedBy.values())
                    def vectors = scan.outputFields.keySet().collect { b.vector(it) }
                    for (int r = 0; r < b.rowCount; r++) out << vectors.collect { FieldVector fv -> cell(fv, r) }
                }
            } finally {
                scan.close()
            }
        }
        out
    }

    static Object cell(FieldVector v, int r) {
        if (v.isNull(r)) return null
        switch (v) {
            case Float4Vector: return 'f' + Float.floatToRawIntBits(((Float4Vector) v).get(r))
            case Float8Vector: return 'd' + Double.doubleToRawLongBits(((Float8Vector) v).get(r))
            case IntVector: return ((IntVector) v).get(r)
            default: return new String(((VarCharVector) v).get(r), 'UTF-8')
        }
    }
}
