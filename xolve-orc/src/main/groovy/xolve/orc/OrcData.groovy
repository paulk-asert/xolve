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
package xolve.orc

import groovy.transform.CompileStatic
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector
import org.apache.orc.CompressionKind
import org.apache.orc.OrcFile
import org.apache.orc.TypeDescription
import xolve.ai.TransactionData
import xolve.io.SalesData

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path

/** The demo data sets as ORC files: the same rows as SalesData's and TransactionData's Parquet files. */
@CompileStatic
class OrcData {
    static final String SALES = 'struct<id:int,region:int,price:float,qty:float,tax:float,category:string,review:string>'
    static final String TRANSACTIONS = 'struct<id:int,region:int,amount:float,hour_of_day:int,distance:float,' +
            'merchant_risk:float,txns_24h:int,account_age:float,fraud:int>'

    /** rows (maps) as one ORC file, uncompressed (as the Parquet files), stripes of about stripeBytes */
    static Path write(Path file, String schema, Iterator<Map<String, Object>> rows, long stripeBytes = 64L * 1024 * 1024) {
        Files.deleteIfExists(file)
        def type = TypeDescription.fromString(schema)
        def writer = OrcFile.createWriter(new org.apache.hadoop.fs.Path(file.toAbsolutePath().toUri()),
                OrcFile.writerOptions(OrcScan.CONF).setSchema(type).compress(CompressionKind.NONE).stripeSize(stripeBytes))
        def batch = type.createRowBatch()
        List<String> names = type.fieldNames
        try {
            while (rows.hasNext()) {
                def row = rows.next()
                int r = batch.size++
                for (int c = 0; c < names.size(); c++) set(batch.cols[c], r, row[names[c]])
                if (batch.size == batch.maxSize) {
                    writer.addRowBatch(batch)
                    batch.reset()
                }
            }
            if (batch.size > 0) writer.addRowBatch(batch)
        } finally {
            writer.close()
        }
        file
    }

    private static void set(ColumnVector cv, int r, Object v) {
        if (v == null) {
            cv.noNulls = false
            cv.isNull[r] = true
            return
        }
        cv.isNull[r] = false
        if (cv instanceof LongColumnVector) ((LongColumnVector) cv).vector[r] = ((Number) v).longValue()
        else if (cv instanceof DoubleColumnVector) ((DoubleColumnVector) cv).vector[r] = ((Number) v).doubleValue()
        else ((BytesColumnVector) cv).setVal(r, v.toString().getBytes(StandardCharsets.UTF_8))
    }

    /** SalesData.write's rows, file f with seed seed + f, as ORC */
    static List<Path> sales(Path dir, int rowsPerFile, int files = 1, long seed = 42, long stripeBytes = 64L * 1024 * 1024) {
        Files.createDirectories(dir)
        (0..<files).collect { int f ->
            write(dir.resolve(String.format('part-%05d.orc', f)), SALES, SalesData.rows(rowsPerFile, seed + f, f * rowsPerFile), stripeBytes)
        }
    }

    /** TransactionData.write's rows, as ORC */
    static List<Path> transactions(Path dir, int rowsPerFile, int files = 1, long seed = 42, long stripeBytes = 64L * 1024 * 1024) {
        Files.createDirectories(dir)
        (0..<files).collect { int f ->
            write(dir.resolve(String.format('part-%05d.orc', f)), TRANSACTIONS, TransactionData.rows(rowsPerFile, seed + f, f * rowsPerFile), stripeBytes)
        }
    }
}
