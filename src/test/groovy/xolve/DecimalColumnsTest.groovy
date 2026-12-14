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

import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xolve.exec.CpuBackend

import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.assertThrows

/** A DECIMAL column is whole units to the scan: a query that doesn't know their scale is refused, not given them. */
class DecimalColumnsTest {
    @TempDir
    Path dir

    @Test
    void theDslRefusesThem() {
        def file = dir.resolve('d.parquet')
        def type = MessageTypeParser.parseMessageType('message m { required int32 id; required int32 a (DECIMAL(5,2)); required int64 b (DECIMAL(12,2)); }')
        def factory = new SimpleGroupFactory(type)
        ExampleParquetWriter.builder(new LocalOutputFile(file)).withConf(new PlainParquetConfiguration()).withType(type).build().withCloseable { w ->
            (1..10).each { int i -> w.write(factory.newGroup().append('id', i).append('a', i * 100).append('b', i * 100L)) }
        }
        ['a', 'b'].each { String c ->
            def e = assertThrows(UnsupportedOperationException) { Query.parquet(file).project(x: "$c * 1").execute(new CpuBackend()) }
            assert e.message.contains('DECIMAL') && e.message.contains(c)
            e = assertThrows(UnsupportedOperationException) { Query.parquet(file).aggregate([], xolve.ops.HashAggregate.sum(c)).execute(new CpuBackend()) }
            assert e.message.contains('DECIMAL') && e.message.contains(c)
        }
        assertThrows(UnsupportedOperationException) { Query.parquet(file).execute(new CpuBackend()) }
        // a table format's column is the units only of a type with the same decimal places, and no fewer digits
        [[12, 2, null], [14, 2, null], [12, 3, 'is'], [10, 2, 'is']].each { int precision, int scale, String why ->
            def format = new xolve.io.FieldIdFormat([new xolve.io.FieldIdFormat.Column(1, 'b', 'decimal', "decimal($precision, $scale)", false, null, 0, precision, scale)], [b: 1], [(file): [:]])
            def read = { new org.apache.arrow.memory.RootAllocator().withCloseable { a -> new xolve.ops.ParquetScan([file], ['b'], a, 8, null, format).withCloseable { it.readUnits([b: scale]); it.next().vector('b').get(0) } } }
            if (why == null) assert read() == 100L
            else assert assertThrows(UnsupportedOperationException, read).message.contains("is decimal($precision, $scale) in the table but")
        }
        assert Query.parquet(file).project(id: 'id').execute(new CpuBackend()).rows.size() == 10
    }
}
