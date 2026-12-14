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
package xolve.kafka

import org.apache.kafka.connect.data.Schema
import org.apache.kafka.connect.data.Struct
import org.junit.jupiter.api.Test

/** Avro binary records become Connect structs, nulls and all. */
class AvroBinaryConverterTest {
    @Test
    void avroRecordsBecomeStructs() {
        def converter = new AvroBinaryConverter()
        converter.configure([schema: KafkaIcebergDemo.SCHEMA.toString()], false)
        def codec = new KafkaIcebergDemo.AvroSales()
        def row = [id: 7, region: 3, price: 12.5f, qty: null, tax: 0.05f, category: 'toys', review: 'Great value for money']
        def sv = converter.toConnectData('sales', codec.encode(row))
        Struct s = (Struct) sv.value()
        assert sv.schema().field('qty').schema().optional && sv.schema().field('price').schema().type() == Schema.Type.FLOAT32
        assert [s.get('id'), s.get('region'), s.get('price'), s.get('qty'), s.get('tax'), s.get('category'), s.get('review')] ==
                [7, 3, 12.5f, null, 0.05f, 'toys', 'Great value for money']
        assert converter.toConnectData('sales', null).value() == null
    }
}
