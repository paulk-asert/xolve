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
package xolve.kafka;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.storage.Converter;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * Kafka Connect values from Avro binary records with a schema agreed up front (the {@code schema}
 * setting, Avro's JSON form), as a schema registry would supply it. Flat records of int, long,
 * float, double, boolean and string fields, each optionally a union with null. For the demo: it
 * keeps the pipeline Apache-only (Kafka, Avro, Iceberg), where Avro in Kafka usually means a
 * registry's converter.
 */
public class AvroBinaryConverter implements Converter {
    private Schema avro;
    private org.apache.kafka.connect.data.Schema connect;
    private GenericDatumReader<GenericRecord> reader;
    private BinaryDecoder decoder;

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        Object schema = configs.get("schema");
        if (schema == null) throw new DataException("AvroBinaryConverter needs a schema setting (Avro's JSON form)");
        avro = new Schema.Parser().parse(schema.toString());
        reader = new GenericDatumReader<>(avro);
        connect = connectSchema(avro);
    }

    static org.apache.kafka.connect.data.Schema connectSchema(Schema record) {
        SchemaBuilder b = SchemaBuilder.struct().name(record.getFullName());
        for (Schema.Field f : record.getFields()) {
            Schema s = f.schema();
            boolean optional = false;
            if (s.getType() == Schema.Type.UNION) {
                List<Schema> types = s.getTypes();
                if (types.size() != 2 || types.stream().noneMatch(t -> t.getType() == Schema.Type.NULL))
                    throw new DataException("field " + f.name() + ": only a union with null is supported");
                optional = true;
                s = types.get(0).getType() == Schema.Type.NULL ? types.get(1) : types.get(0);
            }
            SchemaBuilder field;
            switch (s.getType()) {
                case INT: field = SchemaBuilder.int32(); break;
                case LONG: field = SchemaBuilder.int64(); break;
                case FLOAT: field = SchemaBuilder.float32(); break;
                case DOUBLE: field = SchemaBuilder.float64(); break;
                case BOOLEAN: field = SchemaBuilder.bool(); break;
                case STRING: field = SchemaBuilder.string(); break;
                default: throw new DataException("field " + f.name() + ": Avro type " + s.getType() + " isn't supported");
            }
            b.field(f.name(), optional ? field.optional().build() : field.build());
        }
        return b.build();
    }

    @Override
    public byte[] fromConnectData(String topic, org.apache.kafka.connect.data.Schema schema, Object value) {
        throw new UnsupportedOperationException("AvroBinaryConverter reads records only");
    }

    @Override
    public SchemaAndValue toConnectData(String topic, byte[] value) {
        if (value == null) return SchemaAndValue.NULL;
        try {
            decoder = DecoderFactory.get().binaryDecoder(value, decoder);
            GenericRecord r = reader.read(null, decoder);
            Struct s = new Struct(connect);
            for (Schema.Field f : avro.getFields()) {
                Object v = r.get(f.pos());
                s.put(f.name(), v instanceof CharSequence ? v.toString() : v);
            }
            return new SchemaAndValue(connect, s);
        } catch (IOException e) {
            throw new DataException("not an Avro record of " + avro.getFullName(), e);
        }
    }
}
