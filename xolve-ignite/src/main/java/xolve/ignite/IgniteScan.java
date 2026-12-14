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
package xolve.ignite;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.reflect.Method;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Date;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import javax.cache.Cache;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.binary.BinaryField;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.internal.binary.BinaryObjectImpl;
import xolve.memory.DeviceBatch;
import xolve.memory.DeviceColumn;
import xolve.ops.Operator;

/**
 * Some partitions of a cache, held by this node, as Xolve batches. Ignite stores rows: each entry is
 * a binary object, its fields one after the other with a table of offsets at its end, so this is
 * where rows become columns.
 * <p>
 * Two ways to read a field. Through Ignite's public API ({@link BinaryField#value}) every number is
 * boxed. Reading the object's bytes avoids that: the offset table gives each field's position. The
 * byte layout is internal to Ignite (the classes come from its {@code internal} packages).
 */
public final class IgniteScan implements Operator {
    // Ignite's binary layout: GridBinaryMarshaller and BinaryUtils
    private static final int FLAGS_POS = 2, SCHEMA_ID_POS = 16, FOOTER_OFFSET_POS = 20;
    private static final int FLAG_OFFSET_ONE_BYTE = 0x0008, FLAG_OFFSET_TWO_BYTES = 0x0010, FLAG_COMPACT_FOOTER = 0x0020;
    private static final byte INT = 3, LONG = 4, FLOAT = 5, DOUBLE = 6, STRING = 9, DATE = 11, TIMESTAMP = 33, NULL = 101;
    /** when java.sql.Timestamp changes calendar, 15 October 1582: before it, it is asked itself */
    private static final long GREGORIAN = -12219292800000L + 86400000L;
    private static final VarHandle INT_LE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle SHORT_LE = MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);

    private final IgniteCache<Object, BinaryObject> cache;
    private final Iterator<Integer> partitions;
    private final boolean bytes;
    private final int batchSize;
    private final Map<String, Field> fields = new LinkedHashMap<>();
    private final BinaryField[] binary;
    private final DeviceColumn[] device;
    private final VarCharVector[] strings;
    private final BigIntVector[] longs;
    private final TimeZone zone = TimeZone.getDefault();
    private final byte[] types;
    private final BufferAllocator allocator = new RootAllocator();
    private final DeviceBatch batch;
    private final Operator.Stats stats = new Operator.Stats("IgniteScan");
    private QueryCursor<Cache.Entry<Object, BinaryObject>> cursor;
    private Iterator<Cache.Entry<Object, BinaryObject>> rows;
    // the fields' places in the offset table, for the schema last seen
    private int schemaId;
    private int[] orders;

    /** @param bytes read the objects' bytes, rather than each field through Ignite's public API */
    public IgniteScan(Ignite ignite, String cacheName, String typeName, List<Field> columns, List<Integer> partitions, int batchSize, boolean bytes) {
        this.cache = ignite.<Object, Object>cache(cacheName).withKeepBinary();
        this.partitions = partitions.iterator();
        this.bytes = bytes;
        this.batchSize = (batchSize + 7) & ~7;              // device columns hold a multiple of 8 rows
        int n = columns.size();
        binary = new BinaryField[n];
        device = new DeviceColumn[n];
        strings = new VarCharVector[n];
        longs = new BigIntVector[n];
        types = new byte[n];
        batch = new DeviceBatch(this.batchSize);
        var type = ignite.binary().type(typeName);
        for (int i = 0; i < n; i++) {
            Field f = columns.get(i);
            fields.put(f.getName(), f);
            binary[i] = type.field(f.getName());
            if (DeviceColumn.supports(f.getType())) {
                device[i] = batch.addDevice(new DeviceColumn(allocator, f, this.batchSize));
                types[i] = device[i].isFloat() ? FLOAT : device[i].isDouble() ? DOUBLE : DeviceColumn.isTimestamp(f.getType()) ? TIMESTAMP : INT;
            } else if (f.getType() instanceof ArrowType.Int) {   // a long: on the host
                longs[i] = new BigIntVector(f, allocator);
                longs[i].allocateNew(this.batchSize);
                batch.addVector(longs[i]);
                types[i] = LONG;
            } else {
                strings[i] = new VarCharVector(f, allocator);
                strings[i].allocateNew(this.batchSize * 16L, this.batchSize);
                batch.addVector(strings[i]);
                types[i] = STRING;
            }
        }
        stats.setDetail(cacheName + ", " + partitions.size() + " partition(s)");
    }

    @Override public Map<String, Field> getOutputFields() { return fields; }

    @Override public Operator.Stats getStats() { return stats; }

    @Override public List<Operator> getChildren() { return new ArrayList<>(); }

    @Override public DeviceBatch next() {
        long start = System.nanoTime();
        int n = 0;
        while (n < batchSize) {
            if (rows == null || !rows.hasNext()) {
                if (cursor != null) cursor.close();
                cursor = null;
                rows = null;
                if (!partitions.hasNext()) break;
                cursor = cache.query(new ScanQuery<Object, BinaryObject>().setPartition(partitions.next()).setLocal(true));
                rows = cursor.iterator();
                continue;
            }
            BinaryObject o = rows.next().getValue();
            if (bytes && o instanceof BinaryObjectImpl b && b.bytes() != null) decode(b, n); else copy(o, n);
            n++;
        }
        if (n == 0) return null;
        batch.setRowCount(n);
        stats.setBatches(stats.getBatches() + 1);
        stats.setRowsOut(stats.getRowsOut() + n);
        stats.setNanos(stats.getNanos() + System.nanoTime() - start);
        return batch;
    }

    private void copy(BinaryObject o, int row) {
        for (int i = 0; i < binary.length; i++) {
            Object v = binary[i].value(o);
            if (v == null) setNull(i, row);
            else if (types[i] == TIMESTAMP) {
                // a Date has milliseconds only; a Timestamp's getTime() has them too, and getNanos() the whole fraction
                device[i].setLong(row, micros(i, ((Date) v).getTime(), v instanceof Timestamp t ? t.getNanos() % 1_000_000 : 0));
            } else if (device[i] != null) device[i].setNumber(row, (Number) v);
            else if (longs[i] != null) longs[i].set(row, (Long) v);
            else strings[i].setSafe(row, ((String) v).getBytes(StandardCharsets.UTF_8));
        }
    }

    private void decode(BinaryObjectImpl o, int row) {
        byte[] b = o.bytes();
        int start = o.start();
        int schema = (int) INT_LE.get(b, start + SCHEMA_ID_POS);
        if (orders == null || schema != schemaId) {
            orders = new int[binary.length];
            for (int i = 0; i < orders.length; i++) orders[i] = order(binary[i], o);
            schemaId = schema;
        }
        int flags = (short) SHORT_LE.get(b, start + FLAGS_POS);
        int footer = start + (int) INT_LE.get(b, start + FOOTER_OFFSET_POS);
        int idBytes = (flags & FLAG_COMPACT_FOOTER) != 0 ? 0 : 4;
        int width = (flags & FLAG_OFFSET_ONE_BYTE) != 0 ? 1 : (flags & FLAG_OFFSET_TWO_BYTES) != 0 ? 2 : 4;
        for (int i = 0; i < orders.length; i++) {
            DeviceColumn col = device[i];
            if (orders[i] < 0) {                            // the object was written without this field
                setNull(i, row);
                continue;
            }
            int at = footer + orders[i] * (idBytes + width) + idBytes;
            int pos = start + (width == 1 ? b[at] & 0xff : width == 2 ? (short) SHORT_LE.get(b, at) & 0xffff : (int) INT_LE.get(b, at));
            byte type = b[pos];
            if (type == NULL) {
                setNull(i, row);
            } else if (type != types[i] && !(type == DATE && types[i] == TIMESTAMP)) {
                throw new IllegalStateException(binary[i].name() + ": Ignite type code " + type + ", expected " + types[i]);
            } else if (type == FLOAT) {
                col.setFloat(row, Float.intBitsToFloat((int) INT_LE.get(b, pos + 1)));
            } else if (type == INT) {
                col.setInt(row, (int) INT_LE.get(b, pos + 1));
            } else if (type == DOUBLE) {
                col.setDouble(row, Double.longBitsToDouble((long) LONG_LE.get(b, pos + 1)));
            } else if (type == LONG) {
                longs[i].set(row, (long) LONG_LE.get(b, pos + 1));
            } else if (type == TIMESTAMP || type == DATE) {     // milliseconds, then a TIMESTAMP's nanoseconds within one
                col.setLong(row, micros(i, (long) LONG_LE.get(b, pos + 1), type == DATE ? 0 : (int) INT_LE.get(b, pos + 9)));
            } else {
                strings[i].setSafe(row, b, pos + 5, (int) INT_LE.get(b, pos + 1));
            }
        }
    }

    private void setNull(int i, int row) {
        if (device[i] != null) device[i].setNull(row);
        else if (longs[i] != null) longs[i].setNull(row);
        else strings[i].setNull(row);
    }

    /** a moment as the date and time it is in this JVM's time zone, as java.sql.Timestamp and Ignite's SQL have it */
    private long micros(int i, long millis, int nanos) {
        if (nanos % 1000 != 0) {
            throw new UnsupportedOperationException(binary[i].name() + ": a Timestamp with " + nanos + " ns within a millisecond: finer than the microseconds Xolve computes with");
        }
        long local = millis >= GREGORIAN ? millis + zone.getOffset(millis) : new Timestamp(millis).toLocalDateTime().toInstant(ZoneOffset.UTC).toEpochMilli();
        return Math.addExact(Math.multiplyExact(local, 1000L), nanos / 1000);
    }

    /** the field's place in the offset table; BinaryFieldImpl isn't public, and this runs once per schema */
    private static int order(BinaryField field, BinaryObjectImpl o) {
        try {
            for (Method m : field.getClass().getMethods()) {
                if (!m.getName().equals("fieldOrder")) continue;
                m.setAccessible(true);
                return (int) m.invoke(field, o);
            }
            throw new IllegalStateException("this version of Ignite has no BinaryFieldImpl.fieldOrder: read the fields through the public API");
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override public void close() {
        if (cursor != null) cursor.close();
        batch.close();
        allocator.close();
    }
}
