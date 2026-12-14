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
package xolve.fluss

import org.apache.fluss.client.Connection
import org.apache.fluss.client.admin.OffsetSpec
import org.apache.fluss.client.table.scanner.ScanRecord
import org.apache.fluss.metadata.DatabaseDescriptor
import org.apache.fluss.metadata.Schema
import org.apache.fluss.metadata.TableDescriptor
import org.apache.fluss.metadata.TablePath
import org.apache.fluss.row.BinaryString
import org.apache.fluss.row.GenericRow
import org.apache.fluss.row.InternalRow
import org.apache.fluss.types.DataTypes

import java.time.Duration

/** A sales log table in Fluss, written through its append writer, and read back row by row for checking. */
class FlussSales {
    static final String DATABASE = 'shop'
    static final List<String> CATEGORIES = ['books', 'games', 'garden', 'kitchen', 'music']

    /** a log table (no primary key, ARROW log format by default), its rows from a fixed seed */
    static TablePath create(Connection c, String name, int rows, int buckets = 3, Map<String, String> properties = [:]) {
        def admin = c.admin
        admin.createDatabase(DATABASE, DatabaseDescriptor.EMPTY, true).get()
        def path = TablePath.of(DATABASE, name)
        def schema = Schema.newBuilder()
                .column('id', DataTypes.INT()).column('region', DataTypes.INT())
                .column('price', DataTypes.FLOAT()).column('qty', DataTypes.FLOAT())
                .column('lat', DataTypes.DOUBLE()).column('category', DataTypes.STRING())
                .column('placed', DataTypes.BIGINT())
                .build()
        admin.createTable(path, TableDescriptor.builder().schema(schema).distributedBy(buckets).properties(properties).build(), false).get()
        awaitLeaders(c, path, buckets)
        append(c, path, 0, rows)
        path
    }

    /** createTable returns while the buckets' leaders are still being elected; waits until each bucket answers */
    static void awaitLeaders(Connection c, TablePath path, int buckets) {
        long deadline = System.nanoTime() + 60_000_000_000L
        while (true) {
            try {
                c.admin.listOffsets(path, (0..<buckets).toList(), new OffsetSpec.LatestSpec()).all().get()
                return
            } catch (Exception e) {
                if (System.nanoTime() > deadline) throw e
                Thread.sleep(200)
            }
        }
    }

    /** rows [from, from + n), the same values for the same ids */
    static void append(Connection c, TablePath path, int from, int n) {
        c.getTable(path).withCloseable { t ->
            def writer = t.newAppend().createWriter()
            for (int id = from; id < from + n; id++) {
                def r = new Random(id)
                Float qty = r.nextDouble() < 0.1 ? null : (float) (1 + r.nextInt(20))
                String category = id % 97 == 0 ? null : CATEGORIES[r.nextInt(5)]
                writer.append(GenericRow.of(id, id % 8, (float) (1 + r.nextInt(20000) / 100f), qty,
                        50 + r.nextDouble() * 5, category == null ? null : BinaryString.fromString(category), (long) id * 1000))
            }
            writer.flush()
        }
    }

    /** the table's rows as Fluss's own row scanner returns them, up to the latest offsets */
    static List<Map<String, Object>> rows(Connection c, TablePath path) {
        def info = c.admin.getTableInfo(path).get()
        List<Integer> buckets = (0..<info.numBuckets).toList()
        Map<Integer, Long> ends = c.admin.listOffsets(path, buckets, new OffsetSpec.LatestSpec()).all().get()
        List<Map<String, Object>> out = []
        c.getTable(path).withCloseable { t ->
            def scanner = t.newScan().createLogScanner()
            Set<Integer> pending = buckets.findAll { ends[it] > 0 } as Set
            Map<Integer, Long> reached = [:]
            pending.each { scanner.subscribeFromBeginning(it) }
            while (pending) {
                def records = scanner.poll(Duration.ofSeconds(30))
                records.buckets().each { tb ->
                    records.records(tb).each { ScanRecord rec ->
                        reached[tb.bucket] = Math.max(reached[tb.bucket] ?: 0L, rec.logOffset() + 1)
                        if (rec.logOffset() < ends[tb.bucket]) out << toMap(rec.row)
                    }
                }
                done(records, pending, reached, ends, info.tableId)
            }
            scanner.close()
        }
        out
    }

    /** removes the buckets read up to their end offsets, by the records' offsets or Fluss's reported progress */
    static void done(def records, Set<Integer> pending, Map<Integer, Long> reached, Map<Integer, Long> ends, long tableId) {
        new ArrayList<Integer>(pending).each { int b ->
            Long consumed = records.consumedUpToOffset(new org.apache.fluss.metadata.TableBucket(tableId, b))
            if (consumed != null) reached[b] = Math.max(reached[b] ?: 0L, consumed)
            if ((reached[b] ?: 0L) >= ends[b]) pending.remove(b)
        }
        if (records.isEmpty() && pending) throw new IllegalStateException("no records for 30 s; bucket(s) $pending not read to the end")
    }

    static Map<String, Object> toMap(InternalRow r) {
        [id: r.getInt(0), region: r.getInt(1), price: r.getFloat(2), qty: r.isNullAt(3) ? null : r.getFloat(3),
         lat: r.getDouble(4), category: r.isNullAt(5) ? null : r.getString(5).toString(), placed: r.getLong(6)]
    }
}
