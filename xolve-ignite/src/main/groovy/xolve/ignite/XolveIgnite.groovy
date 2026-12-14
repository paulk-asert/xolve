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
package xolve.ignite

import groovy.transform.CompileStatic
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.ignite.Ignite
import org.apache.ignite.lang.IgniteCallable
import org.apache.ignite.resources.IgniteInstanceResource
import xolve.Query
import xolve.exec.CpuBackend
import xolve.memory.DeviceColumn
import xolve.ops.HashAggregate

import java.util.concurrent.Callable
import java.util.concurrent.Executors

/**
 * An Apache Ignite 2 cache of binary objects, queried by Xolve where its partitions are. Ignite sends
 * a job to each node that holds the cache; the job runs a Xolve query over the node's primary
 * partitions ({@link IgniteScan}) and returns a small result, which is merged here.
 * <pre>
 *   new XolveIgnite(ignite, 'sales', 'Sale').aggregate('price &gt; 20', ['region'], [['COUNT_STAR', null, 'n'], ['SUM', 'price', 'total']])
 * </pre>
 * Reads aren't transactional: a partition is scanned as it is, as Ignite's own scan queries do. If the
 * cluster changes while a query runs, so that a partition is read twice or not at all, the query fails.
 */
@CompileStatic
class XolveIgnite {
    final Ignite ignite
    final String cache, type
    final List<Field> fields = []
    /** the fields Xolve doesn't take yet, with their Ignite types */
    final List<String> skipped = []

    XolveIgnite(Ignite ignite, String cache, String type) {
        this.ignite = ignite
        this.cache = cache
        this.type = type
        def meta = ignite.binary().type(type)
        if (meta == null) throw new IllegalArgumentException("no objects of type '$type' have been stored".toString())
        meta.fieldNames().sort().each { String name ->
            switch (meta.fieldTypeName(name)) {
                case 'int': fields << DeviceColumn.int32(name); break
                case 'float': fields << DeviceColumn.float4(name); break
                case 'double': fields << DeviceColumn.float8(name); break
                case 'long': fields << new Field(name, new FieldType(true, new ArrowType.Int(64, true), null), null); break
                // java.util.Date and java.sql.Timestamp: moments, which Ignite's SQL shows as TIMESTAMPs in the node's time zone
                case 'Date': case 'Timestamp': fields << DeviceColumn.timestamp(name); break
                case 'String': fields << new Field(name, new FieldType(true, ArrowType.Utf8.INSTANCE, null), null); break
                default: skipped << "$name ${meta.fieldTypeName(name)}".toString()
            }
        }
    }

    /** what a node did: the partitions it read, and its part of the result */
    @CompileStatic
    static class Part implements Serializable {
        private static final long serialVersionUID = 1
        List<Integer> partitions
        Object value
        long nanos
    }

    /** runs a job on each node holding the cache, and checks that every partition was read exactly once */
    List<Part> onEachNode(IgniteCallable<Part> job) {
        def parts = ignite.compute(ignite.cluster().forDataNodes(cache)).broadcast(job).toList()
        def read = parts.collectMany { it.partitions }.sort()
        if (read != (0..<ignite.affinity(cache).partitions()).toList()) {
            throw new IllegalStateException("the cluster changed while the query ran: $cache's partitions weren't each read once")
        }
        parts
    }

    /** this node's primary partitions, dealt out to a number of threads */
    static List<List<Integer>> split(Ignite ignite, String cache, int threads) {
        def mine = ignite.affinity(cache).primaryPartitions(ignite.cluster().localNode()).toList()
        List<List<Integer>> out = (0..<threads).collect { (List<Integer>) [] }
        mine.eachWithIndex { int p, int i -> out[i % threads] << p }
        out
    }

    /** runs a body over each thread's partitions, in parallel */
    static <T> List<T> parallel(List<List<Integer>> splits, Closure<T> body) {
        def pool = Executors.newFixedThreadPool(splits.size())
        try {
            return pool.invokeAll(splits.collect { List<Integer> s -> ({ body.call(s) } as Callable<T>) }).collect { it.get() }
        } finally {
            pool.shutdown()
        }
    }

    /**
     * A GROUP BY, part on each node. {@code aggs} are [function, column, alias], the function one of
     * COUNT_STAR, COUNT, SUM, MIN, MAX and AVG.
     */
    List<Map<String, Object>> aggregate(String filter, List<String> keys, List<List<String>> aggs, int threads = 4, boolean bytes = true) {
        List<List<String>> parts = []
        aggs.each { List<String> a ->
            if (a[0] == 'AVG') parts.addAll([['SUM', a[1], a[2] + '$sum'], ['COUNT', a[1], a[2] + '$count']])
            else if (a[0] in ['COUNT_STAR', 'COUNT', 'SUM', 'MIN', 'MAX']) parts << a
            else throw new UnsupportedOperationException("${a[0]}: its parts can't be merged here")
        }
        def needed = new LinkedHashSet<String>(keys)
        needed.addAll(parts.collect { it[1] }.findAll { it != null })
        if (filter) needed.addAll(fields*.name.findAll { filter =~ /\b${java.util.regex.Pattern.quote(it)}\b/ })
        def unknown = needed - fields*.name
        if (unknown) throw new IllegalArgumentException("no such column(s) for Xolve: ${unknown.join(', ')}${skipped ? " (left out: ${skipped.join(', ')})" : ''}")
        def job = new AggregateJob(cache: cache, type: type, columns: new ArrayList<String>(needed), filter: filter, keys: keys, aggs: parts, threads: threads, bytes: bytes)

        Map<List<Object>, Map<String, Object>> groups = [:]
        onEachNode(job).each { Part p -> merge(groups, (List<Map<String, Object>>) p.value, keys, parts) }
        groups.values().collect { Map<String, Object> g ->
            Map<String, Object> row = [:]
            keys.each { row[it] = g[it] }
            aggs.each { List<String> a ->
                if (a[0] != 'AVG') { row[a[2]] = g[a[2]]; return }
                long n = ((Number) g[a[2] + '$count']).longValue()
                row[a[2]] = n == 0 ? null : ((Number) g[a[2] + '$sum']).doubleValue() / n
            }
            row
        } as List<Map<String, Object>>
    }

    static void merge(Map<List<Object>, Map<String, Object>> groups, List<Map<String, Object>> rows, List<String> keys, List<List<String>> aggs) {
        rows.each { Map<String, Object> r ->
            def key = keys.collect { r[it] }
            def g = groups[key]
            if (g == null) { groups[key] = new LinkedHashMap<>(r); return }
            aggs.each { List<String> a ->
                def x = g[a[2]], y = r[a[2]]
                if (x == null || y == null) { g[a[2]] = x == null ? y : x; return }      // not ?:, for which 0 is false
                switch (a[0]) {
                    case 'COUNT': case 'COUNT_STAR': g[a[2]] = ((Number) x).longValue() + ((Number) y).longValue(); break
                    case 'SUM': g[a[2]] = ((Number) x).doubleValue() + ((Number) y).doubleValue(); break
                    case 'MIN': g[a[2]] = ((Comparable) x) <= y ? x : y; break
                    case 'MAX': g[a[2]] = ((Comparable) x) >= y ? x : y; break
                }
            }
        }
    }

    @CompileStatic
    static class AggregateJob implements IgniteCallable<Part> {
        private static final long serialVersionUID = 1
        String cache, type, filter
        List<String> columns, keys
        List<List<String>> aggs
        int threads
        boolean bytes
        @IgniteInstanceResource
        private transient Ignite ignite

        Part call() {
            long start = System.nanoTime()
            def table = new XolveIgnite(ignite, cache, type)
            def fields = columns.collect { String c -> table.fields.find { it.name == c } }
            def splits = split(ignite, cache, threads)
            Map<List<Object>, Map<String, Object>> groups = [:]
            parallel(splits) { List<Integer> partitions ->
                def query = Query.from(new IgniteScan(ignite, cache, type, fields, partitions, 65536, bytes))
                if (filter) query = query.filter(filter)
                query.aggregate(keys, aggs.collect { new HashAggregate.Agg(HashAggregate.Fn.valueOf(it[0]), it[1], it[2]) } as HashAggregate.Agg[])
                        .execute(new CpuBackend()).rows
            }.each { List<Map<String, Object>> rows -> merge(groups, rows, keys, aggs) }
            new Part(partitions: splits.collectMany { it }, value: new ArrayList<>(groups.values()), nanos: System.nanoTime() - start)
        }
    }
}
