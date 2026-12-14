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
package xolve.vectors

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import org.apache.arrow.vector.types.pojo.Field
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.MessageTypeParser
import xolve.Query
import xolve.exec.Backend
import xolve.expr.Cmp
import xolve.expr.Col
import xolve.expr.Expr
import xolve.expr.IsNull
import xolve.expr.Lit
import xolve.expr.Vectors
import xolve.memory.DeviceColumn
import xolve.ops.JoinTable

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption

/**
 * Documents with embeddings in a directory of Parquet files, searched by one Xolve query: a
 * metadata filter and the cosine similarity fused in a kernel (CPU or GPU), a threshold, the best k.
 * What vector store adapters (Spring AI's VectorStore, LangChain4j's EmbeddingStore) put their own
 * API and filter language over.
 * <p>
 * Each {@code add} writes a file: an internal row id, the id, the text and metadata (as JSON), one
 * column per declared filterable field (INT, DOUBLE, BOOLEAN as 0/1, STRING dictionary-coded to an
 * INT, so equality and IN run in kernels), and the embedding (a float32 vector). {@code state.json}
 * keeps ids, deleted rows and the dictionaries. Deleting, or adding an id again, marks the old row
 * deleted; searches leave deleted rows out with an anti join. One writer per directory: a table reads
 * the state when it is opened.
 */
@CompileStatic
class VectorTable {
    static final List<String> FIELD_TYPES = ['int', 'double', 'boolean', 'string']

    final Path directory
    final Map<String, String> fields
    final Backend backend
    private final Object lock = new Object()
    private State state

    @CompileStatic
    static class Entry {
        String id
        String text
        Map<String, Object> metadata = [:]
        float[] embedding
    }

    @CompileStatic
    static class Match {
        String id
        String text
        Map<String, Object> metadata
        double cosine
        /** the stored embedding, when the search asked for it */
        float[] embedding
    }

    @CompileStatic
    static class State {
        int nextRow = 0
        int parts = 0
        int dimensions = 0
        Map<String, Integer> rows = [:]
        Set<Integer> deleted = new TreeSet<>()
        Map<String, Map<String, Integer>> codes = [:]
    }

    VectorTable(Path directory, Map<String, String> fields, Backend backend) {
        fields.each { String k, String t ->
            if (!(t in FIELD_TYPES)) throw new IllegalArgumentException("metadata field $k: type $t, not one of $FIELD_TYPES")
            if (!(k ==~ /[A-Za-z_][A-Za-z0-9_]*/)) throw new IllegalArgumentException("metadata field '$k': a name of letters, digits and _")
        }
        this.directory = directory
        this.fields = new LinkedHashMap<>(fields)
        this.backend = backend
        Files.createDirectories(directory)
        state = load()
    }

    int getDimensions() { state.dimensions }

    boolean contains(String id) { synchronized (lock) { state.rows.containsKey(id) } }

    // ---- writing

    void add(List<Entry> entries) {
        if (!entries) return
        synchronized (lock) {
            if (state.dimensions == 0) state.dimensions = entries[0].embedding.length
            entries.each { if (it.embedding.length != state.dimensions) throw new IllegalArgumentException("an embedding of ${it.embedding.length} dimensions, the store's are ${state.dimensions}") }
            def part = directory.resolve(String.format('part-%06d.parquet', state.parts++))
            def schema = schema()
            def factory = new SimpleGroupFactory(schema)
            def tmp = part.resolveSibling(".${part.fileName}.inprogress")
            def writer = ExampleParquetWriter.builder(new LocalOutputFile(tmp)).withConf(new PlainParquetConfiguration())
                    .withType(schema).withDictionaryEncoding('embedding', false).build()
            try {
                entries.each { Entry e ->
                    Integer old = state.rows[e.id]
                    if (old != null) state.deleted << old              // the same id again replaces it
                    int row = state.nextRow++
                    state.rows[e.id] = row
                    writer.write(group(factory, row, e))
                }
            } finally {
                writer.close()
            }
            Files.move(tmp, part, StandardCopyOption.ATOMIC_MOVE)
            save()
        }
    }

    private MessageType schema() {
        def cols = ['required int32 row;', 'required binary id (UTF8);', 'optional binary content (UTF8);', 'optional binary metadata (UTF8);']
        fields.each { String k, String t -> cols << "optional ${t == 'double' ? 'double' : 'int32'} m_$k;".toString() }
        cols << "required fixed_len_byte_array(${state.dimensions * 4}) embedding;".toString()
        MessageTypeParser.parseMessageType("message documents { ${cols.join(' ')} }")
    }

    private Group group(SimpleGroupFactory factory, int row, Entry e) {
        def g = factory.newGroup().append('row', row).append('id', e.id)
        if (e.text != null) g.append('content', e.text)
        g.append('metadata', JsonOutput.toJson(e.metadata ?: [:]))
        fields.each { String k, String t ->
            def v = e.metadata?.get(k)
            if (v == null) return
            String c = "m_$k".toString()
            switch (t) {
                case 'double': g.append(c, ((Number) v).doubleValue()); break
                case 'int': g.append(c, ((Number) v).intValue()); break
                case 'boolean': g.append(c, ((Boolean) v) ? 1 : 0); break
                default: g.append(c, code(k, v.toString(), true))
            }
        }
        def b = ByteBuffer.allocate(e.embedding.length * 4).order(ByteOrder.LITTLE_ENDIAN)
        for (float x : e.embedding) b.putFloat(x)
        g.append('embedding', Binary.fromConstantByteArray(b.array()))
        g
    }

    private int code(String field, String value, boolean add) {
        def codes = state.codes.computeIfAbsent(field) { new LinkedHashMap<String, Integer>() }
        Integer c = codes[value]
        if (c == null && add) { c = codes.size(); codes[value] = c }
        c == null ? -1 : c
    }

    void delete(Collection<String> ids) {
        synchronized (lock) {
            ids.each { String id -> Integer row = state.rows.remove(id); if (row != null) state.deleted << row }
            save()
        }
    }

    void delete(Expr filter) {
        synchronized (lock) {
            if (!parts()) return
            def rows = live(Query.parquet(directory)).filter(filter).keep(['row', 'id']).execute(backend).rows
            rows.each { Map<String, Object> r -> state.rows.remove(r.id as String); state.deleted << ((Number) r.row).intValue() }
            save()
        }
    }

    /** every document gone: the files and the state */
    void clear() {
        synchronized (lock) {
            Files.list(directory).withCloseable { s -> s.filter { it.fileName.toString().endsWith('.parquet') }.toList() }.each { Files.delete(it) }
            state = new State()
            save()
        }
    }

    // ---- searching

    /** the k documents most similar to the query (cosine at least minCosine), best first */
    List<Match> search(float[] query, Expr filter, double minCosine, int k, boolean withEmbeddings = false) {
        Query q
        synchronized (lock) {
            if (!parts()) return []
            if (query.length != state.dimensions) throw new IllegalArgumentException("a query of ${query.length} dimensions, the store's are ${state.dimensions}")
            q = live(Query.parquet(directory))
        }
        if (filter != null) q.filter(filter)
        Map<String, Object> outputs = [id: (Object) 'id', content: (Object) 'content', metadata: (Object) 'metadata', score: (Object) Vectors.cosine('embedding', query)]
        if (withEmbeddings) outputs.embedding = 'embedding'
        q.project(outputs).filter(new Cmp('>=', new Col('score'), new Lit(minCosine, 'double'))).topK(k, 'score')
        def slurper = new JsonSlurper()
        q.execute(backend).rows.collect { Map<String, Object> r ->
            def m = new Match(id: (String) r.id, text: (String) r.content, cosine: ((Number) r.score).doubleValue(), metadata: new LinkedHashMap<String, Object>())
            if (r.metadata != null) {
                // JSON's decimals come back as BigDecimal: as Double, as they were added
                ((Map<String, Object>) slurper.parseText((String) r.metadata)).each { String key, Object v ->
                    m.metadata[key] = v instanceof BigDecimal ? (Object) ((BigDecimal) v).doubleValue() : v
                }
            }
            if (withEmbeddings && r.embedding != null) {
                def values = (List<? extends Number>) r.embedding
                float[] e = new float[values.size()]
                for (int j = 0; j < e.length; j++) e[j] = values[j].floatValue()
                m.embedding = e
            }
            m
        }
    }

    private Query live(Query q) {
        if (!state.deleted) return q
        def rows = state.deleted.collect { Integer r -> [d0: (Object) r] as Map<String, Object> }
        def table = JoinTable.fromRows('deleted', rows, [d0: DeviceColumn.int32('d0', false)] as Map<String, Field>, ['d0'], [:], true)
        q.join([on: (Object) [row: 'd0'], type: (Object) 'anti'] as Map<String, Object>, table)
    }

    private boolean parts() { !xolve.io.XolvePaths.dataFiles(directory, '.parquet').isEmpty() }

    // ---- what filter translations build with

    String fieldType(String key) { fields[key] }

    /** a declared field's column; refused, with the reason, for one that wasn't declared */
    Expr column(String key) {
        if (fields[key] == null) throw new IllegalArgumentException("metadata key '$key' is not one of the store's filterable fields ${fields.keySet()}")
        new Col("m_$key".toString())
    }

    Expr isNull(String key, boolean negated) { new IsNull(column(key), negated) }

    /**
     * key op value (op: == != > >= < <=), typed as the field is: a string by its dictionary code
     * (equality only: ordering refused), a boolean as 0 or 1, numbers as INT or DOUBLE. A missing
     * value matches no comparison (SQL's NULL).
     */
    Expr compare(String op, String key, Object value) {
        def col = column(key)
        switch (fields[key]) {
            case 'string':
                if (!(op in ['==', '!='])) throw new UnsupportedOperationException("'$key' $op: string fields compare by equality or IN only")
                if (!(value instanceof CharSequence || value instanceof UUID)) throw new IllegalArgumentException("'$key' is a string, compared with $value")
                int c
                synchronized (lock) { c = code(key, value.toString(), false) }
                return new Cmp(op, col, new Lit(c, 'int'))
            case 'boolean':
                if (!(value instanceof Boolean)) throw new IllegalArgumentException("'$key' is boolean, compared with $value")
                return new Cmp(op, col, new Lit(((Boolean) value) ? 1 : 0, 'int'))
            case 'int':
                if (!(value instanceof Number)) throw new IllegalArgumentException("'$key' is a number, compared with $value")
                boolean whole = value instanceof Integer || value instanceof Short || value instanceof Byte ||
                        (value instanceof Long && ((Long) value).longValue() == ((Long) value).intValue())
                return whole ? new Cmp(op, col, new Lit(((Number) value).intValue(), 'int')) : new Cmp(op, col, new Lit(((Number) value).doubleValue(), 'double'))
            default:
                if (!(value instanceof Number)) throw new IllegalArgumentException("'$key' is a number, compared with $value")
                return new Cmp(op, col, new Lit(((Number) value).doubleValue(), 'double'))
        }
    }

    // ---- state

    private Path statePath() { directory.resolve('state.json') }

    private State load() {
        def p = statePath()
        if (!Files.exists(p)) return new State()
        def m = (Map<String, Object>) new JsonSlurper().parse(p.toFile())
        def s = new State()
        s.nextRow = (int) m.nextRow; s.parts = (int) m.parts; s.dimensions = (int) m.dimensions
        ((Map<String, Object>) m.rows).each { k, v -> s.rows[k] = ((Number) v).intValue() }
        ((List) m.deleted).each { s.deleted << ((Number) it).intValue() }
        ((Map<String, Map<String, Object>>) m.codes).each { f, c -> s.codes[f] = c.collectEntries { k, v -> [k, ((Number) v).intValue()] } as Map<String, Integer> }
        s
    }

    private void save() {
        def tmp = directory.resolve('.state.json.inprogress')
        Files.writeString(tmp, JsonOutput.toJson([nextRow: state.nextRow, parts: state.parts, dimensions: state.dimensions,
                                                 rows: state.rows, deleted: state.deleted, codes: state.codes]))
        Files.move(tmp, statePath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
    }
}
