package org.apache.xolve.springai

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
import org.apache.xolve.Query
import org.apache.xolve.exec.Backend
import org.apache.xolve.expr.Cmp
import org.apache.xolve.expr.Col
import org.apache.xolve.expr.Expr
import org.apache.xolve.expr.Lit
import org.apache.xolve.expr.Vectors
import org.apache.xolve.memory.DeviceColumn
import org.apache.xolve.ops.JoinTable
import org.springframework.ai.document.Document
import org.springframework.ai.embedding.EmbeddingModel
import org.springframework.ai.vectorstore.SearchRequest
import org.springframework.ai.vectorstore.VectorStore
import org.springframework.ai.vectorstore.filter.Filter

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path

/**
 * A Spring AI {@link VectorStore} whose similarity search is a Xolve query: the Spring AI filter
 * expression and the cosine score are one kernel (CPU or GPU) over Parquet, then the k best.
 * <pre>
 * VectorStore store = XolveVectorStore.builder(embeddingModel, Path.of('build/store'))
 *         .metadata(category: 'string', year: 'int', rating: 'double', published: 'boolean')
 *         .build()
 * store.add(documents)
 * store.similaritySearch(SearchRequest.builder().query('rain').topK(5).filterExpression("year >= 2020").build())
 * </pre>
 * Scores are as Spring AI's SimpleVectorStore gives them: cosine similarity, kept if at least the
 * request's threshold, best first, with metadata {@code distance} = 1 - score. Only the declared
 * metadata fields can be filtered on: INT, DOUBLE (any number), BOOLEAN, and STRING, which is
 * dictionary-coded so that equality and IN run in the kernel (string ordering is refused).
 * <p>
 * Storage, in one directory: a Parquet file per {@code add}, with an internal row id, the id, text
 * and metadata (as JSON), one column per declared field, and the embedding (a float32 vector);
 * {@code state.json} keeps ids, deletions and the string dictionaries. Replacing or deleting a
 * document marks its row deleted: searches leave those out with an anti join.
 */
@CompileStatic
class XolveVectorStore implements VectorStore {
    static final List<String> FIELD_TYPES = ['int', 'double', 'boolean', 'string']

    final EmbeddingModel embeddingModel
    final Path directory
    final Map<String, String> fields
    final Backend backend
    private final Object lock = new Object()
    private State state

    @CompileStatic
    static class State {
        int nextRow = 0
        int parts = 0
        int dimensions = 0
        Map<String, Integer> rows = [:]                       // document id -> its live row
        Set<Integer> deleted = new TreeSet<>()
        Map<String, Map<String, Integer>> codes = [:]         // string field -> value -> code
    }

    @CompileStatic
    static class Builder {
        private final EmbeddingModel model
        private final Path directory
        private final Map<String, String> fields = new LinkedHashMap<>()
        private Backend backend = Query.backend('auto')

        Builder(EmbeddingModel model, Path directory) { this.model = model; this.directory = directory }

        /** the metadata fields searches may filter on, name: type (int, double, boolean or string) */
        Builder metadata(Map<String, String> declared) {
            declared.each { String k, String t ->
                if (!(t in FIELD_TYPES)) throw new IllegalArgumentException("metadata field $k: type $t, not one of $FIELD_TYPES")
                if (!(k ==~ /[A-Za-z_][A-Za-z0-9_]*/)) throw new IllegalArgumentException("metadata field '$k': a name of letters, digits and _")
                fields[k] = t
            }
            this
        }

        /** where searches run: Query.backend('cpu'), ('gpu') or ('auto', the default) */
        Builder backend(Backend b) { backend = b; this }

        XolveVectorStore build() { new XolveVectorStore(model, directory, fields, backend) }
    }

    static Builder builder(EmbeddingModel model, Path directory) { new Builder(model, directory) }

    private XolveVectorStore(EmbeddingModel model, Path directory, Map<String, String> fields, Backend backend) {
        this.embeddingModel = model
        this.directory = directory
        this.fields = fields
        this.backend = backend
        Files.createDirectories(directory)
        state = load()
    }

    String getName() { 'XolveVectorStore' }

    // ---- writing

    void add(List<Document> documents) {
        if (!documents) return
        List<float[]> embeddings = embeddingModel.embed(documents.collect { Document d -> d.getText() })
        synchronized (lock) {
            int dim = embeddings[0].length
            if (state.dimensions == 0) state.dimensions = dim
            embeddings.each { if (it.length != state.dimensions) throw new IllegalArgumentException("an embedding of ${it.length} dimensions, the store's are ${state.dimensions}") }
            def part = directory.resolve(String.format('part-%06d.parquet', state.parts++))
            def schema = schema()
            def factory = new SimpleGroupFactory(schema)
            def tmp = part.resolveSibling(".${part.fileName}.inprogress")
            def writer = ExampleParquetWriter.builder(new LocalOutputFile(tmp)).withConf(new PlainParquetConfiguration())
                    .withType(schema).withDictionaryEncoding('embedding', false).build()
            try {
                documents.eachWithIndex { Document d, int i ->
                    Integer old = state.rows[d.id]
                    if (old != null) state.deleted << old              // a document added again replaces the old one
                    int row = state.nextRow++
                    state.rows[d.id] = row
                    writer.write(group(factory, row, d, embeddings[i]))
                }
            } finally {
                writer.close()
            }
            Files.move(tmp, part, java.nio.file.StandardCopyOption.ATOMIC_MOVE)
            save()
        }
    }

    private MessageType schema() {
        def cols = ['required int32 row;', 'required binary id (UTF8);', 'optional binary content (UTF8);', 'optional binary metadata (UTF8);']
        fields.each { String k, String t ->
            cols << "optional ${t == 'double' ? 'double' : 'int32'} m_$k;".toString()
        }
        cols << "required fixed_len_byte_array(${state.dimensions * 4}) embedding;".toString()
        MessageTypeParser.parseMessageType("message documents { ${cols.join(' ')} }")
    }

    private Group group(SimpleGroupFactory factory, int row, Document d, float[] embedding) {
        def g = factory.newGroup().append('row', row).append('id', d.id)
        if (d.getText() != null) g.append('content', d.getText())
        g.append('metadata', JsonOutput.toJson(d.metadata))
        fields.each { String k, String t ->
            def v = d.metadata[k]
            if (v == null) return
            switch (t) {
                case 'double': g.append("m_$k".toString(), ((Number) v).doubleValue()); break
                case 'int': g.append("m_$k".toString(), ((Number) v).intValue()); break
                case 'boolean': g.append("m_$k".toString(), ((Boolean) v) ? 1 : 0); break
                default: g.append("m_$k".toString(), code(k, v.toString(), true))
            }
        }
        def b = ByteBuffer.allocate(embedding.length * 4).order(ByteOrder.LITTLE_ENDIAN)
        for (float x : embedding) b.putFloat(x)
        g.append('embedding', Binary.fromConstantByteArray(b.array()))
        g
    }

    /** a string field's value as its code; -1 (matches nothing) for a value never stored, unless adding */
    private int code(String field, String value, boolean add) {
        def codes = state.codes.computeIfAbsent(field) { new LinkedHashMap<String, Integer>() }
        Integer c = codes[value]
        if (c == null && add) { c = codes.size(); codes[value] = c }
        c == null ? -1 : c
    }

    void delete(List<String> ids) {
        synchronized (lock) {
            ids.each { String id -> Integer row = state.rows.remove(id); if (row != null) state.deleted << row }
            save()
        }
    }

    void delete(Filter.Expression filter) {
        synchronized (lock) {
            if (!parts()) return
            def rows = live(Query.parquet(directory)).filter(FilterExpressions.toXolve(filter, this)).keep(['row', 'id']).execute(backend).rows
            rows.each { Map<String, Object> r -> state.rows.remove(r.id as String); state.deleted << ((Number) r.row).intValue() }
            save()
        }
    }

    // ---- searching

    List<Document> similaritySearch(SearchRequest request) {
        similaritySearch(embeddingModel.embed(request.query), request)
    }

    List<Document> similaritySearch(float[] embedding, SearchRequest request) {
        Query q
        synchronized (lock) {
            if (!parts()) return []
            if (embedding.length != state.dimensions) throw new IllegalArgumentException("a query of ${embedding.length} dimensions, the store's are ${state.dimensions}")
            q = live(Query.parquet(directory))
            if (request.hasFilterExpression()) q.filter(FilterExpressions.toXolve(request.filterExpression, this))
        }
        Expr score = Vectors.cosine('embedding', embedding)
        q.project(id: 'id', content: 'content', metadata: 'metadata', score: score)
                .filter(new Cmp('>=', new Col('score'), new Lit(request.similarityThreshold, 'double')))
                .topK(request.topK, 'score')
        def slurper = new JsonSlurper()
        q.execute(backend).rows.collect { Map<String, Object> r ->
            double s = ((Number) r.score).doubleValue()
            Map<String, Object> metadata = new LinkedHashMap<String, Object>()
            if (r.metadata != null) {
                // JSON's decimals come back as BigDecimal: as Double, the type they were added as
                ((Map<String, Object>) slurper.parseText((String) r.metadata)).each { String k, Object v ->
                    metadata[k] = v instanceof BigDecimal ? (Object) ((BigDecimal) v).doubleValue() : v
                }
            }
            metadata['distance'] = 1d - s                                    // as SimpleVectorStore gives it
            Document.builder().id((String) r.id).text((String) r.content).metadata(metadata).score(s).build()
        }
    }

    /** the live rows: deleted and replaced ones left out by an anti join */
    private Query live(Query q) {
        if (!state.deleted) return q
        def rows = state.deleted.collect { Integer r -> [d0: (Object) r] as Map<String, Object> }
        def table = JoinTable.fromRows('deleted', rows, [d0: DeviceColumn.int32('d0', false)] as Map<String, Field>, ['d0'], [:], true)
        q.join([on: (Object) [row: 'd0'], type: (Object) 'anti'] as Map<String, Object>, table)
    }

    private boolean parts() { Files.list(directory).withCloseable { s -> s.anyMatch { it.fileName.toString().endsWith('.parquet') } } }

    // ---- for FilterExpressions

    String fieldType(String key) { fields[key] }

    int codeOf(String field, String value) { synchronized (lock) { code(field, value, false) } }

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
        Files.move(tmp, statePath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING, java.nio.file.StandardCopyOption.ATOMIC_MOVE)
    }
}
