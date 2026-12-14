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
package xolve.hop

import org.apache.hop.core.Condition
import org.apache.hop.core.HopEnvironment
import org.apache.hop.core.row.IRowMeta
import org.apache.hop.core.row.ValueMetaAndData
import org.apache.hop.core.plugins.PluginRegistry
import org.apache.hop.core.plugins.TransformPluginType
import org.apache.hop.core.variables.Variables
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider
import org.apache.hop.parquet.transforms.input.ParquetInputMeta
import org.apache.hop.pipeline.PipelineHopMeta
import org.apache.hop.pipeline.PipelineMeta
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine
import org.apache.hop.pipeline.transform.RowAdapter
import org.apache.hop.pipeline.transform.TransformMeta
import org.apache.hop.pipeline.transforms.datagrid.DataGridDataMeta
import org.apache.hop.pipeline.transforms.datagrid.DataGridFieldMeta
import org.apache.hop.pipeline.transforms.datagrid.DataGridMeta
import org.apache.hop.pipeline.transforms.dummy.DummyMeta
import org.apache.hop.pipeline.transforms.filterrows.FilterRowsMeta
import org.apache.hop.pipeline.transforms.memgroupby.GAggregate
import org.apache.hop.pipeline.transforms.memgroupby.GGroup
import org.apache.hop.pipeline.transforms.memgroupby.MemoryGroupByMeta
import xolve.io.SalesData
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Files
import java.nio.file.Path

import static org.junit.jupiter.api.Assertions.*

/**
 * The spike: a Xolve query as a Hop transform, on Hop's local engine. The same GROUP BY is built
 * twice, once from Hop's own transforms (file names from a data grid, Parquet input, filter rows,
 * memory group by) and once as one XolveQuery transform, and the rows compared. Hop finds the
 * transform as it finds its own plugins, from the jar's Jandex index.
 */
class XolveHopTest {
    @TempDir
    static Path dir
    static List<Path> files

    static final String SQL = '''SELECT region, SUM(price) AS revenue, COUNT(*) AS n, MAX(qty) AS most
FROM sales WHERE price > 20 GROUP BY region'''

    @BeforeAll
    static void setUp() {
        files = SalesData.write(dir.resolve('sales'), 100_000, 2)
        HopEnvironment.init()
    }

    static TransformMeta transform(PipelineMeta p, String name, Object meta) {
        def t = new TransformMeta(name, (org.apache.hop.pipeline.transform.ITransformMeta) meta)
        p.addTransform(t)
        t
    }

    static void hop(PipelineMeta p, TransformMeta from, TransformMeta to) { p.addPipelineHop(new PipelineHopMeta(from, to)) }

    /** runs a pipeline, collecting the rows the named transform writes */
    static List<Map<String, Object>> run(PipelineMeta p, String collect) {
        def engine = new LocalPipelineEngine(p)
        engine.prepareExecution()
        List<Map<String, Object>> rows = Collections.synchronizedList([])
        engine.getTransform(collect, 0).addRowListener(new RowAdapter() {
            @Override
            void rowWrittenEvent(IRowMeta meta, Object[] row) {
                Map<String, Object> m = [:]
                meta.valueMetaList.eachWithIndex { v, int i -> m[v.name] = row[i] }
                rows << m
            }
        })
        engine.startThreads()
        engine.waitUntilFinished()
        assertEquals(0, engine.errors, 'the pipeline had errors')
        rows
    }

    static PipelineMeta hopOnly() { hopOnly(files) }

    static PipelineMeta hopOnly(List<Path> files) {
        def p = new PipelineMeta()
        p.name = 'hop-only'
        def grid = new DataGridMeta()
        def field = new DataGridFieldMeta()
        field.name = 'filename'
        field.type = 'String'
        grid.dataGridFields = [field]
        grid.dataLines = files.collect { new DataGridDataMeta([it.toString()]) }
        def parquet = new ParquetInputMeta()
        parquet.filenameField = 'filename'
        def filter = new FilterRowsMeta()
        filter.condition = new Condition('price', Condition.Function.LARGER, null, new ValueMetaAndData('twenty', 20d))
        def group = new MemoryGroupByMeta()
        group.groups = [new GGroup('region')]
        group.aggregates = [new GAggregate('revenue', 'price', MemoryGroupByMeta.GroupType.Sum, null),
                            new GAggregate('n', 'price', MemoryGroupByMeta.GroupType.CountAll, null),
                            new GAggregate('most', 'qty', MemoryGroupByMeta.GroupType.Maximum, null)]
        def g = transform(p, 'files', grid)
        def r = transform(p, 'read', parquet)
        def f = transform(p, 'price > 20', filter)
        def a = transform(p, 'by region', group)
        def out = transform(p, 'out', new DummyMeta())
        hop(p, g, r); hop(p, r, f); hop(p, f, a); hop(p, a, out)
        p
    }

    static PipelineMeta withXolve(String sql = SQL) { withXolve(sql, dir.resolve('sales'), 'cpu') }

    static PipelineMeta withXolve(String sql, Path sales, String backend) {
        def p = new PipelineMeta()
        p.name = 'xolve'
        def q = new XolveQueryMeta()
        q.sql = sql
        q.backend = backend
        q.tables = [new XolveTableDef('sales', sales.toString())]
        def x = transform(p, 'xolve', q)
        def out = transform(p, 'out', new DummyMeta())
        hop(p, x, out)
        p
    }

    static Map<Long, Map<String, Object>> byRegion(List<Map<String, Object>> rows) {
        rows.collectEntries { [(((Number) it.region).longValue()): it] }
    }

    @Test
    void hopFindsTheTransformFromItsIndex() {
        def plugin = PluginRegistry.instance.findPluginWithId(TransformPluginType, 'XolveQuery')
        assertNotNull(plugin, 'XolveQuery not registered')
        assertEquals('Xolve query', plugin.name)
    }

    @Test
    void theSameRowsAsHopsOwnTransforms() {
        def hop = byRegion(run(hopOnly(), 'out'))
        def engine = byRegion(run(withXolve(), 'out'))
        assertEquals(hop.keySet(), engine.keySet())
        hop.each { Long region, Map<String, Object> h ->
            def x = engine[region]
            assertEquals(((Number) h.n).longValue(), ((Number) x.n).longValue(), "count, region $region")
            assertEquals(((Number) h.most).doubleValue(), ((Number) x.most).doubleValue(), 0d, "max, region $region")
            double hr = ((Number) h.revenue).doubleValue(), xr = ((Number) x.revenue).doubleValue()
            // float prices added in different orders and precisions (as XolveSqlTest allows): within 1e-6
            assertEquals(hr, xr, Math.abs(hr) * 1e-6, "sum, region $region")
            // Hop's types: Integer is a Long, Number a Double
            assertTrue(x.region instanceof Long && x.revenue instanceof Double && x.n instanceof Long, x.toString())
        }
    }

    /** a DECIMAL as Hop's BigNumber, and a moment as its Timestamp */
    @Test
    void decimalsAndMoments() {
        def file = dir.resolve('moments.parquet')
        def type = org.apache.parquet.schema.MessageTypeParser.parseMessageType('message m { required int32 id; required int64 at (TIMESTAMP(MICROS,true)); required int32 price (DECIMAL(7,2)); }')
        org.apache.parquet.hadoop.example.ExampleParquetWriter.builder(new org.apache.parquet.io.LocalOutputFile(file)).withConf(new org.apache.parquet.conf.PlainParquetConfiguration()).withType(type).build().withCloseable { w ->
            (0..<20).each { int i -> w.write(new org.apache.parquet.example.data.simple.SimpleGroupFactory(type).newGroup().append('id', i).append('at', 1_772_953_200_000_000L + i * 600_000_001L).append('price', i * 110)) }
        }
        def moment = { int i -> java.time.Instant.parse('2026-03-08T07:00:00Z').plusNanos(i * 600_000_001_000L) }
        def p = withXolve('SELECT id, "at", price FROM sales WHERE price > 1.05', file, 'cpu')
        def rows = run(p, 'out')
        assert rows*.price == (1..<20).collect { new BigDecimal(String.valueOf(it * 1.1G).toDouble().toString()) } && rows.every { it.price instanceof BigDecimal }
        assert rows*.at == (1..<20).collect { java.sql.Timestamp.from(moment(it)) }
    }

    @Test
    void itsRowsFeedHopsTransforms() {
        // the query's rows into a Hop filter: Xolve does the scan and GROUP BY, Hop the rest
        def all = run(withXolve(), 'out')
        long median = all.collect { ((Number) it.n).longValue() }.sort()[all.size().intdiv(2)]
        def p = withXolve()
        def filter = new FilterRowsMeta()
        filter.condition = new Condition('n', Condition.Function.LARGER_EQUAL, null, new ValueMetaAndData('k', median))
        def f = transform(p, 'big regions', filter)
        def last = transform(p, 'last', new DummyMeta())
        hop(p, p.findTransform('out'), f)
        hop(p, f, last)
        def big = run(p, 'last')
        assertEquals(all.findAll { ((Number) it.n).longValue() >= median }*.region as Set, big*.region as Set)
        assertFalse(big.isEmpty())
        assertTrue(big.size() < all.size())
    }

    @Test
    void thePipelineSavesAndLoadsAsHopXml() {
        def file = dir.resolve('xolve.hpl')
        Files.writeString(file, withXolve().getXml(new Variables()))
        def loaded = new PipelineMeta(file.toString(), new MemoryMetadataProvider(), new Variables())
        def q = (XolveQueryMeta) loaded.findTransform('xolve').transform
        assertEquals(SQL, q.sql)
        assertEquals('sales', q.tables[0].name)
        assertEquals(byRegion(run(withXolve(), 'out')).keySet(), byRegion(run(loaded, 'out')).keySet())
    }

    @Test
    void variablesInTheSqlAndPaths() {
        def p = new PipelineMeta()
        def q = new XolveQueryMeta()
        q.sql = 'SELECT COUNT(*) AS n FROM sales WHERE price > ${MIN_PRICE}'
        q.backend = 'cpu'
        q.tables = [new XolveTableDef('sales', '${DATA}/sales')]
        def x = transform(p, 'xolve', q)
        def engine = new LocalPipelineEngine(p)
        engine.setVariable('MIN_PRICE', '150')
        engine.setVariable('DATA', dir.toString())
        engine.prepareExecution()
        List<Object[]> rows = []
        engine.getTransform('xolve', 0).addRowListener(new RowAdapter() {
            @Override
            void rowWrittenEvent(IRowMeta meta, Object[] row) { rows << row }
        })
        engine.startThreads()
        engine.waitUntilFinished()
        long want = files.size() * 0L + SalesData.rows(100_000, 42).count { ((Number) it.price).floatValue() > 150f } +
                SalesData.rows(100_000, 43).count { ((Number) it.price).floatValue() > 150f }
        assertEquals(want, (long) rows[0][0])
    }

    @Test
    void aQueryXolveCantRunFailsThePipelineWithTheReason() {
        def p = withXolve("SELECT INITCAP(category) AS c FROM sales")
        def engine = new LocalPipelineEngine(p)
        String reason = null
        try {
            engine.prepareExecution()
            engine.startThreads()
            engine.waitUntilFinished()
        } catch (Exception e) {
            def messages = []
            for (Throwable t = e; t != null; t = t.cause) messages << t.message
            reason = messages.join(' | ')
        }
        assertTrue(reason != null || engine.errors > 0, 'not refused')
        // the transform's error, with Xolve's reason, is in the pipeline's log
        if (reason == null) reason = org.apache.hop.core.logging.HopLogStore.appender.getBuffer(engine.logChannelId, true).toString()
        assertTrue(reason.contains("Xolve can't run this"), reason)
        assertTrue(reason.contains('INITCAP'), reason)
    }
}
