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
package xolve.spark

import io.trino.tpch.TpchColumn
import io.trino.tpch.TpchColumnType
import io.trino.tpch.TpchTable
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession

/**
 * The 22 TPC-H queries by Spark alone and with Xolve: whether the answers are the same, the time of
 * each, what Xolve took and, for what it left to Spark, the reason it logged. The reasons, counted by
 * query, say what to build next. The tables come from a Java port of TPC-H's generator, with its
 * types: BIGINT keys, DECIMAL(12,2) amounts, DATEs. {@code types=double} makes the amounts DOUBLE
 * instead, to see what would still be refused without decimals. Not an official TPC-H result.
 * <pre>
 * gradle :xolve-spark:sparkTpch -Pargs="dir=/path/for/data sf=1 [types=double] [queries=1,6] [runs=3]"
 * </pre>
 */
class SparkTpch {
    static void main(String[] args) {
        Map<String, String> o = args.collectEntries { it.split('=', 2) as List }
        String dir = o.dir ?: java.nio.file.Files.createTempDirectory('xolve-tpch').toString(), sf = o.sf ?: '0.1'
        boolean doubles = o.types == 'double'
        int runs = (o.runs ?: '2') as int
        def spark = SparkSession.builder().master('local[4]').appName('xolve-tpch')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false').config('spark.xolve.backend', o.backend ?: 'cpu')
                .config('spark.sql.shuffle.partitions', '4')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        try {
            spark.conf().set('spark.xolve.enabled', 'false')
            TpchTable.tables.each { table(spark, it, "$dir/sf$sf${doubles ? '-double' : ''}", sf as double, doubles) }
            def queries = o.queries ? o.queries.split(',').collect { it as int } : (1..22)
            Map<String, Set<Integer>> reasons = new TreeMap<>()
            List<Integer> different = []
            long total = 0, totalXolve = 0
            println "TPC-H at scale ${sf}, ${doubles ? 'DOUBLE' : 'DECIMAL'} amounts, local[4], best of $runs after a warm-up, ms"
            println '  q   Spark   Xolve   Xolve nodes'
            queries.each { int q ->
                String sql = query(spark, q)
                def run = { boolean engine ->
                    spark.conf().set('spark.xolve.enabled', engine.toString())
                    List<Row> rows = null
                    def ds = null
                    long best = Long.MAX_VALUE
                    (0..runs).each { int i ->
                        XolvePlanning.decisions.clear()
                        ds = spark.sql(sql)
                        long t = System.nanoTime()
                        rows = ds.collectAsList()
                        if (i > 0) best = Math.min(best, (System.nanoTime() - t).intdiv(1_000_000))
                    }
                    [rows: rows, ms: best, plan: ds.queryExecution().executedPlan().toString()]
                }
                def alone = run(false), with = run(true)
                total += alone.ms; totalXolve += with.ms
                if (!same(alone.rows, with.rows)) different << q
                // the plan as it ended, without adaptive execution's first version of it
                String finalPlan = with.plan.split('== Initial Plan ==')[0]
                def nodes = (finalPlan =~ /Xolve(\w+)/).collect { it[1] }.countBy { it }.sort()
                println String.format('%3d %7d %7d   %s%s', q, alone.ms, with.ms, nodes.collect { k, v -> "$v $k" }.join(', ') ?: '-', same(alone.rows, with.rows) ? '' : '   DIFFERENT ROWS')
                XolvePlanning.decisions.findAll { it.startsWith('keep') }.toSet().each { String d -> reasons.computeIfAbsent(d.replaceAll(/#\d+L?/, ''), { new TreeSet<Integer>() }) << q }
            }
            println "all ${total} ${totalXolve}"
            println "\nleft to Spark, by the first reason found, and the queries:"
            reasons.sort { a, b -> b.value.size() <=> a.value.size() }.each { r, qs -> println String.format('%3d  %s  %s', qs.size(), r, qs) }
            println different ? "\nDIFFERENT ROWS: $different" : "\nthe same rows for every query"
        } finally {
            spark.stop()
        }
    }

    /**
     * Query q, after making any view it needs. Trino's text of the queries: its typed decimal literals
     * are plain ones in Spark, and q15 makes a view first.
     */
    static String query(SparkSession spark, int q) {
        def statements = SparkTpch.getResource("/io/trino/tpch/queries/q${q}.sql").text.replaceAll(/(?m)^--.*$/, '')
                .replaceAll(/(?i)decimal '([^']+)'/, '$1').split(';').findAll { it.trim() }
        statements.init().each { spark.sql(it.replaceFirst(/(?i)REPLACE VIEW/, 'REPLACE TEMP VIEW')) }
        statements.last()
    }

    /** row by row (the queries order their rows, though not always to the last tie), DOUBLEs to 10 digits: partitions add up in any order */
    static boolean same(List<Row> a, List<Row> b) {
        def text = { List<Row> rows ->
            rows.collect { Row r -> (0..<r.size()).collect { def v = r.get(it); v instanceof Double ? new BigDecimal(v).round(new java.math.MathContext(10)).stripTrailingZeros().toString() : String.valueOf(v) }.join('|') }.sort()
        }
        text(a) == text(b)
    }

    /** generated as text (four files at a time), then written as Parquet by Spark, once */
    static void table(SparkSession spark, TpchTable<?> table, String dir, double sf, boolean doubles) {
        String path = "$dir/$table.tableName"
        if (!new File(path, '_SUCCESS').exists()) {
            int parts = table.tableName in ['nation', 'region'] ? 1 : 4
            def text = java.nio.file.Files.createTempDirectory('tpch-text').toFile()
            try {
                (1..parts).collect { int part ->
                    Thread.start {
                        new File(text, "part-$part").withWriter('UTF-8') { w -> table.createGenerator(sf, part, parts).each { w << it.toLine() << '\n' } }
                    }
                }*.join()
                String schema = table.columns.collect { TpchColumn c -> "${c.columnName} ${type(c, doubles)}" }.join(', ') + ', rest STRING'
                spark.read().schema(schema).option('sep', '|').option('quote', '').csv(text.path).drop('rest').write().mode('overwrite').parquet(path)
            } finally { text.deleteDir() }
        }
        spark.read().parquet(path).createOrReplaceTempView(table.tableName)
    }

    static String type(TpchColumn<?> c, boolean doubles) {
        switch (c.type.base) {
            case TpchColumnType.Base.IDENTIFIER: return 'BIGINT'
            case TpchColumnType.Base.INTEGER: return 'INT'
            case TpchColumnType.Base.DATE: return 'DATE'
            case TpchColumnType.Base.DOUBLE: return doubles ? 'DOUBLE' : 'DECIMAL(12,2)'
            default: return 'STRING'
        }
    }
}
