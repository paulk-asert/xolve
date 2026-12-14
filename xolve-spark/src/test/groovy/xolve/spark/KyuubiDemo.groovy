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

import groovy.transform.CompileStatic

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet
import java.sql.Statement

/**
 * Spark SQL through Apache Kyuubi, with and without Xolve. The Kyuubi server ({@code kyuubiDemo}
 * starts it on localhost) launches a Spark engine whose configuration loads Xolve's extension;
 * nothing in Kyuubi changes. Over Kyuubi's JDBC, each query runs with {@code spark.xolve.enabled}
 * off and on in the same session, the rows are compared and the best times reported.
 * <p>
 * Usage: KyuubiDemo [rows=N] [runs=N] [only=text] [url=jdbc:kyuubi://...]
 */
@CompileStatic
class KyuubiDemo {

    /** the aggregate queries of {@link SparkSqlComparison}: the GROUP BYs a BI tool sends */
    static final Map<String, List> QUERIES = SparkSqlComparison.QUERIES.findAll { String name, List q -> name.startsWith('aggregate') }

    /** settings a query may change, and what to put back afterwards */
    static final Map<String, String> DEFAULTS = ['spark.sql.ansi.enabled': 'true', 'spark.xolve.backend': 'gpu',
                                                 'spark.xolve.allowDrift': 'false', 'spark.xolve.enabled': 'true']

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (opts.rows ?: '10000000') as int, runs = (opts.runs ?: '3') as int
        String url = opts.url ?: 'jdbc:kyuubi://localhost:10009/default'
        Class.forName('org.apache.kyuubi.jdbc.KyuubiHiveDriver')

        Connection c = connect(url)
        try {
            Statement st = c.createStatement()
            println "connected to Kyuubi at $url; the first statement starts a Spark engine (spark-submit), which takes a while"
            println "engine: Spark ${first(st, 'SELECT version()')}, extensions ${first(st, 'SET spark.sql.extensions')}"

            // the same files as sparkDemo's (generated through Kyuubi if missing, with Xolve off)
            Path dir = Path.of("build/spark-sales-$rows").toAbsolutePath()
            if (!Files.exists(dir.resolve('_SUCCESS'))) {
                println "writing $rows rows to $dir through Kyuubi"
                st.execute('SET spark.xolve.enabled=false')
                st.execute("INSERT OVERWRITE DIRECTORY '${dir.toUri()}' USING parquet " +
                        "SELECT CAST(id AS INT) id, CAST(id % 8 AS INT) region, " +
                        "CAST(1 + FLOOR(RAND(1) * 20000) / 100 AS FLOAT) price, " +
                        "IF(RAND(2) < 0.1, NULL, CAST(1 + FLOOR(RAND(3) * 20) AS FLOAT)) qty, " +
                        "CAST(FLOOR(RAND(4) * 4) * 0.05 AS FLOAT) tax, 50 + RAND(5) * 5 lat, -5 + RAND(6) * 6 lon, " +
                        "ELEMENT_AT(ARRAY('books', 'games', 'garden', 'kitchen', 'music'), CAST(1 + FLOOR(RAND(7) * 5) AS INT)) category " +
                        "FROM range(0, $rows, 1, 2)".toString())
                st.execute('SET spark.xolve.enabled=true')
            }
            st.execute("CREATE OR REPLACE TEMPORARY VIEW sales USING parquet OPTIONS (path '${dir.toUri()}')".toString())

            int failures = 0
            QUERIES.findAll { String name, List q -> !opts.only || name.contains((String) opts.only) }.each { String name, List q ->
                String sql = q[0]
                Map<String, String> settings = (Map<String, String>) q[1]
                println "\n=== $name"
                settings.each { String k, String v -> st.execute("SET $k=$v".toString()) }
                st.execute('SET spark.xolve.enabled=false')
                def (List<String> plain, long plainMs) = run(st, sql, runs)
                st.execute('SET spark.xolve.enabled=true')
                long logAt = engineLog()?.length() ?: 0L
                def (List<String> engine, long xolveMs) = run(st, sql, runs)
                List<String> decisions = decisions(logAt)
                boolean same = plain == engine
                if (!same) failures++
                println "  decision : ${decisions ? decisions.join('\n             ') : '(no Xolve messages in the engine log)'}"
                println "  results  : ${same ? "identical (${plain.size()} rows)" : "DIFFERENT: Spark ${plain.take(2)} vs Xolve ${engine.take(2)}"}"
                println "  time     : Spark alone $plainMs ms; with Xolve $xolveMs ms (best of $runs, over Kyuubi's JDBC)"
                settings.keySet().each { String k -> st.execute("SET $k=${DEFAULTS[k]}".toString()) }
            }
            if (failures) throw new IllegalStateException("$failures quer${failures == 1 ? 'y' : 'ies'} gave different rows")
        } finally {
            c.close()
        }
    }

    /** the first connection waits for the server to be listening */
    static Connection connect(String url) {
        Exception last = null
        for (int i = 0; i < 60; i++) {
            try {
                return DriverManager.getConnection(url, System.getProperty('user.name'), '')
            } catch (Exception e) {
                last = e
                Thread.sleep(1000)
            }
        }
        throw new IllegalStateException("Kyuubi didn't answer at $url (logs: ${System.getProperty('xolve.kyuubi.logs')})", last)
    }

    /** the rows (sorted, for the comparison) and the best time of {@code runs} */
    static List run(Statement st, String sql, int runs) {
        List<String> rows = null
        long best = Long.MAX_VALUE
        runs.times {
            long t0 = System.nanoTime()
            List<String> r = []
            ResultSet rs = st.executeQuery(sql)
            int n = rs.metaData.columnCount
            while (rs.next()) r << (1..n).collect { int i -> String.valueOf(rs.getObject(i)) }.join(',')
            rs.close()
            best = Math.min(best, (long) ((System.nanoTime() - t0) / 1_000_000))
            rows = r.sort()
        }
        [rows, best]
    }

    /**
     * The Spark engine's log, where Xolve's rule writes its decisions. With adaptive execution the
     * rule runs per query stage as the query runs, so EXPLAIN shows the plan before it; the log
     * shows what happened. (Kyuubi and this demo share a machine, so the log is a local file.)
     */
    static File engineLog() {
        String work = System.getProperty('xolve.kyuubi.work')
        if (!work) return null
        // each engine Kyuubi starts gets the next number (.log.0, .log.1, ...): the newest is this run's
        File[] logs = new File(work, System.getProperty('user.name')).listFiles({ File d, String n ->
            n.startsWith('kyuubi-spark-sql-engine.log') } as FilenameFilter)
        logs ? logs.max { File f -> f.lastModified() } : null
    }

    /** Xolve's decisions written to the engine log since {@code from}, each once */
    static List<String> decisions(long from) {
        File f = engineLog()
        if (!f) return []
        def raf = new RandomAccessFile(f, 'r')
        try {
            raf.seek(from)
            byte[] b = new byte[(int) (raf.length() - from)]
            raf.readFully(b)
            new String(b, 'UTF-8').readLines().findAll { it.startsWith('[xolve]') }
                    .collect { it.substring(8).trim() }.unique()
                    .collect { String d -> d.length() > 140 ? d.substring(0, 100) + ' ... ' + d.substring(d.length() - 30) : d }
        } finally {
            raf.close()
        }
    }

    static String first(Statement st, String sql) {
        ResultSet rs = st.executeQuery(sql)
        try {
            if (!rs.next()) return ''
            rs.metaData.columnCount > 1 ? rs.getString(2) : rs.getString(1)
        } finally {
            rs.close()
        }
    }
}
