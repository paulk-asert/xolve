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
package xolve.kyuubi

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xolve.Query
import xolve.exec.CpuBackend
import xolve.flight.XolveFlightSqlServer
import xolve.ops.ValuesScan

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet

/**
 * One Apache Kyuubi server in front of two JDBC engines: Xolve (Kyuubi's JDBC engine reaches Xolve's
 * Arrow Flight SQL service through Xolve's dialect, xolve-kyuubi) and Apache Doris (Kyuubi's own Doris
 * dialect, over the MySQL protocol). The same GROUP BY runs on both through Kyuubi's JDBC, against the
 * same rows (written by Xolve to Parquet, and stream-loaded into Doris), and the answers are checked
 * against sums kept while the rows were made. Doris runs in Docker, its ports on localhost only; the
 * Parquet file is stream-loaded into its backend.
 * <p>
 * Usage: KyuubiJdbcDemo [rows=N] [runs=N] [doris=false] [keepDoris=true]
 */
class KyuubiJdbcDemo {
    static final String QUERY = 'SELECT region, COUNT(*) AS n, SUM(price) AS s, SUM(price * qty) AS r FROM sales WHERE qty IS NOT NULL GROUP BY region'
    static final int FLIGHT_PORT = 32011
    static final String DORIS = 'xolve-doris'
    static final String DORIS_IMAGE = 'apache/doris:all-in-one-4.1.5'
    static final long RUN = System.currentTimeMillis()

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (opts.rows ?: '1000000') as int, runs = (opts.runs ?: '3') as int
        boolean doris = opts.doris != 'false'
        Path dir = Path.of('build/kyuubi-jdbc-demo/data').toAbsolutePath()
        Path file = dir.resolve('sales.parquet')
        Map<Integer, List<Number>> expected = writeSales(file, rows)   // region -> [count, sum(price), sum(price * qty)]
        Class.forName('org.apache.kyuubi.jdbc.KyuubiHiveDriver')

        def flight = XolveFlightSqlServer.start('localhost', FLIGHT_PORT, [sales: file.toString()], 'auto')
        int failures = 0
        try {
            println "Xolve's Flight SQL service at grpc://localhost:$FLIGHT_PORT, table sales"
            failures += run('xolve', [
                    'kyuubi.engine.jdbc.type'                 : 'xolve',
                    'kyuubi.engine.jdbc.driver.class'         : 'org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver',
                    'kyuubi.engine.jdbc.connection.url'       : "jdbc:arrow-flight-sql://localhost:$FLIGHT_PORT".toString(),
                    'kyuubi.engine.jdbc.connection.properties': 'useEncryption=false',
            ], expected, runs)
            if (doris) {
                startDoris(file)
                try {
                    failures += run('doris', [
                            'kyuubi.engine.jdbc.type'          : 'doris',
                            'kyuubi.engine.jdbc.driver.class'  : 'com.mysql.cj.jdbc.Driver',
                            'kyuubi.engine.jdbc.connection.url': 'jdbc:mysql://localhost:9030/demo',
                            'kyuubi.engine.jdbc.connection.user': 'root',
                    ], expected, runs)
                } finally {
                    if (opts.keepDoris != 'true') docker('rm', '-f', DORIS)
                }
            }
        } finally {
            flight.close()
        }
        if (failures) throw new IllegalStateException("$failures engine(s) gave a different answer")
    }

    /** a Kyuubi session on a JDBC engine (its own engine, by subdomain), the query best of runs, checked */
    static int run(String engine, Map<String, String> conf, Map<Integer, List<Number>> expected, int runs) {
        def props = new Properties()
        props.setProperty('user', System.getProperty('user.name'))
        // session settings as connection properties: a JDBC URL inside a Kyuubi URL would need escaping
        // a subdomain per engine and run: an engine from an earlier run, still stopping, is never reused
        (['kyuubi.engine.type': 'JDBC', 'kyuubi.engine.share.level.subdomain': "$engine-$RUN".toString()] + conf).each { k, v ->
            props.setProperty("hiveconf:$k".toString(), v)
        }
        println "\n=== Kyuubi's JDBC engine, kyuubi.engine.jdbc.type=$engine (the first statement starts the engine)"
        Connection c = connect('jdbc:kyuubi://localhost:10009/', props)
        try {
            def st = c.createStatement()
            List<List<Object>> answer = null
            long best = Long.MAX_VALUE
            runs.times {
                long t0 = System.nanoTime()
                ResultSet rs = st.executeQuery(QUERY)
                List<List<Object>> out = []
                while (rs.next()) out << [rs.getObject(1), rs.getObject(2), rs.getObject(3), rs.getObject(4)]
                rs.close()
                best = Math.min(best, System.nanoTime() - t0)
                answer = out.sort { (it[0] as int) }
            }
            List<String> wrong = []
            if (answer*.get(0).collect { it as int } != expected.keySet().toList().sort()) wrong << "regions ${answer*.get(0)}"
            answer.each { List<Object> r ->
                def e = expected[r[0] as int]
                if (e == null) return
                if ((r[1] as long) != (e[0] as long)) wrong << "region ${r[0]}: count ${r[1]} vs ${e[0]}"
                if (!close(r[2], e[1])) wrong << "region ${r[0]}: sum(price) ${r[2]} vs ${e[1]}"
                if (!close(r[3], e[2])) wrong << "region ${r[0]}: sum(price * qty) ${r[3]} vs ${e[2]}"
            }
            println '  region        n         sum(price)    sum(price * qty)'
            answer.each { List<Object> r -> printf('  %6d %9d %18.2f %19.2f%n', r[0] as int, r[1] as long, r[2] as double, r[3] as double) }
            println "  answer   : ${answer.size()} regions, ${wrong ? "DIFFERENT: ${wrong.take(3)}" : 'as expected (counts exact, FLOAT sums within 1e-5)'}"
            printf('  time     : %.0f ms through Kyuubi (best of %d)%n', best / 1e6, runs)
            wrong ? 1 : 0
        } finally {
            c.close()
        }
    }

    static boolean close(Object a, Object b) {
        double x = a as double, y = b as double
        Math.abs(x - y) <= 1e-5 * Math.max(1d, Math.abs(y))        // the sums are of FLOAT columns: float precision
    }

    static Connection connect(String url, Properties props) {
        Exception last = null
        for (int i = 0; i < 60; i++) {
            try { return DriverManager.getConnection(url, props) } catch (Exception e) { last = e; Thread.sleep(1000) }
        }
        throw new IllegalStateException("Kyuubi didn't answer at $url", last)
    }

    // ---- the data: written by Xolve, the expected answer kept as the rows are made

    static Map<Integer, List<Number>> writeSales(Path file, int rows) {
        Map<Integer, List<Number>> sums = new TreeMap<>()
        Iterator<Map<String, Object>> rowsIt = new Iterator<Map<String, Object>>() {
            int id = 0
            boolean hasNext() { id < rows }
            Map<String, Object> next() {
                def r = new Random(id)
                Float price = (float) (1 + r.nextInt(20000) / 100f)
                Float qty = r.nextDouble() < 0.1 ? null : (float) (1 + r.nextInt(20))
                int region = id % 8
                if (qty != null) {
                    def s = sums.computeIfAbsent(region) { [0L, 0d, 0d] as List<Number> }
                    s[0] = (s[0] as long) + 1
                    s[1] = (s[1] as double) + price
                    s[2] = (s[2] as double) + (float) (price * qty)
                }
                [id: id++, region: region, price: price, qty: qty, category: ['books', 'games', 'garden', 'kitchen', 'music'][r.nextInt(5)]] as Map<String, Object>
            }
        }
        if (Files.exists(file) && Files.exists(file.resolveSibling("rows-$rows"))) {
            while (rowsIt.hasNext()) rowsIt.next()               // the sums, without writing again
            return sums
        }
        Files.createDirectories(file.parent)
        Files.list(file.parent).withCloseable { s -> s.toList() }.each { Files.delete(it) }
        def fields = [new Field('id', FieldType.notNullable(new ArrowType.Int(32, true)), null),
                      new Field('region', FieldType.notNullable(new ArrowType.Int(32, true)), null),
                      new Field('price', FieldType.notNullable(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)), null),
                      new Field('qty', FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)), null),
                      new Field('category', FieldType.nullable(ArrowType.Utf8.INSTANCE), null)]
        new RootAllocator().withCloseable { a ->
            Query.from(new ValuesScan(fields, rowsIt, a, 65536)).write(file, new CpuBackend())
        }
        Files.createFile(file.resolveSibling("rows-$rows"))
        printf('%,d rows written by Xolve to %s%n', rows, file)
        sums
    }

    // ---- Apache Doris in Docker (FE and BE in one container), ports on localhost only

    static void startDoris(Path file) {
        docker('rm', '-f', DORIS)
        println "\nstarting Apache Doris ($DORIS_IMAGE) in Docker, ports on 127.0.0.1"
        docker('run', '-d', '--name', DORIS, '-e', 'SKIP_CHECK_ULIMIT=true',
                '-p', '127.0.0.1:9030:9030', '-p', '127.0.0.1:8030:8030', '-p', '127.0.0.1:8040:8040', DORIS_IMAGE)
        Connection c = null
        for (int i = 0; i < 180 && c == null; i++) {
            try { c = DriverManager.getConnection('jdbc:mysql://localhost:9030/', 'root', '') } catch (Exception e) { Thread.sleep(2000) }
        }
        if (c == null) throw new IllegalStateException("Doris's FE didn't answer on localhost:9030 (docker logs $DORIS)")
        try {
            def st = c.createStatement()
            for (int i = 0; ; i++) {                              // the BE registers with the FE a little later
                def rs = st.executeQuery('SHOW BACKENDS')
                boolean alive = false
                while (rs.next()) alive |= rs.getString('Alive') == 'true'
                if (alive) break
                if (i > 90) throw new IllegalStateException("no live Doris backend (docker logs $DORIS)")
                Thread.sleep(2000)
            }
            st.execute('CREATE DATABASE IF NOT EXISTS demo')
            st.execute('''CREATE TABLE demo.sales (id INT NOT NULL, region INT NOT NULL, price FLOAT NOT NULL, qty FLOAT NULL,
                          category VARCHAR(16) NULL) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
                          PROPERTIES ("replication_num" = "1")''')
            // the Parquet file Xolve wrote, stream-loaded into Doris's backend
            long t0 = System.nanoTime()
            def p = new ProcessBuilder('curl', '-sS', '-u', 'root:', '-H', 'Expect: 100-continue', '-H', 'format: parquet',
                    '-T', file.toString(), 'http://127.0.0.1:8040/api/demo/sales/_stream_load').redirectErrorStream(true).start()
            String reply = p.inputStream.text
            if (p.waitFor() != 0 || !reply.contains('"Status": "Success"')) throw new IllegalStateException("Doris's stream load failed: $reply")
            def n = st.executeQuery('SELECT COUNT(*) FROM demo.sales')
            n.next()
            printf('Doris loaded %,d rows from the Parquet file in %.1f s%n', n.getLong(1), (System.nanoTime() - t0) / 1e9)
        } finally {
            c.close()
        }
    }

    static void docker(String... args) {
        def p = new ProcessBuilder(['docker'] + args.toList()).redirectErrorStream(true).start()
        String out = p.inputStream.text
        if (p.waitFor() != 0 && args[0] != 'rm') throw new IllegalStateException("docker ${args.join(' ')} failed: $out")
    }
}
