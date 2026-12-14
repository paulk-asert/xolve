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
package xolve.ginq

import groovy.sql.GroovyRowResult
import groovy.sql.Sql

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager

/**
 * GINQ's SQL backend (GEP-26, groovy-ginq-sql, apache/groovy#2658) over two engines: Xolve, through its
 * Arrow Flight SQL service and Arrow's Flight SQL JDBC driver, and Apache Doris, through MySQL's JDBC
 * driver. Groovy translates each GINQ query to SQL as it compiles (strict: a query it can't translate
 * doesn't compile), the captured variables become parameters ({@code ?}), and the engine runs it.
 * For Xolve, the native provider's ANSI SQL; for Doris, jOOQ's MySQL dialect (LIMIT, not FETCH).
 * The answers are compared.
 *
 * Options: doris=false (Xolve only), keepDoris=true (leave the container running).
 */
class GinqSqlDemo {
    static final String DORIS = 'xolve-ginq-doris'
    static final String DORIS_IMAGE = 'apache/doris:all-in-one-4.1.5'

    /** groovy.sql.Sql, keeping the SQL and parameters each GINQ query sent */
    static class Recording extends Sql {
        String last
        List<Object> lastParams
        Recording(Connection c) { super(c) }
        List<GroovyRowResult> rows(String sql, List<Object> params) {
            last = sql
            lastParams = params
            super.rows(sql, params)
        }
    }

    // ---- the queries: each written once per provider, the same GINQ

    static List revenueXolve(Sql db, float minPrice) {
        GQL(provider: 'native-sql', dataSource: db) {
            from s in 'sales'
            where s.price > minPrice && s.qty != null
            groupby s.category into g
            orderby g.category
            select g.category, g.count() as orders, g.sum(s -> s.price * s.qty) as revenue
        }.toList()
    }

    static List revenueDoris(Sql db, float minPrice) {
        GQL(provider: 'jooq-sql', dialect: 'MYSQL', dataSource: db) {
            from s in 'sales'
            where s.price > minPrice && s.qty != null
            groupby s.category into g
            orderby g.category
            select g.category, g.count() as orders, g.sum(s -> s.price * s.qty) as revenue
        }.toList()
    }

    static List busyRegionsXolve(Sql db, float maxPrice, long minOrders) {
        GQL(provider: 'native-sql', dataSource: db) {
            from s in 'sales'
            where s.price < maxPrice && s.qty != null
            groupby s.region into g
            having g.count() > minOrders
            orderby g.region
            select g.region, g.count() as orders, g.avg(s -> s.price) as avgPrice
        }.toList()
    }

    static List busyRegionsDoris(Sql db, float maxPrice, long minOrders) {
        GQL(provider: 'jooq-sql', dialect: 'MYSQL', dataSource: db) {
            from s in 'sales'
            where s.price < maxPrice && s.qty != null
            groupby s.region into g
            having g.count() > minOrders
            orderby g.region
            select g.region, g.count() as orders, g.avg(s -> s.price) as avgPrice
        }.toList()
    }

    static List topXolve(Sql db, int region) {
        GQL(provider: 'native-sql', dataSource: db) {
            from s in 'sales'
            where s.region == region && s.qty != null
            orderby s.price in desc, s.id
            limit 5
            select s.id, s.category, s.price, s.qty
        }.toList()
    }

    static List gardenXolve(Sql db, String category) {
        GQL(provider: 'native-sql', dataSource: db) {
            from s in 'sales'
            where s.category == category
            groupby s.region into g
            orderby g.region
            select g.region, g.count() as orders
        }.toList()
    }

    static List topDoris(Sql db, int region) {
        GQL(provider: 'jooq-sql', dialect: 'MYSQL', dataSource: db) {
            from s in 'sales'
            where s.region == region && s.qty != null
            orderby s.price in desc, s.id
            limit 5
            select s.id, s.category, s.price, s.qty
        }.toList()
    }

    static List gardenDoris(Sql db, String category) {
        GQL(provider: 'jooq-sql', dialect: 'MYSQL', dataSource: db) {
            from s in 'sales'
            where s.category == category
            groupby s.region into g
            orderby g.region
            select g.region, g.count() as orders
        }.toList()
    }

    static void main(String[] args) {
        Map<String, String> opts = args.collectEntries { it.split('=', 2) as List }
        Path sales = Path.of(System.getProperty('xolve.sales'))
        int port = Integer.getInteger('xolve.flight.port', 32012)

        // Xolve's Flight SQL service in a JVM of its own (Xolve's Groovy, not this one), stopped however this ends
        Process server = startXolve(port, sales)
        Runtime.runtime.addShutdownHook(new Thread({ server.destroy() }))
        def engine = new Recording(connect("jdbc:arrow-flight-sql://localhost:$port/?useEncryption=false", 60))
        Recording doris = null
        if (opts.doris != 'false') doris = new Recording(startDoris(sales))
        try {
            def queries = [
                    ['revenue per category, price > 150', { Sql db -> revenueXolve(db, 150f) }, { Sql db -> revenueDoris(db, 150f) }],
                    ['regions with over 60,000 orders under 50', { Sql db -> busyRegionsXolve(db, 50f, 60_000L) }, { Sql db -> busyRegionsDoris(db, 50f, 60_000L) }],
                    ['the five dearest orders in region 3', { Sql db -> topXolve(db, 3) }, { Sql db -> topDoris(db, 3) }],
                    ['garden orders per region: a string predicate', { Sql db -> gardenXolve(db, 'garden') }, { Sql db -> gardenDoris(db, 'garden') }]]
            queries.each { String title, Closure onXolve, Closure onDoris ->
                println "\n== $title"
                Map x
                try {
                    x = timed(engine, onXolve)
                } catch (java.sql.SQLException e) {
                    println "Xolve refused: ${engine.last}\n    with ${engine.lastParams}\n    ${e.message.readLines()[0]}"
                    if (doris) {
                        def d = timed(doris, onDoris)
                        println "Doris (${d.ms} ms) ran: ${doris.last}\n    with ${doris.lastParams}"
                        printRows(d.rows)
                    }
                    return
                }
                println "Xolve (${x.ms} ms) ran: ${engine.last}\n    with ${engine.lastParams}"
                printRows(x.rows)
                if (doris) {
                    def d = timed(doris, onDoris)
                    println "Doris (${d.ms} ms) ran: ${doris.last}\n    with ${doris.lastParams}"
                    println same(x.rows, d.rows) ? 'the same answer from both' : "DIFFERENT: Doris gave\n${d.rows.join('\n')}"
                }
            }
        } finally {
            engine.close()
            doris?.close()
            if (doris && opts.keepDoris != 'true') docker('rm', '-f', DORIS)
            server.destroy()
        }
    }

    /** java and the classpath of Xolve's Flight SQL service, from the build (xolve.server.java, xolve.server.cp) */
    static Process startXolve(int port, Path sales) {
        def log = Path.of(System.getProperty('xolve.server.log', 'flight-server.log')).toFile()
        new ProcessBuilder(System.getProperty('xolve.server.java'), '--add-opens=java.base/java.nio=ALL-UNNAMED',
                '--add-opens=java.base/java.lang=ALL-UNNAMED', '--enable-native-access=ALL-UNNAMED', '--enable-preview',
                '-Darrow.allocation.manager.type=Unsafe', '-cp', System.getProperty('xolve.server.cp'),
                'xolve.flight.XolveFlightSqlServer', 'host=localhost', "port=$port".toString(), 'backend=cpu',
                "sales=$sales".toString()).redirectErrorStream(true).redirectOutput(log).start()
    }

    /** best of three */
    static Map timed(Sql db, Closure query) {
        List rows = null
        long best = Long.MAX_VALUE
        3.times {
            long t = System.nanoTime()
            rows = query(db)
            best = Math.min(best, System.nanoTime() - t)
        }
        [rows: rows, ms: Math.round(best / 1e6d)]
    }

    static void printRows(List rows) {
        if (!rows) { println '(no rows)'; return }
        def cols = rows[0].keySet().toList()
        def cells = rows.collect { r -> cols.collect { c -> def v = r[c]; v instanceof Double || v instanceof Float ? String.format('%.2f', v) : String.valueOf(v) } }
        def widths = cols.withIndex().collect { c, i -> ([c.toString().length()] + cells*.get(i)*.length()).max() }
        println cols.withIndex().collect { c, i -> c.toString().padRight(widths[i]) }.join('  ')
        cells.each { r -> println r.withIndex().collect { v, i -> v.padLeft(widths[i]) }.join('  ') }
    }

    /** row by row, column by column (by position: the engines name columns in their own case); floats to 1e-5 */
    static boolean same(List a, List b) {
        a.size() == b.size() && [a, b].transpose().every { ra, rb ->
            def va = ra.values().toList(), vb = rb.values().toList()
            va.size() == vb.size() && [va, vb].transpose().every { x, y ->
                if (x instanceof Number && y instanceof Number) {
                    double dx = x as double, dy = y as double
                    return Math.abs(dx - dy) <= 1e-5 * Math.max(1d, Math.max(Math.abs(dx), Math.abs(dy)))
                }
                String.valueOf(x) == String.valueOf(y)
            }
        }
    }

    static Connection connect(String url, int tries) {
        for (int i = 0; ; i++) {
            try { return DriverManager.getConnection(url, 'root', '') } catch (Exception e) {
                if (i >= tries) throw e
                Thread.sleep(2000)
            }
        }
    }

    // ---- Apache Doris in Docker, ports on localhost only, loaded with the same Parquet files

    static Connection startDoris(Path sales) {
        docker('rm', '-f', DORIS)
        println "starting Apache Doris ($DORIS_IMAGE) in Docker, ports on 127.0.0.1"
        docker('run', '-d', '--name', DORIS, '-e', 'SKIP_CHECK_ULIMIT=true',
                '-p', '127.0.0.1:9030:9030', '-p', '127.0.0.1:8030:8030', '-p', '127.0.0.1:8040:8040', DORIS_IMAGE)
        def c = connect('jdbc:mysql://localhost:9030/', 180)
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
                      tax FLOAT NOT NULL, category VARCHAR(16) NOT NULL, review VARCHAR(64) NULL)
                      DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4 PROPERTIES ("replication_num" = "1")''')
        long t0 = System.nanoTime()
        Files.list(sales).filter { it.toString().endsWith('.parquet') }.sorted().forEach { Path f ->
            def p = new ProcessBuilder('curl', '-sS', '-u', 'root:', '-H', 'Expect: 100-continue', '-H', 'format: parquet',
                    '-T', f.toString(), 'http://127.0.0.1:8040/api/demo/sales/_stream_load').redirectErrorStream(true).start()
            String reply = p.inputStream.text
            if (p.waitFor() != 0 || !reply.contains('"Status": "Success"')) throw new IllegalStateException("Doris's stream load failed: $reply")
        }
        def n = st.executeQuery('SELECT COUNT(*) FROM demo.sales')
        n.next()
        printf('Doris loaded %,d rows from %s in %.1f s%n', n.getLong(1), sales, (System.nanoTime() - t0) / 1e9)
        st.close()
        c.catalog = 'demo'
        c
    }

    static void docker(String... args) {
        def p = new ProcessBuilder(['docker'] + args.toList()).redirectErrorStream(true).start()
        String out = p.inputStream.text
        if (p.waitFor() != 0 && args[0] != 'rm') throw new IllegalStateException("docker ${args.join(' ')} failed: $out")
    }
}
