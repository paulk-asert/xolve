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
package xolve.kafka

import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.BinaryEncoder
import org.apache.avro.io.EncoderFactory
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.Table
import org.apache.iceberg.hadoop.HadoopTables
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.ByteArraySerializer
import xolve.exec.CpuBackend
import xolve.iceberg.XolveIceberg
import xolve.io.SalesData
import xolve.sql.XolveSql

import java.nio.file.Files
import java.nio.file.Path

/**
 * Kafka, through Iceberg: Avro records produced to an Apache Kafka topic, Apache Iceberg's own Kafka
 * Connect sink committing them to an Iceberg table (a snapshot every few seconds), and Xolve querying
 * the table's latest snapshot, as a batch engine does. Nothing of Xolve's reads Kafka: the sink turns
 * the stream into Parquet files, and Xolve does what it does with files.
 *
 * Kafka runs in Docker (apache/kafka-native, port 19092 on localhost); Kafka Connect runs in a JVM of
 * its own (its classpath from the build: Connect, Iceberg's sink, Hadoop for the Hadoop catalog, and
 * AvroBinaryConverter). Two waves of rows; after each, the same queries, checked against the rows as
 * produced.
 *
 * Options: rows=1000000 (per wave), keepKafka=true.
 */
class KafkaIcebergDemo {
    static final String KAFKA = 'xolve-kafka'
    static final String KAFKA_IMAGE = 'apache/kafka-native:4.4.0'
    static final String BOOTSTRAP = 'localhost:19092'

    static final Schema SCHEMA = new Schema.Parser().parse('''
        {"type": "record", "name": "sales", "namespace": "xolve.demo", "fields": [
          {"name": "id", "type": "int"}, {"name": "region", "type": "int"}, {"name": "price", "type": "float"},
          {"name": "qty", "type": ["null", "float"], "default": null}, {"name": "tax", "type": "float"},
          {"name": "category", "type": "string"}, {"name": "review", "type": ["null", "string"], "default": null}]}''')

    /** a sales row, as an Avro binary record */
    static class AvroSales {
        final GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(SCHEMA)
        final ByteArrayOutputStream out = new ByteArrayOutputStream(64)
        BinaryEncoder encoder

        byte[] encode(Map<String, Object> row) {
            def r = new GenericData.Record(SCHEMA)
            row.each { k, v -> r.put(k, v) }
            out.reset()
            encoder = EncoderFactory.get().binaryEncoder(out, encoder)
            writer.write(r, encoder)
            encoder.flush()
            out.toByteArray()
        }
    }

    static final String QUERY = '''SELECT region, COUNT(*) AS n, SUM(price * qty) AS revenue FROM sales
                                   WHERE price > 20 AND qty IS NOT NULL GROUP BY region'''
    static final String ONE_REGION = '''SELECT COUNT(*) AS n, SUM(price * qty) AS revenue FROM sales
                                        WHERE region = 3 AND price > 20 AND qty IS NOT NULL'''

    static void main(String[] args) {
        Map<String, String> opts = args.collectEntries { it.split('=', 2) as List }
        int rows = (opts.rows ?: '1000000') as int
        Path work = Path.of(System.getProperty('xolve.kafka.work', 'build/kafka-demo')).toAbsolutePath()
        work.toFile().deleteDir()
        Files.createDirectories(work)
        Path warehouse = work.resolve('warehouse')

        Process connect = null
        try {
            startKafka()
            Admin.create([(org.apache.kafka.clients.admin.AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG): BOOTSTRAP]).withCloseable { admin ->
                admin.createTopics([new NewTopic('sales', 4, (short) 1), new NewTopic('control-iceberg', 1, (short) 1)]).all().get()
            }
            connect = startConnect(work, warehouse)
            Process c = connect
            Runtime.runtime.addShutdownHook(new Thread({ c.destroy() }))

            Map<Integer, double[]> expected = [:].withDefault { new double[2] }   // region -> [n, revenue]
            long produced = 0
            for (int wave = 1; wave <= 2; wave++) {
                long t0 = System.nanoTime()
                produce(rows, 42L + wave, (int) produced, expected)
                produced += rows
                printf('%nwave %d: %,d Avro records produced to Kafka topic sales (4 partitions) in %.1f s%n',
                        wave, rows, (System.nanoTime() - t0) / 1e9)
                Table table = waitForRows(warehouse.resolve('demo/sales'), produced, connect, work)
                printf('Iceberg\'s sink has committed them, %.1f s after the first record: %,d rows in %d data files, %d snapshot(s) so far%n',
                        (System.nanoTime() - t0) / 1e9, produced, table.currentSnapshot().summary()['total-data-files'] as int,
                        table.snapshots().size())
                query(warehouse.resolve('demo/sales'), expected)
            }
        } finally {
            connect?.destroy()
            connect?.waitFor()
            if (opts.keepKafka != 'true') docker('rm', '-f', KAFKA)
        }
    }

    static void produce(int rows, long seed, int firstId, Map<Integer, double[]> expected) {
        def codec = new AvroSales()
        new KafkaProducer<byte[], byte[]>([
                'bootstrap.servers': BOOTSTRAP, 'linger.ms': 20, 'batch.size': 262_144, 'compression.type': 'lz4'],
                new ByteArraySerializer(), new ByteArraySerializer()).withCloseable { producer ->
            SalesData.rows(rows, seed, firstId).each { Map<String, Object> r ->
                producer.send(new ProducerRecord<byte[], byte[]>('sales', codec.encode(r)))
                float price = r.price as float
                if (price > 20f && r.qty != null) {
                    double[] e = expected[r.region as int]
                    e[0]++
                    e[1] += (double) (price * (r.qty as float))        // FLOAT * FLOAT, as SQL computes it
                }
            }
            producer.flush()
        }
    }

    /** until the table's latest snapshot holds every row produced */
    static Table waitForRows(Path location, long rows, Process connect, Path work) {
        long deadline = System.currentTimeMillis() + 300_000
        while (true) {
            if (!connect.alive) throw new IllegalStateException("Kafka Connect stopped: see ${work.resolve('connect.log')}")
            if (Files.exists(location.resolve('metadata'))) {
                Table t = new HadoopTables(new Configuration()).load(location.toString())
                def total = t.currentSnapshot()?.summary()?.get('total-records')
                if (total != null && (total as long) >= rows) return t
            }
            if (System.currentTimeMillis() > deadline) throw new IllegalStateException("the sink didn't commit $rows rows in 5 minutes: see ${work.resolve('connect.log')}")
            Thread.sleep(1000)
        }
    }

    static void query(Path location, Map<Integer, double[]> expected) {
        def sql = new XolveSql().table('sales', XolveIceberg.load(location.toString()).sqlTable())
        def backend = new CpuBackend()
        List<List<Object>> got = null
        long best = Long.MAX_VALUE
        3.times {
            long t = System.nanoTime()
            got = sql.execute(QUERY, backend).rows
            best = Math.min(best, System.nanoTime() - t)
        }
        println "Xolve over the latest snapshot (${Math.round(best / 1e6d)} ms, best of 3): ${sql.plan(QUERY).describe[0]}"
        println 'region          n         revenue'
        boolean same = got.size() == expected.size()
        got.sort { it[0] as int }.each { r ->
            double[] e = expected[r[0] as int]
            printf('%6d  %9d  %14.2f%n', r[0], r[1], r[2])
            same &= (r[1] as long) == (long) e[0] && Math.abs((r[2] as double) - e[1]) <= 1e-5 * Math.abs(e[1])
        }
        println same ? 'the same as the rows produced (revenue within 1e-5)' : 'DIFFERENT from the rows produced'
        def one = sql.execute(ONE_REGION, backend).rows[0]
        double[] e3 = expected[3]
        boolean same3 = (one[0] as long) == (long) e3[0] && Math.abs((one[1] as double) - e3[1]) <= 1e-5 * Math.abs(e3[1])
        println "region 3 alone: ${sql.plan(ONE_REGION).describe[0]}: n ${one[0]}, ${same3 ? 'the same' : 'DIFFERENT'}"
    }

    // ---- Kafka in Docker (KRaft, one node), its client port on localhost only

    static void startKafka() {
        docker('rm', '-f', KAFKA)
        println "starting Apache Kafka ($KAFKA_IMAGE) in Docker, port 19092 on 127.0.0.1"
        docker('run', '-d', '--name', KAFKA, '-p', '127.0.0.1:19092:19092',
                '-e', 'KAFKA_NODE_ID=1', '-e', 'KAFKA_PROCESS_ROLES=broker,controller',
                '-e', 'KAFKA_LISTENERS=PLAINTEXT://:19092,CONTROLLER://:9093',
                '-e', "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://$BOOTSTRAP".toString(),
                '-e', 'KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER',
                '-e', 'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT',
                '-e', 'KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093',
                '-e', 'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1', '-e', 'KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1',
                '-e', 'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1', '-e', 'KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0', KAFKA_IMAGE)
        for (int i = 0; ; i++) {
            try {
                Admin.create(['bootstrap.servers': BOOTSTRAP, 'request.timeout.ms': 3000, 'default.api.timeout.ms': 5000] as Map<String, Object>)
                        .withCloseable { it.describeCluster().nodes().get() }
                return
            } catch (Exception e) {
                if (i > 60) throw new IllegalStateException("Kafka didn't answer on $BOOTSTRAP (docker logs $KAFKA)", e)
                Thread.sleep(1000)
            }
        }
    }

    // ---- Kafka Connect, standalone, with Iceberg's sink: a table in a Hadoop catalog, partitioned by region

    static Process startConnect(Path work, Path warehouse) {
        work.resolve('worker.properties').toFile().text = """\
            bootstrap.servers=$BOOTSTRAP
            key.converter=org.apache.kafka.connect.storage.StringConverter
            value.converter=xolve.kafka.AvroBinaryConverter
            value.converter.schema=${SCHEMA.toString()}
            offset.storage.file.filename=${work.resolve('offsets')}
            offset.flush.interval.ms=5000
            listeners=http://127.0.0.1:18083
            """.stripIndent()
        work.resolve('iceberg-sink.properties').toFile().text = """\
            name=iceberg-sales
            connector.class=org.apache.iceberg.connect.IcebergSinkConnector
            tasks.max=2
            topics=sales
            iceberg.tables=demo.sales
            iceberg.tables.auto-create-enabled=true
            iceberg.tables.default-partition-by=region
            iceberg.catalog.catalog-impl=org.apache.iceberg.hadoop.HadoopCatalog
            iceberg.catalog.warehouse=${warehouse.toUri()}
            iceberg.control.topic=control-iceberg
            iceberg.control.commit.interval-ms=5000
            """.stripIndent()
        work.resolve('log4j.properties').toFile().text = '''\
            log4j.rootLogger=INFO, stdout
            log4j.appender.stdout=org.apache.log4j.ConsoleAppender
            log4j.appender.stdout.layout=org.apache.log4j.PatternLayout
            log4j.appender.stdout.layout.ConversionPattern=[%d] %p %m (%c)%n
            '''.stripIndent()
        println "starting Kafka Connect (standalone) with Apache Iceberg's sink, log in ${work.resolve('connect.log')}"
        new ProcessBuilder(System.getProperty('xolve.connect.java'), "-Dlog4j.configuration=${work.resolve('log4j.properties').toUri()}".toString(),
                '-cp', System.getProperty('xolve.connect.cp'), 'org.apache.kafka.connect.cli.ConnectStandalone',
                work.resolve('worker.properties').toString(), work.resolve('iceberg-sink.properties').toString())
                .redirectErrorStream(true).redirectOutput(work.resolve('connect.log').toFile()).start()
    }

    static void docker(String... args) {
        def p = new ProcessBuilder(['docker'] + args.toList()).redirectErrorStream(true).start()
        String out = p.inputStream.text
        if (p.waitFor() != 0 && args[0] != 'rm') throw new IllegalStateException("docker ${args.join(' ')} failed: $out")
    }
}
