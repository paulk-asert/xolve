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

import org.apache.spark.SparkEnv
import org.apache.spark.sql.SparkSession

import java.nio.file.Files
import java.nio.file.Path

/**
 * Spark SQL with Apache Celeborn as its shuffle, with and without Xolve. A Celeborn master and worker
 * run on localhost ({@code celebornDemo} starts them). The aggregate queries run in a Spark session
 * with Spark's own shuffle and then in one with Celeborn's shuffle manager, each with Xolve off and
 * on: Xolve's partial aggregate hands Spark ordinary rows, so Celeborn carries them with no change on
 * either side. All four ways must give the same rows.
 * <p>
 * Usage: CelebornDemo [rows=N] [runs=N] [only=text] [first=celeborn] [xolveFirst=true] [stages=true] [spark.option=value ...]
 *   (which session runs first; Xolve on before off in each; each last run's stage times; settings for both sessions)
 */
class CelebornDemo {

    static final Map<String, List> QUERIES = SparkSqlComparison.QUERIES.findAll { String name, List q -> name.startsWith('aggregate') }

    static void main(String[] argv) {
        def opts = argv.collectEntries { String a -> a.split('=', 2).toList() }
        int rows = (opts.rows ?: '10000000') as int, runs = (opts.runs ?: '3') as int
        def queries = QUERIES.findAll { String name, List q -> !opts.only || name.contains((String) opts.only) }
        waitForWorker()

        // [query name][shuffle][xolve on] -> [rows, best ms]
        Map<String, Map<String, Map<Boolean, List>>> results = [:].withDefault { [:].withDefault { [:] } }
        long celebornBytes = 0
        List<String> order = opts.first == 'celeborn' ? ['Celeborn\'s', 'Spark\'s'] : ['Spark\'s', 'Celeborn\'s']
        order.each { String shuffle ->
            def builder = SparkSession.builder().master('local[2]').appName('xolve-celeborn-demo')
                    .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                    .config('spark.sql.parquet.columnarReaderBatchSize', '65536')
                    .config('spark.ui.enabled', 'false')
                    .config('spark.driver.bindAddress', '127.0.0.1')
                    .config('spark.driver.host', 'localhost')
                    .config('spark.sql.shuffle.partitions', '2')
            opts.findAll { k, v -> k.toString().startsWith('spark.') }.each { k, v -> builder.config(k.toString(), v.toString()) }
            if (shuffle == 'Celeborn\'s') {
                // Celeborn's Spark settings, nothing of Xolve's (its manager declared as Spark 4.3 asks, see
                // CelebornShuffleManager, until Celeborn supports Spark 4.3)
                builder.config('spark.shuffle.manager', CelebornShuffleManager.name)
                        .config('spark.serializer', 'org.apache.spark.serializer.KryoSerializer')
                        .config('spark.celeborn.master.endpoints', 'localhost:9097')
                        .config('spark.celeborn.client.spark.shuffle.writer', 'hash')
                        .config('spark.shuffle.service.enabled', 'false')
                        .config('spark.sql.adaptive.localShuffleReader.enabled', 'false')
            }
            def spark = builder.getOrCreate()
            spark.sparkContext().setLogLevel('ERROR')
            try {
                println "\n${shuffle} shuffle: ${SparkEnv.get().shuffleManager().getClass().name}"
                Path dir = SparkSqlComparison.salesData(spark, rows)
                spark.read().parquet(dir.toString()).createOrReplaceTempView('sales')
                queries.each { String name, List q ->
                    Map<String, String> settings = (Map<String, String>) q[1]
                    settings.each { k, v -> spark.conf().set(k, v) }
                    (opts.xolveFirst == 'true' ? [true, false] : [false, true]).each { boolean engine ->
                        def stages = Collections.synchronizedList([])
                        def listener = new org.apache.spark.scheduler.SparkListener() {
                            void onStageCompleted(org.apache.spark.scheduler.SparkListenerStageCompleted e) {
                                def i = e.stageInfo()
                                stages << "${i.numTasks()} task(s) ${((long) i.completionTime().get()) - ((long) i.submissionTime().get())} ms"
                            }
                        }
                        results[name][shuffle][engine] = SparkSqlComparison.run(spark, (String) q[0], engine, runs) {
                            if (opts.stages) spark.sparkContext().addSparkListener(listener)
                        }
                        if (opts.stages) {
                            Thread.sleep(500)                     // the listener bus delivers the last stage's event late
                            spark.sparkContext().removeSparkListener(listener)
                            println "  [$name, $shuffle shuffle, Xolve ${engine ? 'on' : 'off'}] last run's stages: ${stages}"
                        }
                    }
                    settings.keySet().each { spark.conf().unset(it) }
                }
                if (shuffle == 'Celeborn\'s') celebornBytes = storedBytes()
            } finally {
                spark.stop()
            }
        }

        int failures = 0
        queries.keySet().each { String name ->
            def r = results[name]
            def reference = r['Spark\'s'][false][0]
            boolean same = [r['Spark\'s'][true], r['Celeborn\'s'][false], r['Celeborn\'s'][true]].every { it[0] == reference }
            if (!same) failures++
            println "\n=== $name"
            println "  results  : ${same ? "identical all four ways (${reference.size()} rows)" : 'DIFFERENT'}"
            println "  time     : Spark's shuffle: Spark alone ${r['Spark\'s'][false][1]} ms, with Xolve ${r['Spark\'s'][true][1]} ms"
            println "             Celeborn's shuffle: Spark alone ${r['Celeborn\'s'][false][1]} ms, with Xolve ${r['Celeborn\'s'][true][1]} ms (best of $runs)"
        }
        println "\nCeleborn's worker stored ${String.format('%,d', celebornBytes)} bytes of shuffle data in ${System.getProperty('xolve.celeborn.storage')}"
        if (failures) throw new IllegalStateException("$failures quer${failures == 1 ? 'y' : 'ies'} gave different rows")
        if (celebornBytes == 0) throw new IllegalStateException('no shuffle data reached the Celeborn worker')
    }

    /** the worker registers with the master a few seconds after it starts */
    static void waitForWorker() {
        for (int i = 0; i < 60; i++) {
            try {
                if (new URL('http://localhost:9098/api/v1/workers').text.contains('"host"')) return
            } catch (IOException ignored) {}
            Thread.sleep(1000)
        }
        throw new IllegalStateException("no Celeborn worker registered with the master on localhost:9097 (logs: ${System.getProperty('xolve.celeborn.logs')})")
    }

    /** the shuffle data under the worker's storage directory (it's removed when the application ends) */
    static long storedBytes() {
        Path storage = Path.of(System.getProperty('xolve.celeborn.storage'))
        Files.walk(storage).withCloseable { s -> s.filter { Files.isRegularFile(it) }.mapToLong { Files.size(it) }.sum() }
    }
}
