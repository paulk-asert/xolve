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

import org.apache.spark.sql.SparkSession

/**
 * Spark's ORDER BY ... LIMIT over Xolve with and without {@link SparkTopK}, against Spark alone, on the
 * CPU: many rows with a cheap score (in random order, and in the worst, each row better than the last),
 * and 384-dimension embeddings scored by VECTOR_COSINE_SIMILARITY. Best of five after two warm-ups.
 * <pre>
 * gradle :xolve-spark:sparkTopKBench -Pargs="/path/for/data 20000000 100000"
 * </pre>
 */
class SparkTopKBench {
    static void main(String[] args) {
        String dir = args.length > 0 ? args[0] : java.nio.file.Files.createTempDirectory('xolve-topk-bench').toString()
        long rows = args.length > 1 ? args[1] as long : 20_000_000L
        int vectors = args.length > 2 ? args[2] as int : 100_000
        int dim = 384
        def spark = SparkSession.builder().master('local[2]').appName('xolve-topk-bench')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false').config('spark.xolve.backend', 'cpu')
                .config('spark.sql.shuffle.partitions', '2').getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        try {
            spark.conf().set('spark.xolve.enabled', 'false')
            String t = "$dir/topk-$rows", v = "$dir/vectors-$vectors-$dim"
            if (!new File(t).exists()) spark.range(0, rows, 1, 4).selectExpr('CAST(id AS INT) id', 'CAST(rand(1) * 1000 AS FLOAT) AS price',
                    'CAST(rand(2) * 50 AS FLOAT) AS qty', 'CAST(id AS DOUBLE) AS rising').write().parquet(t)
            if (!new File(v).exists()) spark.range(vectors).selectExpr('CAST(id AS INT) id',
                    "transform(sequence(0, ${dim - 1}), j -> CAST(sin(id * 12.9898 + j * 78.233) * 43758.5453 % 1 AS FLOAT)) AS emb").write().parquet(v)
            spark.read().parquet(t).createOrReplaceTempView('t')
            spark.read().parquet(v).createOrReplaceTempView('docs')
            def rnd = new Random(3)
            String q = "array(${(0..<dim).collect { String.format('%.6fF', rnd.nextGaussian()) }.join(', ')})"
            def queries = ['random order, k=10'  : 'SELECT id, price * qty AS s FROM t ORDER BY s DESC LIMIT 10',
                           'random order, k=1000': 'SELECT id, price * qty AS s FROM t ORDER BY s DESC LIMIT 1000',
                           'worst order, k=10'   : 'SELECT id, rising * 2 AS s FROM t ORDER BY s DESC LIMIT 10',
                           'embeddings, k=10'    : "SELECT id, vector_cosine_similarity(emb, $q) AS s FROM docs ORDER BY s DESC LIMIT 10"]
            def modes = [['Spark alone', [enabled: 'false']], ['Xolve, top k off', [enabled: 'true', topK: 'false']], ['Xolve, top k on', [enabled: 'true', topK: 'true']]]
            println "$rows rows, $vectors vectors of $dim dimensions, local[2], CPU; best of 5, ms"
            queries.each { String name, String sql ->
                modes.each { String mode, Map<String, String> conf ->
                    conf.each { k, x -> spark.conf().set("spark.xolve.$k", x) }
                    2.times { spark.sql(sql).collectAsList() }
                    long before = XolveBatchIterator.rowsOut.get()
                    long best = (1..5).collect { long t0 = System.nanoTime(); spark.sql(sql).collectAsList(); (System.nanoTime() - t0).intdiv(1_000_000) }.min()
                    long out = (XolveBatchIterator.rowsOut.get() - before).intdiv(5)
                    println String.format('%-22s %-18s %6d   %s', name, mode, best, conf.enabled == 'false' ? '' : String.format('%,d rows to Spark', out))
                }
            }
        } finally {
            spark.stop()
        }
    }
}
