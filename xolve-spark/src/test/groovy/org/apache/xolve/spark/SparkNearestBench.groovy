package org.apache.xolve.spark

import org.apache.spark.sql.SparkSession

/**
 * Spark 4.3's nearest-by join: the best ten of 384-dimension embeddings for each of 10, 100 and 1,000
 * query vectors, by Spark alone, by Spark alone with the query written by hand (scored in the join, only
 * ids through MAX_BY), and with Xolve. Best of three after a warm-up, into Spark's no-op sink.
 * <p>
 * Spark alone sorts every pair with both vectors in it, about 3 KB a pair, so its own join is run for
 * ten queries only (3 GB through the sort at 100,000 rows) unless the third argument is {@code all}
 * (100 queries: 30 GB, which goes to spark.local.dir).
 * <pre>
 * gradle :xolve-spark:sparkNearestBench -Pargs="/path/for/data 100000"
 * </pre>
 */
class SparkNearestBench {
    static void main(String[] args) {
        String dir = args.length > 0 ? args[0] : java.nio.file.Files.createTempDirectory('xolve-vector-bench').toString()
        int rows = args.length > 1 ? args[1] as int : 100_000
        boolean all = args.length > 2 && args[2] == 'all'
        int dim = 384
        def spark = SparkSession.builder().master('local[2]').appName('xolve-nearest-bench')
                .config('spark.sql.extensions', 'org.apache.xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.sql.shuffle.partitions', '2')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        try {
            def vectors = { String path, long from, int n, int files ->
                if (!new File(path).exists()) {
                    spark.conf().set('spark.xolve.enabled', 'false')
                    spark.range(from, from + n, 1, files).selectExpr('CAST(id AS INT) id',
                            "transform(sequence(0, ${dim - 1}), j -> CAST(sin(id * 12.9898 + j * 78.233) * 43758.5453 % 1 AS FLOAT)) AS emb")
                            .write().parquet(path)
                }
                spark.read().parquet(path)
            }
            vectors("$dir/vectors-$rows-$dim", 0, rows, 2).createOrReplaceTempView('docs')
            println "the best 10 of $rows vectors of $dim dimensions for each query, local[2], best of 3 ms"
            [10, 100, 1000].each { int n ->
                vectors("$dir/nearest-queries-$n", 5_000_000, n, 1).createOrReplaceTempView("q$n".toString())
                String join = "SELECT q.id AS q, d.id AS d FROM q$n q JOIN docs d EXACT NEAREST 10 BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)"
                String hand = """SELECT q, explode(best) AS d FROM (SELECT q, max_by(d, s, 10) AS best FROM (
                                 SELECT /*+ BROADCAST(q) */ q.id AS q, d.id AS d, vector_cosine_similarity(q.emb, d.emb) AS s FROM docs d CROSS JOIN q$n q) GROUP BY q)"""
                def modes = [['Spark alone', join, 'false', n <= 10 || all && n <= 100], ['Spark alone, written by hand', hand, 'false', n <= 100],
                             ['Xolve', join, 'true', true], ['Xolve, written by hand', hand, 'true', true]]
                def answers = [:]
                modes.each { String mode, String sql, String xolve, boolean run ->
                    if (!run) { println String.format('%5d queries  %-30s (not run)', n, mode); return }
                    spark.conf().set('spark.xolve.enabled', xolve)
                    def once = { spark.sql(sql).write().format('noop').mode('overwrite').save() }
                    once()
                    long best = (1..3).collect { long t0 = System.nanoTime(); once(); (System.nanoTime() - t0).intdiv(1_000_000) }.min()
                    println String.format('%5d queries  %-30s %6d   %.0f ns a pair', n, mode, best, best * 1e6d / ((double) n * rows))
                    if (n <= 10 || !mode.startsWith('Spark alone') || mode.endsWith('hand')) answers[mode] = spark.sql(sql).collectAsList()*.toString().toSet()
                }
                println "             the same rows every way: ${answers.values().toSet().size() == 1}"
            }
        } finally {
            spark.stop()
        }
    }
}
