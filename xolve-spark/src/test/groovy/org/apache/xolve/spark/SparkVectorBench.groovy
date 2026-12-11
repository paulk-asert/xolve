package org.apache.xolve.spark

import org.apache.spark.sql.SparkSession

/**
 * Spark's vector similarities with and without Xolve: 384-dimension embeddings (a small sentence
 * model's size), VECTOR_COSINE_SIMILARITY of each against a constant into Spark's no-op sink, and
 * the best ten. Spark alone, Xolve on the CPU (exact), and on the GPU (in float, drift allowed, when
 * the device has no fp64). Best of five, after a warm-up; Xolve's kernel time is the five runs' mean.
 * <pre>
 * gradle :xolve-spark:sparkVectorBench -Pargs="/path/for/data 100000"
 * </pre>
 */
class SparkVectorBench {
    static void main(String[] args) {
        String dir = args.length > 0 ? args[0] : java.nio.file.Files.createTempDirectory('xolve-vector-bench').toString()
        int rows = args.length > 1 ? args[1] as int : 100_000
        int dim = 384
        def spark = SparkSession.builder().master('local[2]').appName('xolve-vector-bench')
                .config('spark.sql.extensions', 'org.apache.xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false')
                .config('spark.sql.shuffle.partitions', '2')
                .getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        try {
            String path = "$dir/vectors-$rows-$dim"
            if (!new File(path).exists()) {
                spark.conf().set('spark.xolve.enabled', 'false')
                spark.range(rows).selectExpr('CAST(id AS INT) id',
                        "transform(sequence(0, ${dim - 1}), j -> CAST(sin(id * 12.9898 + j * 78.233) * 43758.5453 % 1 AS FLOAT)) AS emb")
                        .write().parquet(path)
            }
            spark.read().parquet(path).createOrReplaceTempView('docs')
            def rnd = new Random(3)
            String q = "array(${(0..<dim).collect { String.format('%.6fF', rnd.nextGaussian()) }.join(', ')})"
            def queries = [all  : "SELECT id, vector_cosine_similarity(emb, $q) AS s FROM docs",
                           top10: "SELECT id, vector_cosine_similarity(emb, $q) AS s FROM docs ORDER BY s DESC LIMIT 10"]
            def modes = [['Spark alone', [enabled: 'false']], ['Xolve, CPU', [enabled: 'true', backend: 'cpu']],
                         ['Xolve, GPU', [enabled: 'true', backend: 'gpu', allowDrift: 'true', minCost: '0']]]
            println "$rows vectors of $dim dimensions, local[2], best of 5 ms"
            queries.each { String name, String sql ->
                modes.each { String mode, Map<String, String> conf ->
                    ['enabled', 'backend', 'allowDrift', 'minCost'].each { spark.conf().unset("spark.xolve.$it") }
                    conf.each { k, v -> spark.conf().set("spark.xolve.$k", v) }
                    XolvePlanning.decisions.clear()
                    def run = { name == 'all' ? spark.sql(sql).write().format('noop').mode('overwrite').save() : spark.sql(sql).collectAsList() }
                    run()
                    String decision = XolvePlanning.decisions.find { it.startsWith('offload') || it.startsWith('keep') } ?: '-'
                    long kernel0 = XolveBatchIterator.kernelNanos.get()
                    long best = (1..5).collect { long t0 = System.nanoTime(); run(); (System.nanoTime() - t0).intdiv(1_000_000) }.min()
                    long kernel = (XolveBatchIterator.kernelNanos.get() - kernel0).intdiv(5_000_000)
                    println String.format('%-6s %-12s %6d   %s', name, mode, best, conf.enabled == 'false' ? '' : "kernel ${kernel} ms a run; $decision")
                }
            }
        } finally {
            spark.stop()
        }
    }
}
