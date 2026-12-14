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
 * When Xolve's DECIMAL sums are worth taking from Spark: TPC-H's lineitem (made by SparkTpch) summed
 * 1, 2 and 4 times, with 2%, 30% and all of its rows kept, into one group, 7 and many. Spark alone,
 * Xolve on the CPU, and Xolve's default settings, which should follow the faster of the two.
 * Best of five after a warm-up.
 * <pre>
 * gradle :xolve-spark:sparkDecimalBench -Pargs="/path/for/data 1"
 * </pre>
 */
class SparkDecimalBench {
    static void main(String[] args) {
        def spark = SparkSession.builder().master('local[4]').appName('xolve-decimal-bench')
                .config('spark.sql.extensions', 'xolve.spark.XolveSparkExtensions')
                .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '4').getOrCreate()
        spark.sparkContext().setLogLevel('ERROR')
        try {
            spark.conf().set('spark.xolve.enabled', 'false')
            SparkTpch.table(spark, io.trino.tpch.TpchTable.LINE_ITEM, "${args[0]}/sf${args[1]}", args[1] as double, false)
            def sums = ['sum(l_extendedprice)', 'sum(l_extendedprice * (1 - l_discount))', 'avg(l_quantity)', 'sum(l_extendedprice * l_tax)']
            println String.format('%-5s %-6s %-12s %7s %7s %8s', 'sums', 'kept', 'groups', 'Spark', 'CPU', 'default')
            ['': 'none', 'l_linenumber': '7', 'l_partkey': '200,000', 'l_orderkey': '1,500,000'].each { String key, String groups ->
                ['2%': "l_shipdate < DATE'1992-06-15'", '30%': "l_shipdate < DATE'1994-02-15'", 'all': 'l_shipdate IS NOT NULL'].each { String kept, String where ->
                    [1, 2, 4].each { int n ->
                        String sql = "SELECT ${key ? key + ', ' : ''}${sums.take(n).withIndex().collect { s, i -> "$s AS s$i" }.join(', ')} FROM lineitem WHERE $where${key ? " GROUP BY $key" : ''}"
                        def ms = [[enabled: 'false'], [enabled: 'true', backend: 'cpu'], [enabled: 'true', backend: 'gpu']].collect { Map<String, String> conf ->
                            conf.each { k, v -> spark.conf().set("spark.xolve.$k".toString(), v) }
                            def run = { spark.sql(sql).write().format('noop').mode('overwrite').save() }
                            run()
                            (1..5).collect { long t = System.nanoTime(); run(); (System.nanoTime() - t).intdiv(1_000_000) }.min()
                        }
                        println String.format('%-5d %-6s %-12s %7d %7d %8d', n, kept, groups, ms[0], ms[1], ms[2])
                    }
                }
            }
        } finally {
            spark.stop()
        }
    }
}
