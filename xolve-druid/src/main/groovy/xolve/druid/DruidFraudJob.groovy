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
package xolve.druid

import groovy.transform.CompileStatic
import xolve.Query
import xolve.ai.FraudModel
import xolve.expr.Arith
import xolve.expr.Col
import xolve.expr.Expr

import static xolve.ops.HashAggregate.*

/**
 * Xolve's half of the fraud story with Apache Druid: score every transaction with the fraud model (one fused kernel, on
 * the GPU or the CPU), then aggregate per region and hour of day into what a serving layer needs: counts and sums that add
 * up, and sketches that merge. The sketches are the DataSketches kinds Druid merges at query time: HLL (HLLSketchMerge,
 * APPROX_COUNT_DISTINCT_DS_HLL) and KLL doubles (KllDoublesSketch). The rows go into an Iceberg table of a catalog
 * (Apache Polaris), which Druid ingests through the same catalog.
 */
@CompileStatic
class DruidFraudJob {
    static final String TABLE = 'fraud_hourly'

    /** per region and hour: transactions, money, expected frauds, money at risk, and the sketches */
    static Query hourly(FraudModel model, Object... transactions) {
        Expr score = model.expr()
        Query.parquet(transactions).filter('amount > 0')
                .project(region: 'region', hour: 'hour_of_day', id: 'id', amount: 'amount', score: score,
                        at_risk: new Arith('*', new Col('amount'), score))
                .aggregate(['region', 'hour'], count(null, 'n'), sum('amount', 'total'), sum('score', 'expected_frauds'),
                        sum('at_risk', 'at_risk'), hllSketch('id', 'hll_txn'), kllSketch('score', 'kll_score'), kllSketch('amount', 'kll_amount'))
    }

    /**
     * Druid's ingestion of the table through an Iceberg REST catalog. Druid reads the table's metadata with Iceberg's
     * library and the data files with its own S3 input source, so both need the store ({@code s3}: endpoint, key, secret).
     * The hour of day becomes Druid's time, on {@code day}; HLL and KLL columns are merged as they are ingested (rollup).
     */
    static Map<String, Object> ingestion(String catalogUri, Map<String, String> catalog, String namespace, Map<String, String> s3, String day = '2026-12-15') {
        [type: 'index_parallel', spec: [
                ioConfig: [type: 'index_parallel',
                           inputSource: [type: 'iceberg', tableName: TABLE, namespace: namespace,
                                         icebergCatalog: [type: 'rest', catalogUri: catalogUri,
                                                          catalogProperties: catalog + ['io-impl': 'org.apache.iceberg.hadoop.HadoopFileIO']],
                                         warehouseSource: [type: 's3',
                                                           endpointConfig: [url: s3.endpoint, signingRegion: s3.region ?: 'us-west-2'],
                                                           clientConfig: [enablePathStyleAccess: true, protocol: s3.endpoint.startsWith('https') ? 'https' : 'http'],
                                                           properties: [accessKeyId: [type: 'default', password: s3.key], secretAccessKey: [type: 'default', password: s3.secret]]]],
                           inputFormat: [type: 'parquet', binaryAsString: false]],
                dataSchema: [dataSource: TABLE,
                             timestampSpec: [column: '!!no time column!!', missingValue: "${day}T00:00:00Z".toString()],
                             transformSpec: [transforms: [[type: 'expression', name: '__time', expression: "timestamp_parse('$day') + hour * 3600000".toString()]]],
                             dimensionsSpec: [dimensions: [[type: 'long', name: 'region'], [type: 'long', name: 'hour']]],
                             metricsSpec: [[type: 'longSum', name: 'n', fieldName: 'n'], [type: 'doubleSum', name: 'total', fieldName: 'total'],
                                           [type: 'doubleSum', name: 'expected_frauds', fieldName: 'expected_frauds'],
                                           [type: 'doubleSum', name: 'at_risk', fieldName: 'at_risk'],
                                           [type: 'HLLSketchMerge', name: 'hll_txn', fieldName: 'hll_txn', lgK: 12, tgtHllType: 'HLL_8'],
                                           [type: 'KllDoublesSketch', name: 'kll_score', fieldName: 'kll_score'],
                                           [type: 'KllDoublesSketch', name: 'kll_amount', fieldName: 'kll_amount']],
                             granularitySpec: [segmentGranularity: 'day', queryGranularity: 'hour', rollup: true,
                                               intervals: ["$day/P1D".toString()]]],
                tuningConfig: [type: 'index_parallel', maxNumConcurrentSubTasks: 1]]] as Map<String, Object>
    }

    /** by region over some hours: transactions, expected frauds, money at risk, distinct transactions and the p99 score, merged by Druid */
    static Map<String, Object> byRegion(String interval) {
        [queryType: 'groupBy', dataSource: TABLE, granularity: 'all', intervals: [interval], dimensions: [[type: 'default', dimension: 'region', outputName: 'region', outputType: 'LONG']],
         aggregations: [[type: 'longSum', name: 'txns', fieldName: 'n'], [type: 'doubleSum', name: 'frauds', fieldName: 'expected_frauds'],
                        [type: 'doubleSum', name: 'at_risk', fieldName: 'at_risk'],
                        [type: 'HLLSketchMerge', name: 'hll', fieldName: 'hll_txn', lgK: 12, tgtHllType: 'HLL_8'],
                        [type: 'KllDoublesSketch', name: 'kll', fieldName: 'kll_score']],
         postAggregations: [[type: 'HLLSketchEstimate', name: 'distinct', field: [type: 'fieldAccess', fieldName: 'hll']],
                            [type: 'KllDoublesSketchToQuantile', name: 'p99', fraction: 0.99d, field: [type: 'fieldAccess', fieldName: 'kll']]],
         limitSpec: [type: 'default', columns: [[dimension: 'at_risk', direction: 'descending']]],
         context: [finalize: true]] as Map<String, Object>
    }
}
