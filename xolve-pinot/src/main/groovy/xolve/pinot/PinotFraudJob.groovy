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
package xolve.pinot

import groovy.transform.CompileStatic
import xolve.Query
import xolve.WriteResult
import xolve.ai.FraudModel
import xolve.expr.Arith
import xolve.expr.Col
import xolve.expr.Expr

import java.nio.file.Path

import static xolve.ops.HashAggregate.*

/**
 * Xolve's half of the fraud story with Apache Pinot: score every transaction with the fraud model (one
 * fused kernel, on the GPU or the CPU), then aggregate per region and hour of day into what a serving
 * layer needs: counts and sums that add up, and sketches that merge, so Pinot can answer any range of
 * hours and regions at query time without the transactions. The sketches are the kinds Pinot reads
 * from BYTES columns: KLL (PERCENTILEKLL) and CPC (DISTINCTCOUNTCPCSKETCH).
 */
@CompileStatic
class PinotFraudJob {
    static final String TABLE = 'fraud_hourly'

    /** per region and hour: transactions, money, expected frauds, money at risk, and the sketches */
    static Query hourly(FraudModel model, Object... transactions) {
        Expr score = model.expr()
        Query.parquet(transactions).filter('amount > 0')
                .project(region: 'region', hour: 'hour_of_day', id: 'id', amount: 'amount', score: score,
                        at_risk: new Arith('*', new Col('amount'), score))
                .aggregate(['region', 'hour'], count(null, 'n'), sum('amount', 'total'), sum('score', 'expected_frauds'),
                        sum('at_risk', 'at_risk'), kllSketch('score', 'kll_score'), kllSketch('amount', 'kll_amount'),
                        cpcSketch('id', 'cpc_txn'))
    }

    /** the hourly rows as one Parquet file, for Pinot's batch ingestion */
    static WriteResult write(Path file, FraudModel model, Object... transactions) {
        hourly(model, transactions).write(file)
    }

    /** Pinot's schema for the file: the keys as dimensions, the rest metrics, the sketches BYTES */
    static String schemaJson() {
        '''{"schemaName": "fraud_hourly",
            "dimensionFieldSpecs": [{"name": "region", "dataType": "INT"}, {"name": "hour", "dataType": "INT"}],
            "metricFieldSpecs": [{"name": "n", "dataType": "LONG"}, {"name": "total", "dataType": "DOUBLE"},
              {"name": "expected_frauds", "dataType": "DOUBLE"}, {"name": "at_risk", "dataType": "DOUBLE"},
              {"name": "kll_score", "dataType": "BYTES"}, {"name": "kll_amount", "dataType": "BYTES"},
              {"name": "cpc_txn", "dataType": "BYTES"}]}'''
    }

    static String tableJson() {
        '''{"tableName": "fraud_hourly", "tableType": "OFFLINE",
            "segmentsConfig": {"replication": "1", "schemaName": "fraud_hourly"},
            "tenants": {}, "tableIndexConfig": {}, "metadata": {}}'''
    }
}
