package org.apache.xolve.pinot

import groovy.transform.CompileStatic
import org.apache.xolve.Query
import org.apache.xolve.WriteResult
import org.apache.xolve.ai.FraudModel
import org.apache.xolve.expr.Arith
import org.apache.xolve.expr.Col
import org.apache.xolve.expr.Expr

import java.nio.file.Path

import static org.apache.xolve.ops.HashAggregate.*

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
