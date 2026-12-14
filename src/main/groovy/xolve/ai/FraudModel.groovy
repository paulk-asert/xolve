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
package xolve.ai

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import xolve.Query
import xolve.expr.*
import xolve.ops.HashAggregate

/**
 * A small neural network that scores card transactions for fraud, compiled into an expression:
 * seven features computed from the columns, one hidden layer of tanh units, a sigmoid output. As
 * an expression it runs wherever Xolve's expressions run (fused with the rest of the query into one
 * generated kernel, on the GPU or the CPU) and, rendered as SQL, in any SQL engine, which is how
 * the same model is checked in every engine against that engine alone.
 * <p>
 * Feature standardization is folded into the first layer's weights and biases, so the expression
 * is just: score = sigmoid(c + sum_j v_j * tanh(b_j + sum_i w_ij * f_i)).
 */
@CompileStatic
class FraudModel {
    /** feature name -> how it is computed from the columns (Xolve's expression syntax) */
    static final Map<String, String> FEATURES = [
            log_amount  : 'ln(amount + 1)',
            log_distance: 'ln(distance + 1)',
            merchant    : 'merchant_risk',
            hour_cos    : 'cos(hour_of_day * 0.2617994)',   // the hour on a circle: 23:00 is next to 01:00
            hour_sin    : 'sin(hour_of_day * 0.2617994)',
            log_txns    : 'ln(txns_24h + 1)',
            log_age     : 'ln(account_age + 1)',
    ]

    /** the columns the model reads */
    static final List<String> COLUMNS = ['amount', 'distance', 'merchant_risk', 'hour_of_day', 'txns_24h', 'account_age']

    final float[][] w1      // [hidden][features], standardization folded in
    final float[] b1        // [hidden]
    final float[] w2        // [hidden]
    final float b2
    final Map<String, Object> metrics

    FraudModel(float[][] w1, float[] b1, float[] w2, float b2, Map<String, Object> metrics = [:]) {
        this.w1 = w1; this.b1 = b1; this.w2 = w2; this.b2 = b2; this.metrics = metrics
    }

    int getHidden() { b1.length }

    /** the trained model shipped with Xolve (see FraudModelTrainer) */
    static FraudModel load() {
        def stream = FraudModel.getResourceAsStream('fraud-mlp.json')
        if (stream == null) throw new IllegalStateException('fraud-mlp.json missing: run ./gradlew trainFraudModel')
        stream.withCloseable { fromJson(it.text) }
    }

    static FraudModel fromJson(String json) {
        def m = (Map) new JsonSlurper().parseText(json)
        def floats = { Object l -> ((List<Number>) l).collect { it.floatValue() } as float[] }
        new FraudModel(((List) m.w1).collect { floats(it) } as float[][], floats(m.b1), floats(m.w2),
                ((Number) m.b2).floatValue(), (Map<String, Object>) m.metrics)
    }

    String toJson() {
        JsonOutput.prettyPrint(JsonOutput.toJson([features: FEATURES, w1: w1.collect { it.toList() }, b1: b1.toList(),
                                                  w2: w2.toList(), b2: b2, metrics: metrics]))
    }

    /** the score of one row, in double (the model's reference: what a JVM model server would compute) */
    double score(double amount, double distance, double merchantRisk, int hour, double txns24h, double accountAge) {
        double[] f = [Math.log(amount + 1), Math.log(distance + 1), merchantRisk, Math.cos(hour * 0.2617994d),
                      Math.sin(hour * 0.2617994d), Math.log(txns24h + 1), Math.log(accountAge + 1)] as double[]
        double z = b2
        for (int j = 0; j < hidden; j++) {
            double h = b1[j]
            for (int i = 0; i < f.length; i++) h += w1[j][i] * f[i]
            z += w2[j] * Math.tanh(h)
        }
        1d / (1d + Math.exp(-z))
    }

    /** the score as one Xolve expression over the columns, in float */
    Expr expr() {
        List<Expr> f = FEATURES.values().collect { ExprParser.parse(it) }
        Expr z = lit(b2)
        for (int j = 0; j < hidden; j++) {
            Expr h = lit(b1[j])
            for (int i = 0; i < f.size(); i++) h = new Arith('+', h, new Arith('*', lit(w1[j][i]), f[i]))
            z = new Arith('+', z, new Arith('*', lit(w2[j]), new Call('tanh', [h], 'float')))
        }
        // sigmoid; the denominator is at least 1. A model's expression: its LN, SIN, COS, TANH and EXP
        // may drift on the device in their last bits by default (Exprs.model)
        Exprs.model(new Arith('/', lit(1f), new Arith('+', lit(1f), new Call('exp', [(Expr) new Arith('-', lit(0f), z)], 'float'))))
    }

    private static Expr lit(float v) { new Lit(v, 'float') }

    /**
     * The score as SQL over a row that has the features as columns (see {@link #featuresSql}), with
     * constants cast to the dialect's 4-byte float type ({@code REAL}; Spark: {@code FLOAT}).
     */
    String scoreSql(String floatType = 'REAL') {
        def c = { float v -> "CAST(${Float.toString(v)} AS $floatType)".toString() }
        List<String> names = FEATURES.keySet().toList()
        String z = (0..<hidden).collect { int j ->
            "${c(w2[j])} * TANH(${c(b1[j])} + " + (0..<names.size()).collect { int i -> "${c(w1[j][i])} * ${names[i]}" }.join(' + ') + ')'
        }.join(' + ')
        "1 / (1 + EXP(0 - (${c(b2)} + $z)))"
    }

    /**
     * The features as SQL select items over the transaction columns. The INT columns are cast to
     * {@code intCast} (default: the float type) before they meet float constants; Flink's
     * accelerator IR has no cast to FLOAT, so Flink casts them to DOUBLE, which COS, SIN and LN
     * compute in anyway.
     */
    static String featuresSql(String floatType = 'REAL', String intCast = floatType) {
        String k = "CAST(0.2617994 AS $intCast)"
        ["LN(amount + 1) AS log_amount", "LN(distance + 1) AS log_distance", "merchant_risk AS merchant",
         "COS(CAST(hour_of_day AS $intCast) * $k) AS hour_cos", "SIN(CAST(hour_of_day AS $intCast) * $k) AS hour_sin",
         "LN(CAST(txns_24h AS $intCast) + 1) AS log_txns", "LN(account_age + 1) AS log_age"].join(', ')
    }

    /**
     * The demo's question as a Xolve query, in float: filter, features, network and GROUP BY fused into
     * one kernel pipeline (on the GPU or the CPU). The same columns as {@link #byRegionSql}.
     */
    Query byRegionQuery(Object... parquet) { byRegionQueryOver(Query.parquet(parquet)) }

    /** the same over any query's files (ORC's, say: OrcFormat.query(dir)) */
    Query byRegionQueryOver(Query files) {
        Expr score = expr()
        files.filter('amount > 0')
                .project(region: 'region', amount: 'amount', score: score, at_risk: new Arith('*', new Col('amount'), score))
                .aggregate(['region'], HashAggregate.count(null, 'n'), HashAggregate.sum('amount', 'total'),
                        HashAggregate.sum('score', 'expected_frauds'), HashAggregate.sum('at_risk', 'at_risk'))
    }

    /**
     * The demo's question in SQL: per region, how many transactions, how much money, how many frauds
     * the model expects (the sum of the scores) and how much money it puts at risk.
     */
    String byRegionSql(String table, String floatType = 'REAL', String intCast = floatType) {
        """SELECT region, COUNT(*) AS n, SUM(amount) AS total, SUM(score) AS expected_frauds, SUM(amount * score) AS at_risk
           FROM (SELECT region, amount, ${scoreSql(floatType)} AS score
                 FROM (SELECT region, amount, ${featuresSql(floatType, intCast)} FROM $table WHERE amount > 0) AS f) AS s
           GROUP BY region""".stripIndent().trim()
    }
}
