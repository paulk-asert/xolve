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
package xolve.expr

import groovy.transform.CompileStatic

/**
 * Similarity between a vector column (an embedding per row) and a constant query vector, in a
 * kernel: cosine (Spring AI's and most vector stores' default), dot product, or Euclidean
 * distance. Computed in float, the query sent to the device once.
 * <pre>
 * Query.parquet('docs').project(id: 'id', score: Vectors.cosine('embedding', query)).topK(10, 'score')
 * </pre>
 */
@CompileStatic
class Vectors {
    static Expr cosine(Object column, float[] query) { new VectorSimilarity('cosine', expr(column), query) }

    static Expr dot(Object column, float[] query) { new VectorSimilarity('dot', expr(column), query) }

    /** Euclidean (L2) distance: smaller is nearer */
    static Expr euclidean(Object column, float[] query) { new VectorSimilarity('euclidean', expr(column), query) }

    private static Expr expr(Object o) { o instanceof Expr ? (Expr) o : new Col(o.toString()) }

    /** the query's norm, as the kernel's cosine divides by it: float, summed in order */
    static float norm(float[] v) {
        float s = 0f
        for (float x : v) s = (float) (s + x * x)
        (float) Math.sqrt(s)
    }

    /**
     * Spark's similarity of two float vectors, as Spark 4.3's VectorFunctionImplUtils computes it:
     * summed in double, eight elements to a step, rounded to float at the end. Cosine is NULL when
     * either norm is 0; NULL elements are the caller's (Spark gives NULL). The same lengths are assumed.
     */
    static Float sparkSimilarity(String metric, float[] a, float[] b) {
        int n = a.length, blocks = (n >> 3) << 3
        double acc = 0d, na = 0d, nb = 0d
        int i = 0
        while (i < blocks) {
            double s = 0d, sa = 0d, sb = 0d
            for (int k = 0; k < 8; k++) {
                double x = a[i + k], y = b[i + k]
                if (metric == 'euclidean') { double d = x - y; s = k == 0 ? d * d : s + d * d }
                else {
                    s = k == 0 ? x * y : s + x * y
                    sa = k == 0 ? x * x : sa + x * x
                    sb = k == 0 ? y * y : sb + y * y
                }
            }
            acc += s; na += sa; nb += sb
            i += 8
        }
        for (; i < n; i++) {
            double x = a[i], y = b[i]
            if (metric == 'euclidean') { double d = x - y; acc += d * d }
            else { acc += x * y; na += x * x; nb += y * y }
        }
        switch (metric) {
            case 'dot': return (float) acc
            case 'euclidean': return (float) Math.sqrt(acc)
            default:
                if (n == 0) return null
                double norm = Math.sqrt(na * nb)
                return norm == 0d ? null : (Float) (float) (acc / norm)
        }
    }

    /** the sum of squares Spark's cosine computes for one side, in its order (blocks of eight) */
    static double sparkNormSquared(float[] v) {
        int n = v.length, blocks = (n >> 3) << 3, i = 0
        double acc = 0d
        while (i < blocks) {
            double s = 0d
            for (int k = 0; k < 8; k++) { double x = v[i + k]; s = k == 0 ? x * x : s + x * x }
            acc += s
            i += 8
        }
        for (; i < n; i++) { double x = v[i]; acc += x * x }
        acc
    }

    /** what a kernel computes for one row (the host's evaluation, RowEvaluator's) */
    static Float similarity(String metric, List<? extends Number> row, float[] q, String dialect = null) {
        if (row == null) return null
        if (dialect == VectorSimilarity.SPARK) {
            if (row.size() != q.length) throw new IllegalArgumentException("a vector of ${row.size()} dimensions, the query has ${q.length}")
            float[] a = new float[row.size()]
            for (int j = 0; j < a.length; j++) a[j] = row[j].floatValue()
            return sparkSimilarity(metric, a, q)
        }
        if (row.size() != q.length) throw new IllegalArgumentException("a vector of ${row.size()} dimensions, the query has ${q.length}")
        float acc = 0f, nn = 0f
        for (int j = 0; j < q.length; j++) {
            float x = row[j].floatValue()
            if (metric == 'euclidean') { float d = (float) (x - q[j]); acc = (float) (acc + d * d) }
            else { acc = (float) (acc + x * q[j]); nn = (float) (nn + x * x) }
        }
        switch (metric) {
            case 'dot': return acc
            case 'euclidean': return (float) Math.sqrt(acc)
            default:
                float den = (float) ((float) Math.sqrt(nn) * norm(q))
                return dialect == VectorSimilarity.SPARK_FLOAT && den == 0f ? null : (Float) (float) (acc / den)
        }
    }
}

/**
 * metric(column, query): see {@link Vectors}. NULL for a NULL vector. The dialect says whose
 * arithmetic: Xolve's (null: float), {@link #SPARK} (Spark's exactly: double in blocks of eight,
 * rounded to float, cosine NULL for a zero norm) or {@link #SPARK_FLOAT} (Spark's NULLs, Xolve's
 * float arithmetic: a device without fp64, when drift is allowed).
 */
@CompileStatic
class VectorSimilarity extends Expr {
    static final String SPARK = 'spark', SPARK_FLOAT = 'spark-float'

    final String metric
    final Expr column
    final float[] query
    final String dialect

    VectorSimilarity(String metric, Expr column, float[] query, String dialect = null) {
        if (!(dialect in [null, SPARK, SPARK_FLOAT])) throw new IllegalArgumentException("vector similarity dialect $dialect")
        this.dialect = dialect
        if (!(metric in ['cosine', 'dot', 'euclidean'])) throw new IllegalArgumentException("vector metric $metric: cosine, dot or euclidean")
        if (!(column instanceof Col)) throw new IllegalArgumentException("a vector similarity reads a vector column, not $column")
        this.metric = metric
        this.column = column
        this.query = query
    }

    boolean isPredicate() { false }

    /** the query by its bits, so 0.0 is not -0.0 */
    boolean equals(Object o) {
        if (!(o instanceof VectorSimilarity)) return false
        def v = (VectorSimilarity) o
        metric == v.metric && dialect == v.dialect && column == v.column && Arrays.equals(query, v.query)
    }

    int hashCode() { Objects.hash(metric, dialect, column) * 31 + Arrays.hashCode(query) }

    void collectColumns(Set<String> into) { column.collectColumns(into) }

    /** the query's values are a kernel parameter, not part of the kernel: they stay out of its name */
    String toString() { "${dialect ? dialect + '-' : ''}$metric($column, query[${query.length}])" }
}
