package org.apache.xolve.expr

import groovy.transform.CompileStatic
import groovy.transform.EqualsAndHashCode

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

    /** what a kernel computes for one row (the host's evaluation, RowEvaluator's) */
    static Float similarity(String metric, List<? extends Number> row, float[] q) {
        if (row == null) return null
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
            default: return (float) (acc / (float) ((float) Math.sqrt(nn) * norm(q)))
        }
    }
}

/** metric(column, query): see {@link Vectors}. NULL for a NULL vector. */
@CompileStatic
@EqualsAndHashCode
class VectorSimilarity extends Expr {
    final String metric
    final Expr column
    final float[] query

    VectorSimilarity(String metric, Expr column, float[] query) {
        if (!(metric in ['cosine', 'dot', 'euclidean'])) throw new IllegalArgumentException("vector metric $metric: cosine, dot or euclidean")
        if (!(column instanceof Col)) throw new IllegalArgumentException("a vector similarity reads a vector column, not $column")
        this.metric = metric
        this.column = column
        this.query = query
    }

    boolean isPredicate() { false }

    void collectColumns(Set<String> into) { column.collectColumns(into) }

    /** the query's values are a kernel parameter, not part of the kernel: they stay out of its name */
    String toString() { "$metric($column, query[${query.length}])" }
}
