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
package xolve.sql

import groovy.transform.CompileStatic
import org.apache.calcite.rex.RexCall
import org.apache.calcite.rex.RexLiteral
import org.apache.calcite.rex.RexNode
import org.apache.calcite.sql.SqlFunction
import org.apache.calcite.sql.SqlFunctionCategory
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.SqlOperator
import org.apache.calcite.sql.SqlOperatorTable
import org.apache.calcite.sql.type.InferTypes
import org.apache.calcite.sql.type.OperandTypes
import org.apache.calcite.sql.type.ReturnTypes
import org.apache.calcite.sql.type.SqlTypeFamily
import org.apache.calcite.sql.type.SqlTypeName
import org.apache.calcite.sql.type.SqlTypeTransforms
import org.apache.calcite.sql.util.SqlOperatorTables

/**
 * Vector search in SQL, run by Xolve's similarity kernels (computed in float, the query vector
 * sent to the device once):
 * <ul>
 *   <li>{@code COSINE_SIMILARITY(v, q)}, {@code COSINE_DISTANCE(v, q)} (1 - cosine),
 *   {@code INNER_PRODUCT(v, q)} and {@code L2_DISTANCE(v, q)} (Euclidean): REAL, NULL where the
 *   vector is. One argument is a vector column, the other a constant vector.</li>
 *   <li>{@code EMBED('text' [, model])}: a constant vector, the text embedded by a registered
 *   {@link xolve.ai.TextEmbedder} once, while the query is planned.</li>
 * </ul>
 * A vector column is a Parquet FIXED_LEN_BYTE_ARRAY of dim × 4 bytes (no logical type), REAL ARRAY
 * to SQL. A constant vector is {@code ARRAY[0.1, 0.2, ...]}, {@code EMBED(...)}, or a parameter.
 * <pre>
 * SELECT id, title, COSINE_SIMILARITY(embedding, EMBED('rain storm ocean')) AS score
 * FROM docs WHERE category = 'science' ORDER BY score DESC LIMIT 5
 * </pre>
 */
@CompileStatic
class VectorFunctions {
    static SqlFunction similarity(String name) {
        new SqlFunction(name, SqlKind.OTHER_FUNCTION, ReturnTypes.explicit(SqlTypeName.REAL).andThen(SqlTypeTransforms.TO_NULLABLE),
                // a parameter (?) takes the vector column's type: COSINE_SIMILARITY(emb, ?)
                // any types to Calcite, which checks them before it infers a parameter's: RexToXolve wants a vector
                // column against a constant vector, and says so
                InferTypes.FIRST_KNOWN, OperandTypes.ANY_ANY, SqlFunctionCategory.USER_DEFINED_FUNCTION) {
            // Calcite can't run it, so it mustn't try to fold one over constants
            @Override
            boolean isDeterministic() { false }
        }
    }

    /**
     * The approximate variants (Doris's names): the same scores, but as the ORDER BY key of a LIMIT
     * over a table with a {@link xolve.vectors.VectorIndex}, only the rows of the nprobe
     * lists nearest the query are candidates. An optional third argument is nprobe. Anywhere else
     * they are refused: never approximate unless asked, never silently exact either.
     */
    static SqlFunction approximate(String name) {
        new SqlFunction(name, SqlKind.OTHER_FUNCTION, ReturnTypes.explicit(SqlTypeName.REAL).andThen(SqlTypeTransforms.TO_NULLABLE),
                InferTypes.FIRST_KNOWN, OperandTypes.variadic(org.apache.calcite.sql.type.SqlOperandCountRanges.between(2, 3)),
                SqlFunctionCategory.USER_DEFINED_FUNCTION) {
            @Override
            boolean isDeterministic() { false }
        }
    }

    static final SqlFunction COSINE_SIMILARITY_APPROXIMATE = approximate('COSINE_SIMILARITY_APPROXIMATE')
    static final SqlFunction COSINE_DISTANCE_APPROXIMATE = approximate('COSINE_DISTANCE_APPROXIMATE')
    static final SqlFunction INNER_PRODUCT_APPROXIMATE = approximate('INNER_PRODUCT_APPROXIMATE')
    static final SqlFunction L2_DISTANCE_APPROXIMATE = approximate('L2_DISTANCE_APPROXIMATE')

    static boolean isApproximate(SqlOperator op) {
        op in [COSINE_SIMILARITY_APPROXIMATE, COSINE_DISTANCE_APPROXIMATE, INNER_PRODUCT_APPROXIMATE, L2_DISTANCE_APPROXIMATE]
    }

    /** an approximate search the query asked for: what the ORDER BY's top-k needs to probe the index */
    static class Approximate {
        String column
        String metric
        float[] query
        Integer nprobe
        boolean used
    }

    static final SqlFunction COSINE_SIMILARITY = similarity('COSINE_SIMILARITY')
    static final SqlFunction COSINE_DISTANCE = similarity('COSINE_DISTANCE')
    static final SqlFunction INNER_PRODUCT = similarity('INNER_PRODUCT')
    static final SqlFunction L2_DISTANCE = similarity('L2_DISTANCE')

    static final SqlFunction EMBED = new SqlFunction('EMBED', SqlKind.OTHER_FUNCTION,
            { org.apache.calcite.sql.SqlOperatorBinding b ->
                b.typeFactory.createArrayType(b.typeFactory.createSqlType(SqlTypeName.REAL), -1)
            } as org.apache.calcite.sql.type.SqlReturnTypeInference,
            null, OperandTypes.or(OperandTypes.STRING, OperandTypes.STRING_STRING), SqlFunctionCategory.USER_DEFINED_FUNCTION) {
        @Override
        boolean isDeterministic() { false }
    }

    static final SqlOperatorTable TABLE = SqlOperatorTables.of(COSINE_SIMILARITY, COSINE_DISTANCE, INNER_PRODUCT, L2_DISTANCE, EMBED,
            COSINE_SIMILARITY_APPROXIMATE, COSINE_DISTANCE_APPROXIMATE, INNER_PRODUCT_APPROXIMATE, L2_DISTANCE_APPROXIMATE)

    /** Xolve's metric for a similarity function (cosine_distance being 1 - cosine), else null */
    static String metric(SqlOperator op) {
        switch (op) {
            case COSINE_SIMILARITY: case COSINE_SIMILARITY_APPROXIMATE: return 'cosine'
            case COSINE_DISTANCE: case COSINE_DISTANCE_APPROXIMATE: return 'cosine_distance'
            case INNER_PRODUCT: case INNER_PRODUCT_APPROXIMATE: return 'dot'
            case L2_DISTANCE: case L2_DISTANCE_APPROXIMATE: return 'euclidean'
            default: return null
        }
    }

    /** an ARRAY[...] of numeric literals (or a cast of one) as floats; null if n isn't one */
    static float[] arrayLiteral(RexNode n) {
        n = stripCast(n)
        if (!(n instanceof RexCall) || ((RexCall) n).kind != SqlKind.ARRAY_VALUE_CONSTRUCTOR) return null
        def ops = ((RexCall) n).operands
        float[] v = new float[ops.size()]
        for (int i = 0; i < v.length; i++) {
            def o = stripCast(ops[i])
            if (!(o instanceof RexLiteral) || ((RexLiteral) o).null) return null
            def value = ((RexLiteral) o).getValueAs(BigDecimal)
            if (value == null) return null
            v[i] = value.floatValue()
        }
        v
    }

    static RexNode stripCast(RexNode n) {
        while (n instanceof RexCall && ((RexCall) n).kind == SqlKind.CAST) n = ((RexCall) n).operands[0]
        n
    }

    static boolean isEmbed(RexNode n) {
        n = stripCast(n)
        n instanceof RexCall && ((RexCall) n).operator == EMBED
    }
}
