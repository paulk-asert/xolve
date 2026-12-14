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
package xolve.langchain4j

import dev.langchain4j.store.embedding.filter.Filter
import dev.langchain4j.store.embedding.filter.comparison.*
import dev.langchain4j.store.embedding.filter.logical.And
import dev.langchain4j.store.embedding.filter.logical.Not as LNot
import dev.langchain4j.store.embedding.filter.logical.Or
import groovy.transform.CompileStatic
import xolve.expr.Expr
import xolve.expr.Logic
import xolve.expr.Not
import xolve.expr.PredLit
import xolve.vectors.VectorTable

/**
 * LangChain4j's metadata filters as Xolve's, with LangChain4j's semantics: a missing key makes a
 * comparison false, but {@code isNotEqualTo} and {@code isNotIn} true (as InMemoryEmbeddingStore and
 * LangChain4j's Filter.test have it). Keys must be the store's declared fields.
 */
@CompileStatic
class LangChain4jFilters {
    static Expr toXolve(Filter filter, VectorTable table) {
        switch (filter) {
            case And: return new Logic('and', toXolve(((And) filter).left(), table), toXolve(((And) filter).right(), table))
            case Or: return new Logic('or', toXolve(((Or) filter).left(), table), toXolve(((Or) filter).right(), table))
            case LNot: return new Not(toXolve(((LNot) filter).expression(), table))
            case IsEqualTo: return table.compare('==', ((IsEqualTo) filter).key(), ((IsEqualTo) filter).comparisonValue())
            case IsNotEqualTo:
                def f = (IsNotEqualTo) filter
                return missingOr(f.key(), table.compare('!=', f.key(), f.comparisonValue()), table)
            case IsGreaterThan: return table.compare('>', ((IsGreaterThan) filter).key(), ((IsGreaterThan) filter).comparisonValue())
            case IsGreaterThanOrEqualTo: return table.compare('>=', ((IsGreaterThanOrEqualTo) filter).key(), ((IsGreaterThanOrEqualTo) filter).comparisonValue())
            case IsLessThan: return table.compare('<', ((IsLessThan) filter).key(), ((IsLessThan) filter).comparisonValue())
            case IsLessThanOrEqualTo: return table.compare('<=', ((IsLessThanOrEqualTo) filter).key(), ((IsLessThanOrEqualTo) filter).comparisonValue())
            case IsIn:
                def f = (IsIn) filter
                return any(f.comparisonValues().collect { Object v -> table.compare('==', f.key(), v) }, 'or', false)
            case IsNotIn:
                def f = (IsNotIn) filter
                return missingOr(f.key(), any(f.comparisonValues().collect { Object v -> table.compare('!=', f.key(), v) }, 'and', true), table)
            case ContainsString:
                throw new UnsupportedOperationException("containsString on '${((ContainsString) filter).key()}': Xolve's kernels don't search inside strings")
        }
        throw new UnsupportedOperationException("a LangChain4j filter ${filter?.getClass()?.simpleName}")
    }

    private static Expr missingOr(String key, Expr e, VectorTable table) { new Logic('or', table.isNull(key, false), e) }

    private static Expr any(List<Expr> parts, String op, boolean empty) {
        parts ? parts.tail().inject(parts.head()) { Expr a, Expr b -> (Expr) new Logic(op, a, b) } : new PredLit(empty)
    }
}
