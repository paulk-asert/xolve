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
package xolve.agent

import groovy.json.JsonSlurper
import xolve.Query
import xolve.exec.CpuBackend
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/** The demo's reviews carry the patterns the agent is asked about, and its tools' schemas are JSON. */
class ReviewDataTest {
    @TempDir
    Path dir

    @Test
    void theComplaintsConcentrateWhereTheyShould() {
        def file = ReviewData.write(dir.resolve('reviews.parquet'))
        def byRegion = { String cat ->
            Query.parquet(file).filter("category == '$cat' && stars <= 2").aggregate(['region'], xolve.ops.HashAggregate.count())
                    .execute(new CpuBackend()).rows.collectEntries { [it.region, it.count] }
        }
        def garden = byRegion('garden'), books = byRegion('books')
        assert garden.max { it.value }.key == 3 && books.max { it.value }.key == 5
        assert Query.parquet(file).aggregate([], xolve.ops.HashAggregate.count()).execute(new CpuBackend()).rows[0].count == 1500
    }

    @Test
    void theToolSchemasAreJson() {
        new AgentLoopDemo().tools().each { def t ->
            def schema = new JsonSlurper().parseText(t.parametersJsonSchema())
            assert schema.type == 'object' && t.name() in ['search_reviews', 'list_tables', 'query']
        }
    }
}
