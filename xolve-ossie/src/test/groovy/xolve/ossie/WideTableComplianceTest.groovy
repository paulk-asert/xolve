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
package xolve.ossie

import xolve.Query
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/**
 * Ossie's own compliance suite for the Wide Table Query Interface. A case passes with the expected rows
 * or error; one that returns rows may be declined (the specification's section 9); anything else is wrong.
 */
class WideTableComplianceTest {
    /** cases that Xolve declines: those whose data isn't as the model says, where a join would count a row twice */
    static final Set<String> DECLINED = ['a29_cardinality_violated_by_group', 'a30_cardinality_violated_by_filter', 'a31_cardinality_violated_by_group_and_filter'] as Set

    @Test
    void theSuite(@TempDir Path dir) {
        def tables = ['retail', 'stores', 'history'].collectEntries { Suite.tables(Suite.ROOT.resolve("$it/${it}.sql"), dir) } as Map<String, Path>
        Map<String, String> outcome = [:]
        Suite.cases().each { c ->
            def ossie = new XolveOssie(OssieModel.load(Suite.ROOT.resolve(c.model)))
            ossie.backend = Query.backend('cpu')
            tables.each { source, path -> ossie.table(source, path) }
            try {
                if (c.asJson) {
                    def j = ossie.json(c.query)
                    outcome[c.name] = !c.error && Suite.sameJson(j, c.json) ? 'passed' : "WRONG: $j, expected ${c.error ?: c.json}"
                    return
                }
                def a = ossie.query(c.query)
                outcome[c.name] = c.error ? "WRONG: answered, expected $c.error" :
                        a.columns == c.columns && Suite.same(a.rows, c.rows) ? 'passed' : "WRONG: $a.columns $a.rows, expected $c.columns $c.rows"
            } catch (OssieException e) {
                outcome[c.name] = e.code == c.error ? 'passed' : !c.error && e.code == OssieException.DECLINED ? "declined: ${e.message.readLines()[0]}" : "WRONG: $e.message, expected ${c.error ?: 'rows'}"
            }
        }
        def wrong = outcome.findAll { it.value.startsWith('WRONG') }, declined = outcome.findAll { it.value.startsWith('declined') }
        println "Ossie's wide table suite: ${outcome.size()} cases, ${outcome.size() - wrong.size() - declined.size()} passed, ${declined.size()} declined, ${wrong.size()} wrong"
        (declined + wrong).each { println "  $it.key  $it.value" }
        assert !wrong
        assert outcome.size() == 61
        assert declined.keySet() == DECLINED
    }
}
