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
package xolve.dolphinscheduler

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/** the workflow's three steps, without a scheduler: what each prints for the next */
class FraudJobTest {
    @TempDir
    static Path dir

    static List<String> capture(Closure c) {
        def buffer = new ByteArrayOutputStream()
        def old = System.out
        System.out = new PrintStream(buffer, true)
        try { c() } finally { System.out = old }
        buffer.toString().readLines()
    }

    static String param(List<String> lines, String name) {
        lines.findResult { String l -> (l =~ /^\$\{setValue\($name=(.*)\)\}$/).with { it.matches() ? it.group(1) : null } }
    }

    @Test
    void generateScoreReport() {
        Path tx = dir.resolve('tx'), scores = dir.resolve('out/scores.json')
        def g = capture { FraudJob.generate(tx, 20_000, 2) }
        assert param(g, 'transactions') == tx.toAbsolutePath().toString()
        assert param(g, 'rows') == '40000'
        assert capture { FraudJob.generate(tx, 20_000, 2) }.any { it.contains('40,000 rows') }   // a rerun reuses the files
        def s = capture { FraudJob.score(tx, scores) }
        assert s.any { it.contains('FusedAggregate') }
        assert param(s, 'scores') == scores.toAbsolutePath().toString()
        def r = capture { FraudJob.report(tx, scores) }
        assert r.any { it.startsWith('islands') }
        assert (param(r, 'labelled_frauds') as int) > 0
    }
}
