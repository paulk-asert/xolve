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

import org.junit.jupiter.api.Assumptions
import org.junit.jupiter.api.Test

/**
 * The workflow in a running DolphinScheduler (the standalone server in Docker, set up as in DESIGN.md
 * section 5r, after ./gradlew :xolve-dolphinscheduler:jobDist): -Dxolve.dolphinscheduler=http://127.0.0.1:12345
 */
class DolphinSchedulerTest {
    static final String URL = System.getProperty('xolve.dolphinscheduler')

    @Test
    void theWorkflowRunsAndPassesItsParameters() {
        Assumptions.assumeTrue(URL != null, 'no -Dxolve.dolphinscheduler')
        def ds = new DolphinSchedulerDemo(URL)
        ds.login()
        long project = ds.project('xolve-test')
        long workflow = ds.define(project, 'fraud-scoring-test', 50_000, 2, 'transactions-test')
        def (state, tasks) = ds.run(project, workflow)
        Map<String, List> t = (Map<String, List>) tasks
        assert state == 'SUCCESS', t.collectEntries { k, v -> [k, v[0]] }
        assert t.keySet() == ['generate', 'score', 'report'] as Set
        def lines = { String task -> DolphinSchedulerDemo.jobLines((List<String>) t[task][2]) }
        // score got generate's path, report got both; the fused query ran in the task's JVM
        assert lines('score').any { it.contains('FusedAggregate') }
        assert lines('report').any { it.startsWith('islands') }
        assert lines('report').any { it.startsWith('${setValue(labelled_frauds=') }
    }
}
