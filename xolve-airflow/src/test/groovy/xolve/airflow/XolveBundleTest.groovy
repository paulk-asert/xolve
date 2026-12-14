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
package xolve.airflow

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/** The Dag builds as Airflow will build it, and the tasks' work runs without a scheduler. */
class XolveBundleTest {
    @TempDir
    Path tmp

    @Test
    void bundleDeclaresTheDag() {
        def bundle = new XolveBundle().build()
        def dag = bundle.dags$org_apache_airflow_sdk[XolveBundle.DAG_ID]
        assert dag != null
        assert dag.tasks$org_apache_airflow_sdk.keySet().toList() == ['generate_sales', 'revenue_by_region', 'report']
    }

    @Test
    void tasksRunTheDemoQueryAndPassJsonValues() {
        def generated = SalesDemo.generate(tmp.resolve('sales'), 20_000, 2)
        assert generated.written && generated.rows == 40_000L
        assert !SalesDemo.generate(tmp.resolve('sales'), 20_000, 2).written   // a rerun reuses the files

        def summary = SalesDemo.revenueByRegion(Path.of((String) generated.path), 'cpu')
        assert summary.backend == 'cpu'
        assert ((List) summary.groups)*.region == (0..7).toList()
        // XCom carries JSON: only strings, numbers, booleans, lists and maps
        assert summary.values().every { it instanceof String || it instanceof Number || it instanceof List }

        def text = SalesDemo.report(summary, 40_000L)
        println text
        assert text.contains('rows passed the filter')
    }
}
