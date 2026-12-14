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

import groovy.transform.CompileStatic
import org.apache.airflow.sdk.BundleBuilder
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.Server
import org.apache.airflow.sdk.Task

import java.nio.file.Path
import java.time.Instant

/**
 * Xolve's demo query as an Airflow Dag, declared in Groovy with the Java SDK's builder API:
 * <pre>
 *   generate_sales ──► revenue_by_region ──► report
 * </pre>
 * Each task runs in its own JVM, started by Airflow's java coordinator, so tasks hand each other
 * small JSON values through XCom (a path, a summary), never batches. Settings are Airflow
 * Variables, falling back to environment variables, then defaults:
 * <ul>
 *   <li>{@code xolve_sales_dir} / {@code XOLVE_SALES_DIR}: where the Parquet files go</li>
 *   <li>{@code xolve_rows_per_file} / {@code XOLVE_ROWS_PER_FILE} (1,000,000) and
 *   {@code xolve_files} / {@code XOLVE_FILES} (4)</li>
 *   <li>{@code xolve_backend} / {@code XOLVE_BACKEND}: cpu, gpu or auto (default: auto, the GPU when
 *   the task's JVM has TornadoVM, else the CPU)</li>
 * </ul>
 */
@CompileStatic
class XolveBundle implements BundleBuilder {
    static final String DAG_ID = 'xolve_sales_by_region'

    Iterable<DagDef> getDags() {
        def dag = new DagDef(DAG_ID)
                .config('schedule', '@daily')
                .config('start_date', Instant.parse('2026-12-01T00:00:00Z'))
                .config('catchup', false)
                .config('max_active_runs', 1)      // runs share the data directory
                .config('queue', 'java')          // routed to the java coordinator in airflow.cfg
                .config('description', 'Sales revenue by region: a Xolve query on the JVM')
        def generate = dag.task('generate_sales', GenerateSales)
        def aggregate = dag.task('revenue_by_region', RevenueByRegion).config('retries', 1)
        def report = dag.task('report', Report)
        generate.before(aggregate)
        aggregate.before(report)
        [dag]
    }

    /** the entry point Airflow runs: serves one task instance (or one Dag parse) and exits */
    static void main(String[] args) {
        Server.create(args).serve(new XolveBundle().build())
    }

    static String setting(Client client, String variable, String fallback) {
        Object v = null
        try {
            v = client.getVariable(variable)
        } catch (Exception ignored) {
            // not set in Airflow: fall back to the environment
        }
        v?.toString() ?: System.getenv(variable.toUpperCase()) ?: fallback
    }

    static class GenerateSales implements Task {
        void execute(Context context, Client client) {
            def dir = Path.of(setting(client, 'xolve_sales_dir', System.getProperty('java.io.tmpdir') + '/xolve-airflow/sales'))
            int rows = setting(client, 'xolve_rows_per_file', '1000000') as int
            int files = setting(client, 'xolve_files', '4') as int
            def out = SalesDemo.generate(dir, rows, files)
            println "${out.written ? 'Wrote' : 'Reusing'} ${out.files} file(s), ${String.format('%,d', out.rows as long)} rows, in ${out.path}"
            client.setXCom(out)
        }
    }

    static class RevenueByRegion implements Task {
        void execute(Context context, Client client) {
            def input = (Map) client.getXCom('generate_sales')
            def summary = SalesDemo.revenueByRegion(Path.of((String) input.path), setting(client, 'xolve_backend', 'auto'))
            summary.rowsScanned = input.rows
            println "Query ran on ${summary.backend} in ${String.format('%.1f', summary.millis as double)} ms"
            ((List<String>) summary.profile).each { println it }
            client.setXCom(summary)
        }
    }

    static class Report implements Task {
        void execute(Context context, Client client) {
            def summary = (Map<String, Object>) client.getXCom('revenue_by_region')
            println "Run ${context.ti.runId}, try ${context.ti.tryNumber}"
            println SalesDemo.report(summary, ((Number) summary.rowsScanned).longValue())
        }
    }
}
