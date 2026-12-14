<!--
  SPDX-License-Identifier: Apache-2.0

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      https://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# xolve-airflow: the demo query as an Apache Airflow Dag

Xolve's demo query (filter, three computed columns, GROUP BY region over 4M Parquet rows) as an
Airflow 3.4 Dag, through Airflow's Java SDK (`org.apache.airflow:airflow-sdk:1.0.0`, experimental).
The Dag is declared in Groovy with the SDK's builder API (`DagDef` plus `Task` classes), which
needs no annotation processor:

```
generate_sales ──► revenue_by_region ──► report
```

* `generate_sales` writes the Parquet files once (into a temporary directory, then an atomic
  rename) and passes their path on through XCom.
* `revenue_by_region` runs the query with Xolve and passes on the groups, the timing and the
  profile (where each kernel ran).
* `report` checks the result and prints it to the task log.

Each task runs in its own JVM, so only small JSON values move between tasks, never batches.
The Xolve work is in `SalesDemo`, which runs and is tested without Airflow.

## Build

```
./gradlew :xolve-airflow:test        # the Dag builds; the tasks' work runs without a scheduler
./gradlew :xolve-airflow:bundle      # build/bundle/xolve-airflow-all.jar (about 56 MB, one fat jar)
```

`bundle` also runs the SDK plugin's checks (`verifyBundleMainClass`, `checkAirflowBundle`) and packs
the Groovy Dag source, so Airflow's Code view shows it.

## Run in Airflow 3.4

Put the jar in a Dag bundle (for example the dags folder) and route the `java` queue to the Java
coordinator. Xolve needs JDK 21 with `--enable-preview`, since TornadoVM's jdk21 jars use the FFM
preview API, so the JVM options go into the coordinator's settings:

```ini
[sdk]
coordinators = {"java": {"classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
                         "kwargs": {"java_executable": "/path/to/jdk-21/bin/java",
                                    "jvm_args": ["--enable-preview",
                                                 "--add-opens=java.base/java.nio=ALL-UNNAMED",
                                                 "--enable-native-access=ALL-UNNAMED"]}}}
queue_to_coordinator = {"java": "java"}
```

The Dag processor needs these settings too, because it runs the jar to read the Dag. So do the
workers (or the scheduler with LocalExecutor). Settings are Airflow Variables, then environment
variables, then defaults:

| Variable / environment | default |
|---|---|
| `xolve_sales_dir` / `XOLVE_SALES_DIR` | `$TMPDIR/xolve-airflow/sales` |
| `xolve_rows_per_file` / `XOLVE_ROWS_PER_FILE` | 1000000 |
| `xolve_files` / `XOLVE_FILES` | 4 |
| `xolve_backend` / `XOLVE_BACKEND` | `auto`: TornadoVM if the task's JVM has it, else the CPU |

For the GPU, build with `-Pgpu`, which adds tornado-runtime and the platform's driver to the jar.
The coordinator's JVM is then the one that must be able to load them.

Tried with `airflow standalone` (Airflow 3.4.0, LocalExecutor, Temurin 21): the Dag parsed, and
three runs succeeded. The `report` task logged the same groups as `./gradlew runCpu`:

```
Xolve on cpu: 787.7 ms, 3,256,344 of 4,000,000 rows passed the filter
region |      sum_revenue | avg_discounted |     count
     0 |   507,645,799.81 |       1,068.03 |    407400
     ...
```

The query takes about 0.8 s here against 55 ms in a warm JVM, because each task's JVM is new:
class loading, the Groovy kernel compile and the JIT warm-up happen on every run.
