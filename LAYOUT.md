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

# What is where in Xolve

Every module, in the groups of the [README's diagram](README.md#layout). The § numbers are sections of [DESIGN.md](DESIGN.md).

## The core

| Path | What |
|---|---|
| `src/main/groovy/xolve/memory` | `DeviceColumn`/`DeviceBatch`: Arrow vectors that are also TornadoVM arrays |
| `.../expr` | IR, Groovy DSL, Groovy-syntax parser, simplifier, function registry |
| `.../codegen` | kernel generator (Groovy source with `@GpuKernel`), runtime compiler and class loader |
| `.../exec` | CPU (fork/join) and TornadoVM backends, cost-based placement, fallback |
| `.../ops` | Parquet scan, fused filter and projection, hash aggregate, broadcast hash joins, top-k, string predicates, model steps |
| `.../ai` | `BatchModel` SPI for in-process models; `FraudModel`: a trained network compiled into Xolve expressions and SQL (DESIGN.md §5o) |
| `Query`, `Result`, `XolveDemo`, `KernelBench` | fluent API, demo, benchmark |
| `gpukernel/` | the `@GpuKernel` AST transform from github.com/paulk-asert/groovy-tornadovm |
| `xolve-groovy/` | Xolve expressions as Groovy closures, `filter { price > 20 && qty != null }`: a global AST transform keeps their source, see DESIGN.md §5zb; and GINQ over a Xolve result, §5zk |

## SQL

| Path | What |
|---|---|
| `xolve-sql/` | SQL for Xolve: Apache Calcite parses and plans, Xolve runs the plan (checked against Calcite's own execution), `AI_FILTER` and `AI_CLASSIFY` as semantic steps, vector search (`COSINE_SIMILARITY`, `EMBED`), exact DECIMAL columns, timestamps with and without a time zone, and `EXPLAIN` with where each part runs and why, see DESIGN.md §5h, §5zm, §5zr, §5zt |

## On xolve-sql: services

| Path | What |
|---|---|
| `xolve-flight/` | Xolve as an Arrow Flight service (SQL in, Arrow out); a Python client, an Apache Hamilton dataflow and a pyarrow check in `python/`, see DESIGN.md §5j |
| `xolve-flight/` (Flight SQL) | Arrow Flight SQL (`XolveFlightSqlServer`), a SQLAlchemy dialect over ADBC (`python/xolve-sqlalchemy`), and an Apache Superset dashboard over Xolve, see DESIGN.md §5s |
| `xolve-kyuubi/` | Xolve as an Apache Kyuubi JDBC engine (a dialect over its Arrow Flight SQL service), demonstrated beside Apache Doris behind one Kyuubi server, see DESIGN.md §5zh |
| `xolve-ginq/` | GINQ's SQL backend (GEP-26, a Groovy 7 preview) over Xolve's Flight SQL service and Apache Doris; only built when the Groovy 7 snapshot is in `~/.m2`, see DESIGN.md §5zk |

## On xolve-sql: agents and metrics

| Path | What |
|---|---|
| `xolve-mcp/` | Xolve as a Model Context Protocol server: `list_tables`, `explain` and `query` as read-only tools for agents, and an Ossie model's metrics by name, refusals as tool errors with the reason, see DESIGN.md §5zn, §5zzb |
| `xolve-ossie/` | Apache Ossie (incubating) semantic models (a spike): dimensions and metrics asked for by name, checked with Ossie's own compliance suite, see DESIGN.md §5zzb |
| `xolve-agent/` | An agent loop beside Apache Doris: Xolve embeds reviews (jitLLM, GPU) into Doris's vector index; a local model answers with Doris's search and Xolve's MCP tools; its trace goes to Doris, see DESIGN.md §5zo |
| `xolve-agents/` | One SQL task for agents on Spring AI, Embabel and Apache Burr (Python, over Flight): a question in, SQL out, which Xolve runs or refuses with its reason; scored against Xolve's own answers, see DESIGN.md §5zzg |

## On xolve-sql: engines

| Path | What |
|---|---|
| `xolve-beam/` | Xolve under Apache Beam: `XolveRead` (whole query per file, partial aggregates merged by Beam) and Beam SQL tables with filter push-down, see DESIGN.md §5i |
| `xolve-wayang/` | Xolve as an Apache Wayang platform: Wayang places operators by cost, Xolve fuses its stages, see DESIGN.md §5g |
| `xolve-jitsql/` | jitSQL doing Xolve SQL's exact GROUP BYs, with the filters and joins under them, on the CPU or a GPU (needs jitSQL installed locally and JDK 25), see DESIGN.md §5zzd |
| `xolve-hop/` | Apache Hop (a spike): a Xolve query as a transform of a Hop pipeline, against Hop's own transforms, see DESIGN.md §5zs |
| `xolve-datafusion/` | Apache DataFusion Java as a peer engine: DataFusion's SQL over Xolve tables (scans or whole Xolve queries), with filter pushdown and parallel partitions (by row group), see DESIGN.md §5n |

## On xolve-sql: tables and files

| Path | What |
|---|---|
| `xolve-iceberg/` | Apache Iceberg 1.12 tables: Iceberg plans and prunes the files, Xolve scans them, less the rows deleted, by position or by value; SQL over Iceberg tables, and over a catalog's (Apache Polaris, any REST catalog) with each table's own keys (S3, GCS, Azure); a query's rows appended as a snapshot, in the table's partitions (days, buckets and so on too), see DESIGN.md §5m |
| `xolve-paimon/` | Apache Paimon 2.1 tables: Paimon plans and prunes the splits, Xolve scans those that need no merge, deletion vectors applied; SQL over Paimon tables, see DESIGN.md §5zc |
| `xolve-hardwood/` | Parquet read and written by [Hardwood](https://hardwood.dev) in place of Xolve's own scan and parquet-java's writer: for `Query.parquet`, SQL tables, `Query.write` and Iceberg's writes once it is on the class path (`ParquetProvider`, `-Dxolve.parquet=xolve` to leave it out), or for one query or table by name (`HardwoodFormat`, `HardwoodTable`), see DESIGN.md §5zzh |
| `xolve-orc/` | Apache ORC files through ORC's Java library, under the same queries as Parquet (fused kernels, partitions by stripe) and as Xolve SQL tables (`OrcTable`), see DESIGN.md §5q |
| `xolve-kafka/` | Apache Kafka, through Iceberg: Avro records in a topic, Apache Iceberg's Kafka Connect sink writing a table, Xolve querying it, see DESIGN.md §5zl |

## On the core: engines

| Path | What |
|---|---|
| `xolve-spark/` | Xolve under Spark SQL: a `ColumnarRule` extension (Scala glue, Groovy translator and runtime) with partial aggregates inside Xolve's node, Spark's vector functions in Spark's arithmetic, a head start on `ORDER BY ... LIMIT`, Spark 4.3's nearest-by join, exact DECIMAL sums, dates and times by the session's clock, the same behind Apache Kyuubi and with Apache Celeborn's shuffle, see DESIGN.md §5e, §5zg, §5zh, §5zj, §5zv, §5zw, §5zx, §5zy, §5zz |
| `xolve-gluten/` | Xolve as an Apache Gluten 1.8 backend (Spark 4.2): a plain Gluten `Backend`, no Substrait or JNI; Gluten's release downloaded and verified by the build, see DESIGN.md §5k |
| `xolve-flink/` | Xolve as a Flink `AcceleratorProvider` (needs the gpu-offload Flink fork, see DESIGN.md §5b) |

## On the core: stores

| Path | What |
|---|---|
| `xolve-fluss/` | Apache Fluss 1.0 log tables, read as Fluss's own Arrow batches (a bounded snapshot), tested on Fluss's in-process cluster, see DESIGN.md §5zi |
| `xolve-ignite/` | Apache Ignite 2 caches (a spike): GROUP BYs run by Xolve on the nodes that hold the partitions, and merged; with `xolve-jitnn`, k-means the same way, see DESIGN.md §5zza |
| `xolve-druid/` | Apache Druid as the serving layer through Apache Polaris: Xolve writes hourly rows with HLL and KLL sketches into a Polaris table, Druid ingests it and merges them at query time, see DESIGN.md §5zze |
| `xolve-pinot/` | Apache Pinot as the serving layer: Xolve scores and aggregates, writing hourly rows with KLL and CPC sketches Pinot merges at query time, see DESIGN.md §5zf |
| `xolve-opendal/` | Apache OpenDAL as java.nio file systems: Parquet on S3, GCS, Azure (and OpenDAL's memory and fs services) wherever Xolve takes a Path, see DESIGN.md §5p |

## On the core: models and AI

| Path | What |
|---|---|
| `xolve-jitnn/` | jitNN models inside queries: zero-copy tensors over Arrow columns, k-means demo (runs on JDK 25, see DESIGN.md §5c) |
| `xolve-jitllm/` | jitLLM in the query's own JVM: yes/no judgements (DESIGN.md §5za), embeddings (§5zo) and, untested, free text (`JitLlmModel`) |
| `xolve-spring-ai/` | Xolve as a Spring AI `VectorStore` (filtered similarity search over Parquet in one kernel, CPU or GPU) and Spring AI chat models behind semantic filters, see DESIGN.md §5z, §5za |
| `xolve-langchain4j/` | Xolve as a LangChain4j `EmbeddingStore`, and LangChain4j's chat, decision and embedding models in queries (semantic filters, labels, `Query.embed`), with a demo on jinfer, which runs models in pure Java, see DESIGN.md §5z, §5za |

## On the core: scheduled jobs

| Path | What |
|---|---|
| `xolve-airflow/` | the demo query as an Airflow 3.4 Dag (Java SDK, declared in Groovy), see its README |
| `xolve-dataflow/` | A Groovy dataflow in one process (a spike): steps whose parameter names say what they take, run with Groovy 6's async tasks; plans passed on fuse into one query, see DESIGN.md §5zzf |
| `xolve-dolphinscheduler/` | Apache DolphinScheduler: the fraud-scoring workflow as Shell tasks, defined and run through its REST API, see DESIGN.md §5r |

## Notebooks

| Path | What |
|---|---|
| `notebooks/` | Xolve in Jupyter on the groovy-jupyter Groovy kernel, saved with their outputs: `xolve-tour.ipynb` (CPU) and `xolve-tour-gpu.ipynb` (TornadoVM; `./gradlew :xolve-sql:notebookLibGpu` first), see DESIGN.md §5t |
