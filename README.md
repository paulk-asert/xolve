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

# Xolve

A JVM-native, ASF-flavoured take on a composable execution engine, with AI inside the query: Arrow +
Parquet + Groovy + TornadoVM + jitLLM.
* **Pure JVM execution without C++/JNI overhead**: Via a single fused CPU or GPU kernel
* **In-kernel AI and vector inference**: Neural networks, vector similarity searches, and local LLM filters are compiled into the same execution kernel alongside standard analytics
* **Drop-in acceleration, with the engine's own answers**: beneath Spark, Flink, Beam, Wayang, Hop, Iceberg, Paimon and DataFusion, from 1.6× to over 100× faster on the queries measured; [the gains, measured](#the-gains-measured) has each, and where Xolve isn't faster.

Keep your existing platforms, analytics tools, storage and APIs if you want: Xolve plugs in underneath, through each platform's own extension point. Or optionally use a Groovy API for Python-level simplicity but with improved compile-time type checking for your queries.

[EXAMPLES.md](EXAMPLES.md) is a tour of the features, one runnable example each;
[DESIGN.md](DESIGN.md) has the design and the measurements, [NOTES.md](NOTES.md) the history behind
it, and [PITCH.md](PITCH.md) says why Apache projects might care.

**Status:** Xolve is an experimental prototype, exploring a Velox-style shared execution layer for the JVM. It is not production hardened.

**Currently supported**: Apache Airflow, Arrow (including Flight SQL), Beam, Burr, Calcite, Celeborn, DataFusion, DataSketches, DolphinScheduler,
Doris, Druid, Flink, Fluss, Gluten, Groovy, Hamilton, Hop, Iceberg, Ignite, Kafka, Kyuubi, OpenDAL, ORC, Ossie, Paimon, Parquet, Pinot, Polaris, Sedona, Spark,
Superset and Wayang; and Embabel, LangChain4j, Spring AI, the Model Context Protocol (MCP), jinfer, jitLLM, jitNN, jitSQL and TornadoVM.

<picture>
  <source srcset="docs/img/xolve-overview.svg" media="(prefers-color-scheme: light)">
  <img src="docs/img/xolve-overview-dark.svg" alt="Xolve under Spark, Flink, Beam, Wayang, its own SQL front end, Groovy, Python and AI agents (through its MCP server, Spring AI, Embabel and Apache Burr), with models in the query">
</picture>

The same Xolve brick sits under every stack, as Velox does under Presto, Spark (Gluten) and
PyTorch, and models run inside it: a trained fraud-scoring network compiles into the same fused
kernel as the analytics around it, under every engine (DESIGN.md §5o). Solid shapes are built and
tested in this repo; dashed ones are on the roadmap (Velox as a peer engine).

## The gains, measured

One query each, with and without Xolve, on an Apple M4 Pro (its Metal GPU where a row says GPU), every answer the
engine's own. The section linked has the setup, the runs and the caveats.

| Under | The query | Without Xolve | With Xolve | Gain | |
|---|---|---|---|---|---|
| **Apache Spark** | a FLOAT polynomial summed per category, 10M rows, GPU | 282 ms | 132 ms | **2.1×** | [§5zg](DESIGN.md#5zg-built-sparks-partial-aggregate-inside-xolves-node) |
| | a DOUBLE haversine averaged per region, 10M rows, CPU | 186 ms | 119 ms | **1.6×** | [§5zg](DESIGN.md#5zg-built-sparks-partial-aggregate-inside-xolves-node) |
| | TPC-H q1: DECIMAL sums and averages over 6M rows | 1,104 ms | 270 ms | **4.1×** | [§5zz](DESIGN.md#5zz-built-decimal-under-the-spark-rule) |
| | `ORDER BY price * qty LIMIT 10` over 20M rows | 309 ms | 103 ms | **3.0×** | [§5zw](DESIGN.md#5zw-built-sparks-order-by--limit-k-over-xolve) |
| | nearest-by join: 100 queries against 100,000 embeddings | 9.4 s written by hand (41 s by Spark's own join) | 0.63 s | **15×** (65×) | [§5zx](DESIGN.md#5zx-built-spark-43s-nearest-by-join) |
| **Apache Flink** | a fraud model and its analytics, 4M rows, CPU | 8,348 ms | 3,426 ms | **2.4×** | [§5o](DESIGN.md#5o-built-analytics-and-ai-in-one-query-fraud-scoring) |
| **Apache Beam** | the same, on the Spark, Flink and Direct runners | 9.3 s, 34 s, 64 s | 0.55 s, 1.1 s, 0.52 s | **17×, 31×, 123×** | [§5o](DESIGN.md#5o-built-analytics-and-ai-in-one-query-fraud-scoring) |
| **Apache Wayang** | Parquet, filter, map, reduce by key, 4M rows | 1,087 ms | 82 ms | **13×** | [§5g](DESIGN.md#5g-built-xolve-as-an-apache-wayang-platform-xolve-wayang) |
| **Apache Iceberg** | GROUP BY over 4M rows in 16 files, against its generic reader | 1,025 ms | 64 ms | **16×** | [§5m](DESIGN.md#5m-built-apache-iceberg-tables-xolve-iceberg) |
| **Apache Paimon** | the same, against Paimon's reader | 374 ms | 59 ms | **6.3×** | [§5zc](DESIGN.md#5zc-built-apache-paimon-tables-xolve-paimon) |
| **Apache Hop** | Parquet, filter, group by, warm (a spike) | 1,285 ms | 85 ms | **15×** | [§5zs](DESIGN.md#5zs-spike-a-xolve-query-as-an-apache-hop-transform-xolve-hop) |
| **Apache DataFusion** | 28 transcendental functions a row, 4M rows, GPU | 112 ms | 66 ms | **1.7×** | [§5n](DESIGN.md#5n-built-apache-datafusion-java-as-a-peer-engine-xolve-datafusion) |
| **Python** | the fraud query in numpy and pandas, 4M rows, GPU | 301 ms | 85 ms | **3.5×** | [§5o](DESIGN.md#5o-built-analytics-and-ai-in-one-query-fraud-scoring) |
| **A JVM engine's UDF** | the same model called per row | 1,636 ms | 85 ms | **19×** | [§5o](DESIGN.md#5o-built-analytics-and-ai-in-one-query-fraud-scoring) |
| **Xolve's own scan** | Parquet into Arrow, 7 columns of 4M rows, against parquet-mr's `ColumnReader` | 392 ms | 48 ms | **8.2×** | [§5f](DESIGN.md#5f-built-data-movement-scan-spark-scan-takeover-compaction) |
| **Repeated queries** | the table cache, warm | 50–166 ms | 29–120 ms | **1.4–1.9×** | [§5zq](DESIGN.md#5zq-built-a-table-cache-for-repeated-queries) |
| **Start-up** | a process that runs one query over 1M rows | 1.27 s | 0.47 s | **2.7×** | [§5zd](DESIGN.md#5zd-built-start-up-with-a-leyden-aot-cache-and-an-on-disk-kernel-cache) |

**Where it isn't faster:**

| Under | Where | What happens | |
|---|---|---|---|
| **Apache Spark** | a single cheap Project or Filter | Spark keeps it (below `spark.xolve.minCost`); one heavy enough to take can be level, or slower on the GPU, as Spark's whole-stage code is tight | [§5e](DESIGN.md#5e-built-xolve-under-spark-sql-xolve-spark), [§5f](DESIGN.md#5f-built-data-movement-scan-spark-scan-takeover-compaction) |
| | over Spark's own cached columns | level | [§5zp](DESIGN.md#5zp-measured-spark-43s-small-data-work-project-feather-with-xolve) |
| | vector functions over nested arrays | level: decoding the arrays is most of the time | [§5zv](DESIGN.md#5zv-built-sparks-vector-functions-under-the-spark-rule) |
| | TPC-H as a whole | level: q17 a third faster, short queries such as q6 up to 65% slower | [§5zy](DESIGN.md#5zy-built-tpc-h-under-the-spark-rule-and-the-types-it-asked-for) |
| **Apache DataFusion** | scans, filters, strings, cheap arithmetic | DataFusion keeps them, at its own speed (as Xolve's tables they took 2 to 3.5 times as long) | [§5n](DESIGN.md#5n-built-apache-datafusion-java-as-a-peer-engine-xolve-datafusion) |
| **Apache Wayang** | 20,000 rows | Wayang's optimizer keeps them on Java: 19 ms, against 25 ms with Xolve | [§5g](DESIGN.md#5g-built-xolve-as-an-apache-wayang-platform-xolve-wayang) |
| **Apache Hop** | the first run | the same both ways: Xolve's first pays for starting Calcite and the JIT | [§5zs](DESIGN.md#5zs-spike-a-xolve-query-as-an-apache-hop-transform-xolve-hop) |

The baselines are the engines as they come. For Beam SQL, Iceberg's and Paimon's generic readers and Wayang's Java
platform that is a slow path, so their large factors are room left on the table, not a contest with a tuned engine;
Spark and DataFusion are fast engines, and their rows are the fair fight.
## How is it done?

* **GPU Acceleration**: Automatic GPU Offloading, Cost-Based Placement
* **Core JVM & Execution Tricks**: Single Fused Kernels, Zero-Copy Memory Layout, Compile-Time Simplification
* **I/O, Indexing, and Startup Optimizations**: Aggressive Data Skipping, Custom Parallel Page Decoding, Algorithmic Shortcuts, AOT & Kernel Caching

**One engine under many.** You keep calling Spark, Calcite, Wayang, Sedona, Spring AI or LangChain4j as you do now. The
translation step in the picture isn't another layer for you to call: it runs inside the plugin, when a query is
planned or a search is made, not for every row.

<!-- IntelliJ's Markdown preview resolves <img src> to the local file but not <source srcset>, so a
     source that matches there shows nothing: the img is the dark version (a dark IDE falls through to
     it) and only light-scheme or reduced-motion readers get a source (GitHub resolves both). -->
<picture>
  <source srcset="docs/img/engines-still.png" media="(prefers-color-scheme: light) and (prefers-reduced-motion: reduce)">
  <source srcset="docs/img/engines-dark-still.png" media="(prefers-reduced-motion: reduce)">
  <source srcset="docs/img/engines.gif" media="(prefers-color-scheme: light)">
  <img src="docs/img/engines-dark.gif" width="800" alt="Six engine cards along the top: Spark SQL, Calcite SQL, Wayang, Sedona, Spring AI and LangChain4j. One at a time, a plan node drops from an engine to a translator. Spark's BroadcastHashJoinExec becomes JoinMatch and JoinValue; Calcite's WHERE price > 20.1 becomes a comparison; Sedona's ST_Contains becomes a spatial predicate; Wayang's SpatialFilterOperator, Spring AI's similarity search with a filter, and LangChain4j's isNotIn filter are translated too. Each lands in one fused kernel box, CPU or GPU. Two are refused and go back to their engine with the reason: Spark's FULL OUTER JOIN (a FULL join) and Sedona's LINESTRING geometry (not a POINT or POLYGON). Counters show translated, in the kernel, and kept by its engine.">
</picture>

**Run it exactly, or hand it back.** A step that Xolve can accelerate with the same result it does, other steps stay with its original engine, and Xolve says why.

## Highlights

- **One fused kernel per query, on the CPU or the GPU.** Filters, projections, joins and aggregation
  compile into a single generated kernel. Beside DataFusion, an arithmetic-heavy query on the Metal
  GPU took 57 ms against DataFusion's own 104 ms, 1.8× faster ([§5n](DESIGN.md#5n-built-apache-datafusion-java-as-a-peer-engine-xolve-datafusion)).
- **Under the engines you already use:** Spark, with projections, filters and broadcast hash joins
  ([§5e](DESIGN.md#5e-built-xolve-under-spark-sql-xolve-spark)), and partial aggregates done inside Xolve's node to Spark's
  bits, a GROUP BY up to 2.1× faster than Spark alone ([§5zg](DESIGN.md#5zg-built-sparks-partial-aggregate-inside-xolves-node)); Flink, Beam, Wayang, Calcite SQL and DataFusion; Sedona; and Spring AI and
  LangChain4j. Every integration is tested against the engine's own answers.
- **Queries in Groovy, as strings or closures:** `filter('price > 20')` or `filter { price > 20 }`;
  a compile-time transform keeps a closure's source, so both give the same plan, and a closure
  Xolve can't run is a compile error with the reason
  ([EXAMPLES](EXAMPLES.md#the-same-with-closures), [§5zb](DESIGN.md#5zb-built-expressions-as-groovy-closures-xolve-groovy)).
  String filters (`category in ['books', 'toys']`, `LIKE`, `LOWER`, `SUBSTRING`, `REPLACE`), DATE columns, with their months and years, and TIMESTAMPs, to the microsecond, work in the DSL and in SQL,
  fused with the numeric parts ([EXAMPLES](EXAMPLES.md#strings-and-dates), [§5zm](DESIGN.md#5zm-built-string-predicates-and-date-columns)).
  GINQ shapes Xolve's results, and with Groovy 7's SQL backend (a preview) a GINQ query becomes
  SQL that Xolve runs ([EXAMPLES](EXAMPLES.md#ginq-groovys-query-language), [§5zk](DESIGN.md#5zk-built-ginq-over-xolve-results-and-ginqs-sql-backend-over-xolve)).
- **Joins that stay fused:** broadcast hash joins inside the kernel, with one-to-many matches and
  BIGINT, string and composite keys ([§5u](DESIGN.md#5u-built-broadcast-hash-joins-fused-into-the-kernels)).
- **In the AI stack, the compute brick:** Xolve isn't a database. It's where models meet data inside
  the engines you already run, beside the systems that serve AI (Doris, Pinot, vector stores)
  ([PITCH](PITCH.md#xolve-in-the-ai-stack)):
  - **inference inside analytics:** a neural network compiled into the same kernel as the analytics
    ([§5o](DESIGN.md#5o-built-analytics-and-ai-in-one-query-fraud-scoring)); vector search as a Spring AI `VectorStore` and a
    LangChain4j `EmbeddingStore` ([§5z](DESIGN.md#5z-built-vector-search-and-xolve-as-a-spring-ai-vectorstore-xolve-spring-ai));
    semantic filters and classification judged in-process by jitLLM, where Qwen3 8B labelled 12 of
    12 test reviews in 5.5 s ([§5za](DESIGN.md#5za-built-semantic-filters-a-models-yesno-per-row)),
    and the same in SQL as `AI_FILTER` and `AI_CLASSIFY`, after the cheap conditions
    ([§5zr](DESIGN.md#5zr-built-ai_filter-and-ai_classify-in-sql-with-parallel-model-calls)),
    and vector search in SQL, `COSINE_SIMILARITY(embedding, EMBED('...'))` ([§5zt](DESIGN.md#5zt-built-vector-search-in-xolve-sql)),
    with an IVF index for approximate search when asked for by name ([§5zu](DESIGN.md#5zu-built-an-ivf-vector-index-vectorindex)),
    and Spark 4.3's own `vector_cosine_similarity` and friends in Xolve's kernels, bit for bit as Spark computes them
    ([§5zv](DESIGN.md#5zv-built-sparks-vector-functions-under-the-spark-rule)), with only the rows that can be in an
    `ORDER BY ... LIMIT` going on to Spark ([§5zw](DESIGN.md#5zw-built-sparks-order-by--limit-k-over-xolve)), and its nearest-by join
    without a sort of every pair: 100 queries against 100,000 embeddings in 0.6 s rather than 41 s ([§5zx](DESIGN.md#5zx-built-spark-43s-nearest-by-join));
  - **feeding the systems that serve AI:** scores handed to Pinot ([§5zf](DESIGN.md#5zf-built-apache-pinot-as-the-serving-layer-xolve-pinot)),
    fresh data from Kafka and Fluss, and embeddings computed where Xolve scans (`Query.embed`) and loaded
    into Doris's vector index, where a local agent searches them and asks Xolve for exact numbers
    ([EXAMPLES](EXAMPLES.md#an-agent-loop-beside-apache-doris), [§5zo](DESIGN.md#5zo-built-an-agent-loop-beside-apache-doris-xolve-agent));
  - **a tool agents can trust:** exact answers or refusals with the reason, through Xolve's MCP
    server: tables, plans and SQL as tools ([EXAMPLES](EXAMPLES.md#an-mcp-server-for-agents), [§5zn](DESIGN.md#5zn-built-xolve-as-an-mcp-server-for-agents-xolve-mcp)),
    and, from an Apache Ossie model, metrics asked for by name, so "revenue" means what the organization says it does
    (a spike, [EXAMPLES](EXAMPLES.md#metrics-by-name-from-an-apache-ossie-model), [§5zzb](DESIGN.md#5zzb-built-a-spike-apache-ossie-metrics-answered-by-xolve-xolve-ossie)).

<picture>
  <source srcset="docs/img/agent-loop-still.png" media="(prefers-color-scheme: light) and (prefers-reduced-motion: reduce)">
  <source srcset="docs/img/agent-loop-dark-still.png" media="(prefers-reduced-motion: reduce)">
  <source srcset="docs/img/agent-loop.gif" media="(prefers-color-scheme: light)">
  <img src="docs/img/agent-loop-dark.gif" width="800" alt="An agent loop beside Apache Doris, looped. Sixteen reviews fly from Xolve's reviews.parquet, embedded with Query.embed, into Doris's HNSW index. The question appears: is there a region where complaints about garden products stand out? The agent (qwen3:8b through jitLLM) searches Doris: the question's point lights its five nearest reviews, which fly back. It asks Xolve through the MCP server with INITCAP(category) = 'Garden', and Xolve refuses with the reason: INITCAP has no Xolve kernel equivalent. The agent rewrites the query, and Xolve's counts per region grow: 23 in region 3, then 7, 7, 6, 4, 4, 3 and 2. The answer types in: region 3, 23 garden complaints, the most, next 7, from SQL; reviews mention leaking hoses. Every model turn and tool call drops a square into the trace, which goes to Doris, and Doris totals it: 4 model turns, 1 search, 2 queries, 1 refused.">
</picture>

The agent loop beside Doris ([EXAMPLES](EXAMPLES.md#an-agent-loop-beside-apache-doris)): Xolve embeds where it scans and
answers exactly or refuses with the reason, Doris indexes and serves, and a local model reasons and calls tools.

- **Spatial, with JTS's answers:** OGC predicates under Wayang and Sedona, and row groups skipped by
  bounding box, 3 of 16 read in the test ([§5y](DESIGN.md#5y-built-spatial-predicates-the-subset-wayang-and-sedona-share)).
- **Your data, where it lives:** Parquet, ORC, Iceberg (also through a catalog such as Polaris, each table read and
  written with the keys the catalog gives for it, [§5m](DESIGN.md#5m-built-apache-iceberg-tables-xolve-iceberg)), Paimon, Fluss log tables (read as Fluss's own Arrow
  batches, [§5zi](DESIGN.md#5zi-built-apache-fluss-log-tables-xolve-fluss)), Ignite caches (queried on the nodes that hold
  them, a spike, [§5zza](DESIGN.md#5zza-built-a-spike-apache-ignite-2-with-xolve-and-jitnn-on-its-nodes-xolve-ignite)) and object stores through OpenDAL. Row-group
  pruning read 1 of 12 groups, 9 ms against 24 ms ([§5w](DESIGN.md#5w-built-parquet-row-group-pruning)), and four parallel writers
  wrote 4M rows in 313 ms ([§5v](DESIGN.md#5v-built-writing-query-results-parquet-and-orc)). An opt-in table cache keeps decoded
  column chunks for repeated queries (agents, dashboards): 1.4–1.9× faster warm ([§5zq](DESIGN.md#5zq-built-a-table-cache-for-repeated-queries)).
- **Quick to start:** JDK 25's AOT cache and Xolve's on-disk kernel cache take a process that starts,
  runs one query over 1M rows and exits from about 1.27 s to 0.47 s, on the CPU or the GPU. The data
  path (Parquet into Arrow, host aggregation) also runs in a GraalVM native image at the JVM's speed,
  0.21 s for the whole process; kernels built into the image are next
  ([§5zd](DESIGN.md#5zd-built-start-up-with-a-leyden-aot-cache-and-an-on-disk-kernel-cache)).
- **Honest by construction:** what Xolve can't compute exactly as the engine would is refused with
  the reason, never approximated. Approximation happens only when asked for by name: DataSketches
  distinct counts and quantiles, whose HLL sketches have exactly Spark's registers, and a GPU's
  last-bit drift in SIN or EXP (`xolve.allowDrift`), which a model's expressions are allowed by
  default ([§4](DESIGN.md#4-platform-notes), [§5ze](DESIGN.md#5ze-built-approximate-aggregates-with-apache-datasketches)). Every query runs within a memory budget
  ([§5x](DESIGN.md#5x-built-memory-budgets-per-query)).
- **Plays with the tools around it:** Arrow Flight SQL with a Superset dashboard
  ([§5s](DESIGN.md#5s-built-arrow-flight-sql-and-an-apache-superset-dashboard-over-xolve)); Apache Pinot serving Xolve's
  fraud scores to user- and agent-facing queries in milliseconds ([§5zf](DESIGN.md#5zf-built-apache-pinot-as-the-serving-layer-xolve-pinot));
  Spark behind Apache Kyuubi, with Xolve's extension from configuration alone, and Xolve as a Kyuubi
  JDBC engine beside Apache Doris ([§5zh](DESIGN.md#5zh-built-apache-kyuubi-in-front-of-spark-with-xolve)), and Apache Celeborn as Spark's shuffle under it
  ([§5zj](DESIGN.md#5zj-built-apache-celeborn-as-sparks-shuffle-under-xolve)); Jupyter, the Groovy shell, Airflow and DolphinScheduler.

A query, written both ways (filter, computed column and GROUP BY, fused into one kernel):

```groovy
Query.parquet('build/sales')
     .filter('price > 20 && qty != null')
     .project(region: 'region', revenue: 'price * qty * (1 + tax)')
     .aggregate(['region'], sum('revenue'), count())
     .execute()

def min = 20                                    // with xolve-groovy: closures, checked at compile time
Query.parquet('build/sales')
     .filter { price > min && qty != null }     // min is a variable, so its value; the rest are columns
     .project(region: 'region', revenue: { price * qty * (1 + tax) })
     .aggregate(['region'], sum('revenue'), count())
     .execute()
```

<!-- To regenerate the overview: python3 docs/img/make-overview.py docs/img/xolve-overview.svg, and the
     version for dark pages: python3 docs/img/make-overview.py docs/img/xolve-overview-dark.svg --dark
     As for the figure below, the dark one is the img and the light one a source, so IntelliJ's
     preview shows it too. -->

<picture>
  <source srcset="docs/img/query-path-still.png" media="(prefers-color-scheme: light) and (prefers-reduced-motion: reduce)">
  <source srcset="docs/img/query-path-dark-still.png" media="(prefers-reduced-motion: reduce)">
  <source srcset="docs/img/query-path.gif" media="(prefers-color-scheme: light)">
  <img src="docs/img/query-path-dark.gif" width="800" alt="One run of a star-schema query, looped. Above a box labelled fused kernel, the regions dimension is filtered (weight > 0.5) once: three of its seven rows stay behind and four drop into a join table. A sweep down the sales file's row-group footers marks two row groups skipped, because their qty statistics rule out qty > 3. Each of the four remaining row groups sends a batch of rows into the kernel, where they pass a qty > 3 gate (failures drop into a filtered-out tray), then a probe of the join table (rows with no match drop into a no-match tray, matches take their region's colour), then fall into one bin per region. Four result rows appear with each bin's count, and counters along the bottom track row groups read, rows read, filtered, unmatched, aggregated and result rows.">
</picture>

How one query runs inside the brick (illustrative data): the dimension's filter runs once while its
join table is built, footer statistics skip row groups before they are read, and filter, join probe
and aggregation are one generated kernel per batch, on the CPU or the GPU. The scene is
[docs/img/query-path.js](docs/img/query-path.js), rendered in a light and a dark version with the
[animated-flow-gif](https://github.com/jamescarr/animated-flow-gif) skill's scripts (the commands
are in its header comment).

`EXPLAIN` tells the same story, and settles "the CPU or the GPU". For that query over 4M rows, on a Mac whose
GPU is there to use (the part that says where things run, with its longest lines cut):

```
Runs on tornado (its device has no fp64):
  FusedAggregate[filter ((qty > 3.0) AND match(regions on region)), by region: SUM((price * regions.weight[region])), ...]:
      on the CPU: it is cheap, at a cost of 8 a row: below 40, moving the columns costs more than the device saves
    ParquetScan[4 file(s)]: on the JVM
  regions, built into a table first (here taken to have one row for each region):
    FilterProject[filter (weight > 0.5)]: on the CPU: it is cheap, at a cost of 1 a row ...
      ParquetScan[1 file(s)]: on the JVM
```

The regions are filtered and built into a table, and the filter, the probe and the sum are one kernel. There is more
in [EXAMPLES.md](EXAMPLES.md#why-a-query-runs-where-it-does).

## Layout

<!-- Drawn from docs/img/modules.json: docs/img/slim-archify.py says how to redraw it -->
<picture>
  <source srcset="docs/img/modules.svg" media="(prefers-color-scheme: light)">
  <img src="docs/img/modules-dark.svg" width="880" alt="Xolve's modules, with arrows to what each is built on. The core has the expressions, the kernel generator, the CPU and GPU backends and Parquet; it uses gpukernel, and xolve-groovy is on it. xolve-sql is on the core: Apache Calcite parses and plans, Xolve runs the plan. On xolve-sql: services (flight, kyuubi, ginq), agents and metrics (mcp, ossie, agent), engines (beam, wayang, hop, datafusion, jitsql) and tables (iceberg, paimon, orc, kafka). On the core directly: engines (spark, gluten, flink), stores (fluss, ignite, pinot, opendal), models and AI (jitnn, jitllm, spring-ai, langchain4j) and scheduled jobs (airflow, dolphinscheduler).">
</picture>

The core is in `src/main/groovy/xolve`; each module is a folder, `xolve-` and the name in the diagram. An engine, a
format or a service is in a module of its own, so you take only what you use. [LAYOUT.md](LAYOUT.md) says what each one does.

## Running

JDK 21 (Gradle toolchain). TornadoVM 8.3.1 comes from Maven Central: no SDK needed. The driver
is `metal` on macOS and `opencl` elsewhere; override with `-PtornadoDriver=cuda|opencl|metal`.

```
./gradlew test                         # unit tests + randomized kernel checks (CPU)
./gradlew publishToMavenLocal          # Xolve's modules in ~/.m2, as io.github.paulk-asert:xolve, :xolve-sql, ...
./gradlew rat                          # licence headers (Apache RAT): a new file starts with gradle/LICENSE_HEADER, as a comment
./gradlew testGpu                      # the randomized kernel checks on the TornadoVM device (exact, strict FP)
./gradlew runCpu                       # demo query on the CPU backend (writes build/sales first)
./gradlew runGpu                       # same with TornadoVM
./gradlew cdataBench -Pargs="rows=1000000 files=4"   # query results to a C consumer through the FFM C Data/Stream export
./gradlew runGpu -Pargs="bench"        # kernel throughput, cheap vs heavy; fused vs unfused GROUP BY
./gradlew runGpu -Pargs="bench fusionBatch=1048576"   # the same with 1M-row batches
./gradlew runCpu -Pargs="rows=100000 files=2 printKernel"   # show the generated kernels
./gradlew scanBench -Pargs="rows=1000000 files=4"           # Parquet scan: ColumnReader vs page decoder, prefetch, parallel
./gradlew writeBench -Pargs="build/sales"                  # writing Parquet: each compression, one writer and writers side by side
```

JVM options via `-PjvmFlags="..."`:

| flag | effect |
|---|---|
| `-Dtornado.threadInfo=True` | print backend and device for each kernel launch |
| `-Dxolve.dumpDir=build/kernels` | write each kernel's Groovy source and class files |
| `-Dxolve.minGpuCost=0` | offload every kernel, however cheap |
| `-Dxolve.fastMath=true` | let the device use fast-math (tests then compare with a tolerance) |
| `-Dxolve.flushTiny=true` | let the device take FLOATs nearer 0 than about 1.2e-38 for 0, if it does, instead of looking through each batch for them ([§4](DESIGN.md#4-platform-notes)); under Spark, `spark.xolve.flushTiny=true` |
| `-Dxolve.identities=false` | keep `x * 1`, `x + 0`... (the simplifier drops them by default) |
| `-Dxolve.memory=2g` | each query's memory budget (default: half the machine's memory); `Query.memory(...)` per query |
| `-Dxolve.join.maxBuildRows=N` | the largest join build side to broadcast (default 16M rows) |
| `-Dxolve.fuse=false` | plan FilterProject + HashAggregate instead of the fused pipeline |
| `-Dxolve.rowsPerItem=N` | rows per work item in fused kernels (default: by backend and batch size) |
| `-Dxolve.scan.decoder=columnreader` | decode Parquet with parquet-column's ColumnReader instead of the page decoder |
| `-Dxolve.parquet=xolve` | with `xolve-hardwood` on the class path, keep Xolve's own Parquet scan and parquet-java's writer ([§5zzh](DESIGN.md#5zzh-built-parquet-by-hardwood-for-those-who-add-it-xolve-hardwood)) |
| `-Dxolve.scan.prefetch=false` | don't read the next row group in the background |
| `-Dxolve.scan.parallel=false` | decode a batch's columns one after another |

Flink SQL through the accelerator SPI (once the fork is in `~/.m2`, see DESIGN.md §5b):

```
./gradlew :xolve-flink:test                                   # IR translator tests
./gradlew :xolve-flink:flinkDemo -Pargs="rows=2000000" \
    -PjvmFlags="-Dorg.slf4j.simpleLogger.defaultLogLevel=error"   # Flink alone vs with Xolve, row by row
```

Spark SQL through the extension, and through Apache Gluten:

```
./gradlew :xolve-gluten:glutenDemo -Pargs="rows=10000000 backend=gpu"   # Spark SQL through Gluten with Xolve as the backend
./gradlew :xolve-spark:sparkRandom -Pargs="cases=2000 seed=7 backend=cpu"   # random queries against Spark alone (or backend=gpu); a failure is cut down
./gradlew :xolve-spark:test                                  # Spark with and without Xolve (CPU backend)
./gradlew :xolve-spark:sparkDemo -Pargs="rows=10000000 runs=5"  # 13 queries: Spark alone, Xolve over Spark's scan, Xolve as the scan
./gradlew :xolve-spark:sparkDemo -Pargs="rows=10000000 only=polynomial batch=1048576"   # one query, bigger batches
./gradlew :xolve-spark:sparkVectorBench -Pargs="/path/for/data 100000"   # vector_cosine_similarity: Spark alone, Xolve CPU and GPU
./gradlew :xolve-spark:sparkTopKBench -Pargs="/path/for/data 20000000 100000"   # ORDER BY ... LIMIT: Spark alone, Xolve without and with top k
./gradlew :xolve-spark:sparkNearestBench -Pargs="/path/for/data 100000"   # nearest-by join: Spark alone, written by hand, and Xolve
./gradlew :xolve-spark:sparkTpch -Pargs="dir=/path/for/data sf=1"   # the TPC-H queries: the same answers, what Xolve takes and why it leaves the rest
./gradlew :xolve-spark:sparkTimeBench -Pargs="/path/for/data"         # dates and times: Spark alone, Xolve on the CPU and by default
./gradlew :xolve-spark:sparkDecimalBench -Pargs="/path/for/data 1"   # DECIMAL sums: Spark alone, Xolve on the CPU and by default, by sums, rows kept and groups
./gradlew :xolve-spark:sparkVectorGpu                            # Spark's vector functions on the device against Spark alone
./gradlew :xolve-spark:kyuubiDemo   # Spark through Apache Kyuubi (downloads Kyuubi and Spark, ~0.85 GB, once; macOS/Linux)
./gradlew :xolve-spark:celebornDemo # Spark's shuffle through Apache Celeborn (downloads Celeborn, ~0.43 GB, once; macOS/Linux)
./gradlew :xolve-kyuubi:kyuubiJdbcDemo # Kyuubi's JDBC engine in front of Xolve (Flight SQL) and Apache Doris (Docker)
./gradlew deviceShareDemo           # several sessions' queries sharing one GPU (xolve.gpu.slots, xolve.gpu.whenBusy)
./gradlew cacheBench                # repeated queries without the table cache, then with it cold and warm
./gradlew :xolve-dataflow:dataflowDemo   # a Groovy dataflow: steps named by their parameters, plans fused, branches in parallel (a spike)
./gradlew :xolve-agents:springAiAgent    # one SQL task for agents, here on Spring AI, with a local model (Ollama): Xolve's refusals say why
./gradlew :xolve-agents:embabelAgent     # the same on Embabel: typed states, the model proposes and Xolve checks
./gradlew :xolve-agents:burrAgent        # the same on Apache Burr, in Python over Flight (venv via uv); -Pargs="runs=3 only=q1,q7"
./gradlew :xolve-groovy:ginqDemo    # GINQ over a Xolve result: Xolve aggregates, GINQ joins, orders and limits
./gradlew :xolve-ginq:ginqSqlDemo   # GINQ as SQL (Groovy 7 preview, GEP-26) on Xolve and Apache Doris (Docker)
```

Analytics and AI: the fraud-scoring network in the query, in every engine (DESIGN.md §5o):

```
./gradlew fraudDemo -Pargs="rows=1000000 files=4"   # analytics + AI: a fraud-scoring network fused into the query
./gradlew :xolve-flight:fraudPythonDemo -Pargs="rows=1000000 files=4"   # the same from Python: numpy alone, Xolve exporting, Xolve alone
./gradlew :xolve-flink:flinkFraudDemo -Pargs="rows=4000000"   # the same in Flink SQL, with and without the accelerator
./gradlew :xolve-beam:beamFraudDemo -Pargs="rows=1000000 files=4"   # the same in Beam: Beam SQL alone vs XolveRead, per runner
./gradlew trainFraudModel   # retrains the network (2 s) and rewrites its weights
```

Apache Beam, SQL through Apache Calcite, Apache Wayang:

```
./gradlew :xolve-beam:beamDemo -Pargs="rows=1000000 files=4"   # Beam SQL alone vs over Xolve tables vs XolveRead vs Xolve directly
./gradlew :xolve-beam:beamDemo -Pargs="rows=1000000 files=4 runner=flink"   # the same on Beam's Flink runner (embedded Flink 2.2)
./gradlew :xolve-beam:beamDemo -Pargs="rows=1000000 files=4 runner=spark"   # ... and on Beam's Spark runner (Spark 4.3, local[4])
./gradlew :xolve-sql:sqlDemo -Pargs="backend=cpu"   # SQL through Calcite and Xolve: plans, results, profiles
./gradlew :xolve-wayang:sqlOnWayang                    # SQL -> Wayang plan (lambdas + SQL text): Java only vs Java + Xolve
./gradlew :xolve-wayang:wayangDemo -Pargs="rows=4000000"   # one Wayang plan: Java only vs Java + Xolve, placement and results
```

Apache DataFusion Java as a peer engine:

```
./gradlew :xolve-datafusion:datafusionDemo -Pargs="rows=1000000 files=4 handBack=false"   # DataFusion alone vs DataFusion over Xolve tables (partitions=1 to compare)
./gradlew :xolve-datafusion:datafusionDemo -PjvmFlags="-Dxolve.allowDrift=true" -Pargs="backend=gpu weight=4 batch=1048576 only=arithmetic"   # where Xolve on the GPU helps
./gradlew :xolve-datafusion:datafusionDemo -Pargs="rows=4000000 files=1 rowGroupMB=8"   # one file, partitioned by row group
./gradlew startupLib                   # jars for a JDK 25 AOT cache; with -Dxolve.kernelCache=dir, a one-query process ~63% faster (DESIGN.md §5zd)
```

Storage: Apache Iceberg (and its catalogs, Apache Polaris among them), Apache Paimon, Apache Fluss, Apache Ignite, object stores through Apache OpenDAL (Apache ORC: `./gradlew :xolve-orc:test`):

```
./gradlew :xolve-opendal:test -Dxolve.s3.endpoint=http://127.0.0.1:9000   # Xolve over S3 (a local S3 server in Docker, see DESIGN.md §5p)
./gradlew :xolve-iceberg:icebergDemo -Pargs="rows=2000000"   # SQL over an Iceberg table, pruned, against Iceberg's own reader
./gradlew :xolve-druid:druidDemo   # Druid serving what Xolve wrote into Polaris (Druid, Polaris and RustFS on localhost, DESIGN.md §5zze)
./gradlew :xolve-iceberg:test --tests '*PolarisTest' -Dxolve.polaris=http://127.0.0.1:8181 -Dxolve.polaris.s3=http://127.0.0.1:19000   # against Apache Polaris (DESIGN.md §5m)
./gradlew :xolve-paimon:paimonDemo -Pargs="rows=2000000"     # the same over a Paimon table, against Paimon's own reader
./gradlew :xolve-fluss:flussDemo                              # a Fluss log table (in-process cluster): Xolve over its Arrow batches, against its row scanner
./gradlew :xolve-ossie:test                                   # Ossie's wide table compliance suite, 61 cases
./gradlew :xolve-ignite:igniteDemo -Pargs="rows=3000000 nodes=3"   # a GROUP BY over an Ignite cache: Ignite's two SQL engines, and Xolve on each node
./gradlew :xolve-kafka:kafkaIcebergDemo                       # Avro records through Kafka and Iceberg's Kafka Connect sink (Docker), Xolve over the table
./gradlew :xolve-mcp:installDist                              # Xolve as an MCP server: then claude mcp add xolve -- <path>/xolve-mcp/build/install/xolve-mcp/bin/xolve-mcp sales=<path>/build/sales
./gradlew :xolve-mcp:mcpDemo                                  # what an agent sees: tables, a query, a refusal with its reason, metrics by name
./gradlew :xolve-agent:agentDemo -Pargs="chat=<qwen3:8b GGUF> embed=<Qwen3-Embedding GGUF>"   # the agent loop beside Doris (Docker)
./gradlew :xolve-spark:featherExperiment -Pargs="rows=1000000 cache=arrow"           # Spark 4.3's Arrow cache and single-task execution with Xolve
./gradlew :xolve-pinot:pinotDemo        # Xolve scores, Pinot serves (a Pinot QuickStart on localhost, see DESIGN.md §5zf)
```

Python, SQL tools and dashboards: Arrow Flight, Arrow Flight SQL, Apache Superset:

```
./gradlew :xolve-flight:flightSqlPythonCheck   # Xolve over Arrow Flight SQL from Python: ADBC and SQLAlchemy against pandas
./gradlew :xolve-flight:supersetDemo -Pargs="data=$PWD/build/fraud-1000000-4"   # a Superset dashboard over Xolve (setup in DESIGN.md §5s)
./gradlew :xolve-flight:pythonDemo -Pargs="rows=1000000 files=4"   # Flight service + Hamilton dataflow + pyarrow check (venv via uv)
./gradlew :xolve-flight:flightServer -Pargs="8815 sales=/path/to/sales"   # just the service, for your own Python
```

Orchestration: Apache DolphinScheduler (Apache Airflow: see xolve-airflow/README.md):

```
./gradlew :xolve-dolphinscheduler:dolphinDemo   # the fraud workflow in DolphinScheduler (a standalone server in Docker, see DESIGN.md §5r)
./gradlew :xolve-hop:hopDemo -Pargs="rows=1000000 files=4"   # a GROUP BY on Hop's local engine: Hop's transforms against an XolveQuery transform (§5zs)
```

jitSQL for Xolve SQL's exact GROUP BYs (once jitSQL is in `~/.m2`, see DESIGN.md §5zzd):

```
./gradlew :xolve-jitsql:jitsqlBench -Pargs="dir=/path/to/tpch modes=cpu,cpu_resident"   # TPC-H queries with and without it
```

jitNN models inside a query (on JDK 25, see DESIGN.md §5c):

```
./gradlew :xolve-jitnn:whiskyDemo -Pargs="rows=4000000 runs=3"   # k-means on GPU and CPU backends
./gradlew :xolve-jitnn:igniteWhiskyDemo -Pargs="rows=3000000 nodes=3"   # the same over an Ignite cache, a step on each node (§5zza)
```

With an unpacked SDK (`-PtornadoHome=...` or `TORNADOVM_HOME`) there are also `runGpuSdk` and
`testGpuSdk`, which go through the `tornado` launcher (`-PtornadoFlags="--printKernel"`). The
SDK's `tc emit --target opencl --cp build/kernels:<tornado-api.jar> GenKernel_xxx gpu` shows what
TornadoVM makes of a dumped kernel.

## License

[Apache License, Version 2.0](LICENSE). See also [NOTICE](NOTICE).
