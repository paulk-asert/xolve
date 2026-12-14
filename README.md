# Xolve

A JVM-native, ASF-flavoured take on a composable execution engine, with AI inside the query: Arrow +
Parquet + Groovy + TornadoVM + jitLLM.
* **Pure JVM execution without C++/JNI overhead**: Via a single fused CPU or GPU kernel
* **In-kernel AI and vector inference**: Neural networks, vector similarity searches, and local LLM filters are compiled into the same execution kernel alongside standard analytics
* **Drop-in acceleration with strict guarantees**: Sitting beneath existing engines like Spark, Flink, Beam, and Iceberg, Xolve delivers up to 1.8×–2.1× speedups.

Keep your existing platforms, analytics tools, storage and APIs if you want: Xolve plugs in underneath, through each platform's own extension point. Or optionally use a Groovy API for Python-level simplicity but with improved compile-time type checking for your queries.

[EXAMPLES.md](EXAMPLES.md) is a tour of the features, one runnable example each;
[DESIGN.md](DESIGN.md) has the design and the measurements, [NOTES.md](NOTES.md) the history behind
it, and [PITCH.md](PITCH.md) says why Apache projects might care.

**Status:** Xolve is an experimental prototype, exploring a Velox-style shared execution layer for the JVM. It is not production hardened.

**Currently supported**: Apache Airflow, Arrow (including Flight SQL), Beam, Calcite, Celeborn, DataFusion, DataSketches, DolphinScheduler,
Doris, Flink, Fluss, Gluten, Groovy, Hamilton, Hop, Iceberg, Ignite, Kafka, Kyuubi, OpenDAL, ORC, Ossie, Paimon, Parquet, Pinot, Sedona, Spark,
Superset and Wayang; and LangChain4j, Spring AI, the Model Context Protocol (MCP), jitLLM, jitNN and TornadoVM.

<picture>
  <source srcset="docs/img/xolve-overview.svg" media="(prefers-color-scheme: light)">
  <img src="docs/img/xolve-overview-dark.svg" alt="Xolve under Spark, Flink, Beam, Wayang, its own SQL front end, Groovy, Python and AI agents (through its MCP server), with models in the query">
</picture>

The same Xolve brick sits under every stack, as Velox does under Presto, Spark (Gluten) and
PyTorch, and models run inside it: a trained fraud-scoring network compiles into the same fused
kernel as the analytics around it, under every engine (DESIGN.md §5o). Solid shapes are built and
tested in this repo; dashed ones are on the roadmap (a Groovy dataflow DAG,
agents on Burr, Embabel and Spring AI Agent, and Velox as a peer engine).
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
- **Your data, where it lives:** Parquet, ORC, Iceberg, Paimon, Fluss log tables (read as Fluss's own Arrow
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
| `xolve-jitllm/` | jitLLM in the query's own JVM: yes/no judgements (DESIGN.md §5za), embeddings (§5zo) and, untested, free text (`JitLlmModel`) |
| `xolve-flink/` | Xolve as a Flink `AcceleratorProvider` (needs the gpu-offload Flink fork, see DESIGN.md §5b) |
| `notebooks/` | Xolve in Jupyter on the groovy-jupyter Groovy kernel, saved with their outputs: `xolve-tour.ipynb` (CPU) and `xolve-tour-gpu.ipynb` (TornadoVM; `./gradlew :xolve-sql:notebookLibGpu` first), see DESIGN.md §5t |
| `xolve-flight/` (Flight SQL) | Arrow Flight SQL (`XolveFlightSqlServer`), a SQLAlchemy dialect over ADBC (`python/xolve-sqlalchemy`), and an Apache Superset dashboard over Xolve, see DESIGN.md §5s |
| `xolve-dolphinscheduler/` | Apache DolphinScheduler: the fraud-scoring workflow as Shell tasks, defined and run through its REST API, see DESIGN.md §5r |
| `xolve-orc/` | Apache ORC files through ORC's Java library, under the same queries as Parquet (fused kernels, partitions by stripe) and as Xolve SQL tables (`OrcTable`), see DESIGN.md §5q |
| `xolve-opendal/` | Apache OpenDAL as java.nio file systems: Parquet on S3, GCS, Azure (and OpenDAL's memory and fs services) wherever Xolve takes a Path, see DESIGN.md §5p |
| `xolve-datafusion/` | Apache DataFusion Java as a peer engine: DataFusion's SQL over Xolve tables (scans or whole Xolve queries), with filter pushdown and parallel partitions (by row group), see DESIGN.md §5n |
| `xolve-iceberg/` | Apache Iceberg 1.12 tables: Iceberg plans and prunes the files, Xolve scans them, less the rows deleted by position; SQL over Iceberg tables, see DESIGN.md §5m |
| `xolve-paimon/` | Apache Paimon 2.1 tables: Paimon plans and prunes the splits, Xolve scans those that need no merge, deletion vectors applied; SQL over Paimon tables, see DESIGN.md §5zc |
| `xolve-kyuubi/` | Xolve as an Apache Kyuubi JDBC engine (a dialect over its Arrow Flight SQL service), demonstrated beside Apache Doris behind one Kyuubi server, see DESIGN.md §5zh |
| `xolve-fluss/` | Apache Fluss 1.0 log tables, read as Fluss's own Arrow batches (a bounded snapshot), tested on Fluss's in-process cluster, see DESIGN.md §5zi |
| `xolve-ignite/` | Apache Ignite 2 caches (a spike): GROUP BYs run by Xolve on the nodes that hold the partitions, and merged; with `xolve-jitnn`, k-means the same way, see DESIGN.md §5zza |
| `xolve-pinot/` | Apache Pinot as the serving layer: Xolve scores and aggregates, writing hourly rows with KLL and CPC sketches Pinot merges at query time, see DESIGN.md §5zf |
| `xolve-gluten/` | Xolve as an Apache Gluten 1.8 backend (Spark 4.2): a plain Gluten `Backend`, no Substrait or JNI; Gluten's release downloaded and verified by the build, see DESIGN.md §5k |
| `xolve-flight/` | Xolve as an Arrow Flight service (SQL in, Arrow out); a Python client, an Apache Hamilton dataflow and a pyarrow check in `python/`, see DESIGN.md §5j |
| `xolve-beam/` | Xolve under Apache Beam: `XolveRead` (whole query per file, partial aggregates merged by Beam) and Beam SQL tables with filter push-down, see DESIGN.md §5i |
| `xolve-sql/` | SQL for Xolve: Apache Calcite parses and plans, Xolve runs the plan (checked against Calcite's own execution), `AI_FILTER` and `AI_CLASSIFY` as semantic steps, vector search (`COSINE_SIMILARITY`, `EMBED`), exact DECIMAL columns, timestamps with and without a time zone, and `EXPLAIN` with where each part runs and why, see DESIGN.md §5h, §5zm, §5zr, §5zt |
| `xolve-wayang/` | Xolve as an Apache Wayang platform: Wayang places operators by cost, Xolve fuses its stages, see DESIGN.md §5g |
| `xolve-spring-ai/` | Xolve as a Spring AI `VectorStore` (filtered similarity search over Parquet in one kernel, CPU or GPU) and Spring AI chat models behind semantic filters, see DESIGN.md §5z, §5za |
| `xolve-langchain4j/` | Xolve as a LangChain4j `EmbeddingStore`, and LangChain4j's chat and decision models behind semantic filters, see DESIGN.md §5z, §5za |
| `xolve-groovy/` | Xolve expressions as Groovy closures, `filter { price > 20 && qty != null }`: a global AST transform keeps their source, see DESIGN.md §5zb; and GINQ over a Xolve result, §5zk |
| `xolve-mcp/` | Xolve as a Model Context Protocol server: `list_tables`, `explain` and `query` as read-only tools for agents, and an Ossie model's metrics by name, refusals as tool errors with the reason, see DESIGN.md §5zn, §5zzb |
| `xolve-ossie/` | Apache Ossie (incubating) semantic models (a spike): dimensions and metrics asked for by name, checked with Ossie's own compliance suite, see DESIGN.md §5zzb |
| `xolve-agent/` | An agent loop beside Apache Doris: Xolve embeds reviews (jitLLM, GPU) into Doris's vector index; a local model answers with Doris's search and Xolve's MCP tools; its trace goes to Doris, see DESIGN.md §5zo |
| `xolve-kafka/` | Apache Kafka, through Iceberg: Avro records in a topic, Apache Iceberg's Kafka Connect sink writing a table, Xolve querying it, see DESIGN.md §5zl |
| `xolve-ginq/` | GINQ's SQL backend (GEP-26, a Groovy 7 preview) over Xolve's Flight SQL service and Apache Doris; only built when the Groovy 7 snapshot is in `~/.m2`, see DESIGN.md §5zk |
| `xolve-airflow/` | the demo query as an Airflow 3.4 Dag (Java SDK, declared in Groovy), see its README |
| `xolve-hop/` | Apache Hop (a spike): a Xolve query as a transform of a Hop pipeline, against Hop's own transforms, see DESIGN.md §5zs |
| `xolve-spark/` | Xolve under Spark SQL: a `ColumnarRule` extension (Scala glue, Groovy translator and runtime) with partial aggregates inside Xolve's node, Spark's vector functions in Spark's arithmetic, a head start on `ORDER BY ... LIMIT`, Spark 4.3's nearest-by join, exact DECIMAL sums, dates and times by the session's clock, the same behind Apache Kyuubi and with Apache Celeborn's shuffle, see DESIGN.md §5e, §5zg, §5zh, §5zj, §5zv, §5zw, §5zx, §5zy, §5zz |
| `xolve-jitnn/` | jitNN models inside queries: zero-copy tensors over Arrow columns, k-means demo (needs jitNN installed locally and JDK 25, see DESIGN.md §5c) |

## Running

JDK 21 (Gradle toolchain). TornadoVM 8.3.0 comes from Maven Central: no SDK needed. The driver
is `metal` on macOS and `opencl` elsewhere; override with `-PtornadoDriver=cuda|opencl|metal`.

```
./gradlew test                         # unit tests + randomized kernel checks (CPU)
./gradlew publishToMavenLocal          # Xolve's modules in ~/.m2, as io.github.paulk-asert:xolve, :xolve-sql, ...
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
| `-Dxolve.identities=false` | keep `x * 1`, `x + 0`... (the simplifier drops them by default) |
| `-Dxolve.memory=2g` | each query's memory budget (default: half the machine's memory); `Query.memory(...)` per query |
| `-Dxolve.join.maxBuildRows=N` | the largest join build side to broadcast (default 16M rows) |
| `-Dxolve.fuse=false` | plan FilterProject + HashAggregate instead of the fused pipeline |
| `-Dxolve.rowsPerItem=N` | rows per work item in fused kernels (default: by backend and batch size) |
| `-Dxolve.scan.decoder=columnreader` | decode Parquet with parquet-column's ColumnReader instead of the page decoder |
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
./gradlew :xolve-beam:beamDemo -Pargs="rows=1000000 files=4 runner=spark"   # ... and on Beam's Spark runner (Spark 4.0, local[4])
./gradlew :xolve-sql:sqlDemo -Pargs="backend=cpu"   # SQL through Calcite and Xolve: plans, results, profiles
./gradlew :xolve-wayang:sqlOnWayang                    # SQL -> Wayang plan (lambdas + SQL text): Java only vs Java + Xolve
./gradlew :xolve-wayang:wayangDemo -Pargs="rows=4000000"   # one Wayang plan: Java only vs Java + Xolve, placement and results
```

Apache DataFusion Java as a peer engine:

```
./gradlew :xolve-datafusion:datafusionDemo -Pargs="rows=1000000 files=4"   # DataFusion alone vs DataFusion over Xolve tables (partitions=1 to compare)
./gradlew :xolve-datafusion:datafusionDemo -Pargs="backend=gpu weight=4 batch=1048576 only=arithmetic"   # where Xolve on the GPU helps
./gradlew :xolve-datafusion:datafusionDemo -Pargs="rows=4000000 files=1 rowGroupMB=8"   # one file, partitioned by row group
./gradlew startupLib                   # jars for a JDK 25 AOT cache; with -Dxolve.kernelCache=dir, a one-query process ~63% faster (DESIGN.md §5zd)
```

Storage: Apache Iceberg, Apache Paimon, Apache Fluss, Apache Ignite, object stores through Apache OpenDAL (Apache ORC: `./gradlew :xolve-orc:test`):

```
./gradlew :xolve-opendal:test -Dxolve.s3.endpoint=http://127.0.0.1:9000   # Xolve over S3 (a local S3 server in Docker, see DESIGN.md §5p)
./gradlew :xolve-iceberg:icebergDemo -Pargs="rows=2000000"   # SQL over an Iceberg table, pruned, against Iceberg's own reader
./gradlew :xolve-paimon:paimonDemo -Pargs="rows=2000000"     # the same over a Paimon table, against Paimon's own reader
./gradlew :xolve-fluss:flussDemo                              # a Fluss log table (in-process cluster): Xolve over its Arrow batches, against its row scanner
./gradlew :xolve-ossie:test                                   # Ossie's wide table compliance suite, all 53 cases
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

jitNN models inside a query (once jitNN is in `~/.m2`, see DESIGN.md §5c):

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
