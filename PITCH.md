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

# Xolve: the pitch

*For Apache projects that process data on the JVM. [EXAMPLES.md](EXAMPLES.md) shows each feature in a runnable example;
the design and measurements behind each claim are in [DESIGN.md](DESIGN.md); how to run everything
is in the [README](README.md).*

## The pitch

**Xolve is a shared execution layer for the ASF's JVM data projects. It is to the JVM roughly
what Velox is to C++, without leaving the JVM.**

Spark, Flink, Beam, Wayang, the Calcite-based engines and many more each rebuild the same inner
layer: decoding Parquet, evaluating expressions over batches, filtering, projecting and
aggregating. Each project carries that work, and many of these hot paths still go a row at a
time. Velox's answer was to build it once in C++ and plug it in everywhere. Xolve does the same
in Groovy and Java on Arrow, with GPU offload through TornadoVM. Your project keeps its planner,
its API and its users; Xolve sits underneath and does the numeric work.

<picture>
  <source srcset="docs/img/xolve-overview.svg" media="(prefers-color-scheme: light)">
  <img src="docs/img/xolve-overview-dark.svg" alt="Xolve under Spark, Flink, Beam, Wayang, its own SQL front end, Groovy, Python and AI agents (through its MCP server, Spring AI, Embabel and Apache Burr), with models in the query">
</picture>

## Why not just use the projects directly?

Xolve doesn't replace any project; it sits under them. So the real question for each project
is: what's the alternative for its execution core?

**1. Keep your own evaluator.** That is what we measured against, on 4M rows on one laptop:

| Path | Without Xolve | With Xolve |
|---|---|---|
| Beam SQL | 4.5–28 s | 111 ms (Direct runner) |
| Wayang Java platform | 1,087 ms | 82 ms |
| Iceberg scan + query | 1,025 ms | 64 ms (16 ms with partition pruning) |
| Paimon scan + query | 374 ms | 59 ms (21 ms with partition pruning) |
| Parquet scan | | 6–8× faster (decodes pages straight into Arrow) |
| Into Python over Arrow Flight | | 3.6M rows in 77 ms |

The baselines are mostly the projects' generic paths, so this is room left on the table, not a
criticism of the projects.

**2. Adopt a native engine** (Velox through Gluten, or DataFusion through JNI). That's a fair
choice, but it brings costs:

- a C++ or Rust toolchain and a per-platform native build matrix;
- a JNI boundary, plus conversions between rows and columns;
- debugging across two languages;
- for Velox, governance outside the ASF.

Xolve is plain jars: you debug it in your IDE, profile it with the JVM's tools, and it runs
wherever the JVM runs. On the GPU, the kernels are generated Groovy compiled by TornadoVM, not
CUDA C++.

**3. Each project builds its own vectorized engine.** That repeats the duplication Velox exists
to end. A shared layer means a Parquet decoding improvement or a new GPU backend reaches every
project at once.

**Correctness is designed in, not assumed.** When Xolve can't run something exactly (a function of
a string, some null semantics, a type it doesn't support), it refuses and the host engine runs it instead.
It doesn't return an approximate answer. Every integration is tested against the host engine
running alone. That testing caught real bugs: buffer reuse breaking consumers that hold on to
earlier batches, and NaN and -0.0 ordering in DataFusion pushdown.

## Xolve in the AI stack

Databases such as Apache Doris now present themselves as the data layer for AI applications:
fresh data, hybrid search, LLM functions in SQL and MCP servers for agents. Xolve doesn't
compete with that. It isn't a database: it stores nothing and serves nothing. It is the
compute brick inside such stacks, the place where models meet data, inside the engines a team
already runs. It has three roles there.

<picture>
  <source srcset="docs/img/agent-loop-still.png" media="(prefers-color-scheme: light) and (prefers-reduced-motion: reduce)">
  <source srcset="docs/img/agent-loop-dark-still.png" media="(prefers-reduced-motion: reduce)">
  <source srcset="docs/img/agent-loop.gif" media="(prefers-color-scheme: light)">
  <img src="docs/img/agent-loop-dark.gif" width="800" alt="An agent loop beside Apache Doris, looped. Sixteen reviews fly from Xolve's reviews.parquet, embedded with Query.embed, into Doris's HNSW index. The question appears: is there a region where complaints about garden products stand out? The agent (qwen3:8b through jitLLM) searches Doris: the question's point lights its five nearest reviews, which fly back. It asks Xolve through the MCP server with INITCAP(category) = 'Garden', and Xolve refuses with the reason: INITCAP has no Xolve kernel equivalent. The agent rewrites the query, and Xolve's counts per region grow: 23 in region 3, then 7, 7, 6, 4, 4, 3 and 2. The answer types in: region 3, 23 garden complaints, the most, next 7, from SQL; reviews mention leaking hoses. Every model turn and tool call drops a square into the trace, which goes to Doris, and Doris totals it: 4 model turns, 1 search, 2 queries, 1 refused.">
</picture>

*Each system doing what it's for: Xolve embeds and computes exactly, Doris indexes and serves, a local model reasons and calls tools. The counts and the question are a real run's (§5zo); the refused query is added to show the loop, with the reason Xolve gives ([docs/img/agent-loop.js](docs/img/agent-loop.js)).*

**1. Inference inside analytics.** Models run in the query, next to the data, after the cheap
filters, on the CPU or the GPU. They aren't called per row over the network.
- **A model in the kernel.** A trained fraud-scoring network compiles into the same fused kernel
  as the filter, the features and the GROUP BY. The same model runs under the Groovy DSL, Xolve
  SQL, Spark and DataFusion, each checked against that engine alone. For 4M transactions on one
  laptop GPU it takes 85 ms, against 301 ms for Python with numpy and 1.7 s for calling the model
  per row in the JVM. Flink SQL with the model's step in Xolve is 2.4× faster than Flink alone,
  and Beam with `XolveRead` is 17–120× faster than Beam SQL alone, depending on the runner.
- **Analytics beside the model** show where it's wrong: in one region it expects 11,600 frauds,
  and the labels show 16,800.
- **Retrieval and judgment.** Vector search filters and scores every row in the fused kernel, and
  a language model judges only the best few, in-process through jitLLM: Mistral 7B on the laptop
  GPU takes 4.8 s for the demo query.
- **Classification.** The same models classify rows into a fixed list of labels, with a
  probability for each, and an answer outside the list is left empty rather than guessed.
- **In SQL.** `AI_FILTER` and `AI_CLASSIFY` put the same judgments in a query, after its ordinary
  conditions, so the model sees only the rows they keep. `COSINE_SIMILARITY(embedding,
  EMBED('...'))` searches by meaning, fused with the filters. An agent can write both through the
  MCP server too. Under Spark, Spark 4.3's own `vector_cosine_similarity` runs in the same kernels,
  with Spark's scores to the last bit.
- **Through the frameworks.** It sits behind Spring AI's `VectorStore` and LangChain4j's
  `EmbeddingStore`, giving the same results as their in-memory reference stores.

**2. Feeding the systems that serve AI.**
- **Built:**
  - Xolve scores in bulk and hands the results to Apache Pinot for user- and agent-facing serving;
  - it reads fresh data from Kafka (through Iceberg) and from Fluss's log tables;
  - it sits beside Doris behind one Kyuubi server;
  - embeddings computed where Xolve scans (`Query.embed`, on the GPU through jitLLM) and loaded into
    Doris's vector index.
- **The whole loop, on one laptop.** Xolve embeds customer reviews into Doris. A local agent
  (qwen3:8b through jitLLM) answers questions by searching Doris and asking Xolve for exact numbers
  through its MCP server, and its trace goes back to Doris for analysis. The serving system does
  what it's good at (indexes, concurrency, hybrid search), and Xolve does the heavy model and
  feature work over the lake.

**3. A tool agents can trust.** An agent asking for numbers needs them right, not plausible.
- **Exact or refused.** Xolve answers exactly as the host engine would, or refuses with the
  reason, which an agent can read and act on. It never approximates silently.
- **An MCP server.** Xolve's MCP server gives agents that discipline as tools: list the tables,
  explain a query, run SQL. An agent gets the plan, where each part of it runs and why, and the refusal reason as readily as the rows.
  Claude Code or any other MCP client launches it with one command.
- **Governed metrics (a spike),** through Apache Ossie (incubating), the semantic layer: ask for a metric by
  name, and Xolve answers it exactly, or declines. In Ossie's own wide table compliance suite, 58 of the
  61 cases pass, and 3 are declined because their data breaks the model's rules. The MCP server offers the metrics to agents, so they needn't work out "revenue" for themselves.

<picture>
  <source srcset="docs/img/metrics-still.png" media="(prefers-color-scheme: light) and (prefers-reduced-motion: reduce)">
  <source srcset="docs/img/metrics-dark-still.png" media="(prefers-reduced-motion: reduce)">
  <source srcset="docs/img/metrics.gif" media="(prefers-color-scheme: light)">
  <img src="docs/img/metrics-dark.gif" width="800" alt="The same question asked two ways, looped: which three regions had the most revenue from books? Two lanes, each an agent (qwen3:8b), what it sends, Xolve over the sales (28 dots in 7 categories, 4 of them books), and an answer. In the first lane the agent writes its own SQL, SELECT region, SUM(price * qty) AS revenue FROM sales GROUP BY region, with no WHERE: Xolve counts all 28 dots, and the answer for region 3 is $477.6M, exact for what was sent, but every category and with tax left in. In the second the agent looks in the model, where net_revenue, also called revenue, sales or turnover, is SUM(price * qty * (1 - tax)), and asks for that metric where category = 'books': Xolve counts only the 4 books, and the answer is $63.4M, exact for what was asked, books with revenue as defined.">
</picture>

*Xolve answered both exactly. One run of a small model (§5zzb), with 28 dots for 4M sales.*

**What Xolve leaves to others:**
- **Storage and serving:** full-text search, BM25, approximate nearest-neighbour indexes and
  high-concurrency point queries belong to Doris, Pinot and the vector stores.
- **Orchestration:** agent frameworks such as Spring AI, Embabel and Apache Burr run the loop; Xolve is their SQL tool,
  and its refusals say why, so an agent can write the query another way (DESIGN.md §5zzg).

Xolve is the engine they call for the work in the middle.

## What it means for each project (all built and tested in the prototype)

- **Beam:** `XolveRead` and a Beam SQL table provider. The same pipeline runs on the Direct,
  Flink and Spark runners.
- **Flink:** a planner rule hands supported steps of a query to Xolve.
- **Spark:** an optimizer rule that takes over broadcast hash joins, the sifting for an ORDER BY ... LIMIT, the nearest-by join of embeddings and Spark's partial aggregate
  (to Spark's bits, up to 2.1× faster on a GROUP BY, and 4× on TPC-H's q1 with its DECIMAL sums), and a backend for Gluten. Behind Apache
  Kyuubi, and with Apache Celeborn as Spark's shuffle, it needs only configuration; and Xolve's own
  SQL is a Kyuubi engine too, beside engines such as Apache Doris.
- **Wayang:** a Xolve platform that Wayang's cost-based optimizer can pick, including for
  `wayang-spatial`'s `SpatialFilterOperator`.
- **Sedona:** `ST_Contains`, `ST_Intersects`, `ST_DWithin` and the other OGC predicates over points
  and constant polygons run in Xolve's kernels with JTS's answers, and Parquet row groups outside
  the shape's bounding box are skipped. Other geometry stays with Sedona, with the reason.
- **Calcite:** a front end where Calcite does parsing and typing and Xolve executes.
- **Iceberg:** Xolve executes over Iceberg tables, with partition pruning, time travel, schema
  evolution (columns found by field id) and deleted rows left out (deletion vectors, position deletes, and the
  equality deletes of Flink's upserts).
  Tables can come from a catalog, Apache Polaris or any with Iceberg's REST API: it says who may read what, and each
  table is read with the short-lived keys it gives for that table alone. A query's rows go back as a new snapshot,
  partitioned as the table is, by days and buckets too.
- **Kafka, through Iceberg:** Iceberg's Kafka Connect sink commits a topic's Avro records to a table,
  and Xolve queries each snapshot as it lands, with no Xolve code on the Kafka side.
- **Paimon:** the same over Paimon tables: append tables, and primary-key tables once compacted,
  with deletion vectors, or through their read-optimized view.
- **Fluss:** log tables read as Fluss's own Arrow batches, with no row decoded between Fluss and
  Xolve's kernels.
- **Ignite (a spike):** GROUP BYs run by Xolve on the nodes that hold a cache's partitions, and k-means
  by jitNN the same way, where Ignite's own machine learning library used to be.
- **Calcite, with more than one engine under it:** Xolve SQL can offer a GROUP BY to another JVM engine, jitSQL,
  which does the exact ones several times faster, with the same answers; Xolve does the rest.
- **Pinot:** Xolve does the heavy work behind Pinot's user- and agent-facing analytics: it scores
  transactions with a fraud model and writes hourly rows with DataSketches sketches, which Pinot
  merges at query time in milliseconds, with answers that match Xolve's own.
- **Druid:** the same story served by Druid, with a catalog between them: Xolve writes the hourly rows with HLL and KLL
  sketches into an Apache Polaris table, and Druid ingests that table through Polaris and merges the sketches at query
  time (17 ms by region, over 1M transactions' worth).
- **Arrow:** a pure-Java (FFM) Arrow C Data exporter, Flight into Python (pyarrow, pandas,
  Hamilton), and Arrow Flight SQL, so ADBC and other SQL tools can query Xolve.
- **Superset:** a dashboard over Xolve through Flight SQL, ADBC and a small SQLAlchemy dialect. Its
  charts are the fraud model's analytics, and each Superset query is one Xolve plan
  ([screenshot](docs/img/superset-fraud-dashboard.png)).
- **Airflow:** Xolve jobs as tasks through Airflow's Java SDK (Airflow 3.4).
- **DataFusion:** a peer, not a rival. DataFusion's SQL runs over Xolve tables, with filter
  pushdown.
- **Groovy:** a DSL that compiles to fused kernels, with expressions written as strings or as
  closures checked at compile time.

## Where it stands

- **It's a prototype:** single node. Kernels compute on numeric columns (and DATEs and TIMESTAMPs, as whole numbers).
  String predicates are tested on the host, once per distinct string, and combined in the kernel;
  the common functions of strings (`LOWER`, `SUBSTRING`, `REPLACE`, `||`, lengths) work the same way, and the rest are refused. Joins are
  broadcast hash joins only: a large table joined to a small one.
- **It doesn't win everywhere on CPU.** DataFusion alone is faster on plain scans (10 ms vs
  22–29 ms, with Xolve's scan split into parallel partitions). Through Gluten, Spark plus Xolve was slower
  than Spark alone (376 ms vs 257 ms) because rows cross back and forth.
- **The GPU wins only on arithmetic-heavy work, and depends on batch size.** On a query with heavy
  math, DataFusion over Xolve is about 2× faster than DataFusion alone, but only with 1M-row batches.
- **Precision:** on Metal the GPU computes in float, so sums differ from double results around the
  1e-6 relative level. With fp64 (Intel, NVIDIA), doubles run on the device, but SIN, EXP and the
  like differ in their last bits, so such queries stay on the CPU unless drift is allowed (a
  model's expressions are, by default).
- **One machine:** the timings come from one Apple laptop (Metal). Correctness has also been
  checked on an Intel GPU (OpenCL, fp64). We haven't measured CUDA or a cluster.

Across every integration, the same rule holds: **performance is decided by how many rows cross
between engines.** Xolve pays off when it runs a whole fused stage and hands back results,
and it pays least when it only scans.

## The ask

1. **Tell us where your execution core hurts.** We want a slow path in your project to wire Xolve
   under, and we'll measure it with you.
2. **Help define the operator contract:** Arrow in and out, refuse rather than approximate, and a
   cost model the host can query. The integration code should end up in your project, not ours.
3. **Bring contributors** for faster parallel scans, joins beyond broadcast hash joins, string functions
   in kernels and CUDA backends; and AI teams, to try Xolve as the compute brick beside their
   serving systems and agents.

*Velox showed that engines shouldn't each rebuild execution; Xolve offers that for the ASF's JVM
projects, in the language you already ship.*
