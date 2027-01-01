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

# Xolve: notes

*How the design got here: prior art, alternatives not taken, options tried and removed, quirks
met in dependencies, and the changes Xolve would ask of other projects. [DESIGN.md](DESIGN.md) says
how Xolve works now; these notes are the history behind it, kept for whoever changes it next.
Each entry links to the DESIGN section it belongs to.*

## Prior art

### beestream-ai/flink-jitsql

[flink-jitsql](https://github.com/beestream-ai/flink-jitsql) (Beestream, Apache-2.0, about 38K
lines of Java, research code) offloads ordinary Flink SQL to an NVIDIA GPU through TornadoVM. A
Flink fork (`beestream-ai/flink`, branch `gpu-offload`, not in any release; a FLIP would be needed)
adds an accelerator SPI: the planner lowers subtrees to a device-neutral **accelerator IR**
(`AccelProject`, `AccelFilter`, `AccelAggregate`, `AccelJoin`, `AccelSort`, `AccelCall`...) and a
`ServiceLoader`-discovered `AcceleratorProvider` accepts or refuses each subtree with a cost and a
reason.

The two projects made the same core bets independently: TornadoVM, kernels generated per query and
compiled at runtime, a filter that writes a mask instead of compacting, a cost floor before
offloading (about 96 weighted ops per row on an RTX 4070 there, 40 here on an M4 Pro with unified
memory), and serving kernel bytecode to TornadoVM through the class loader (they write a temp
directory; Xolve serves the bytes from memory). Both hit the same Amdahl wall: the source is about
89% of their offloaded job and about 85% of Xolve's demo query.

*The comparison is as things stood when Xolve began; Xolve's column has grown since (joins,
spatial, vectors: see DESIGN.md).*

| | flink-jitsql | Xolve |
|---|---|---|
| Shape | Flink planner plugin: no query API at all | engine-neutral library (Velox-like) |
| Interchange | Flink `RowData` → staged TornadoVM arrays (a gather) | Arrow buffers that *are* TornadoVM arrays |
| Devices | NVIDIA (CUDA kernels + cuDF via `tornado-cudf`) | any TornadoVM backend; Metal tested |
| Precision | evaluates in double | float (Apple GPUs have no fp64) |
| Nulls | refused (inputs must be NOT NULL) | full SQL three-valued logic |
| Operators | Calc, GROUP BY, joins, sorts, over-aggregates; device-resident Parquet regions | Calc, CPU hash aggregate |
| Failure policy | refuse while planning; a failure at run time fails the task | run-time fallback to the CPU per operator |

**What Xolve took from it, or should**

1. *Drift-sensitive predicates.* Device transcendentals differ from `java.lang.Math` (they
   measured 36.9% of scores different, up to 23 ulp), and in a *filter* that changes which rows a
   query returns. flink-jitsql refuses to offload filters that use `exp`, `ln`, `pow`, the trig
   functions or `tanh`, and allows small differences in projections. Xolve's translators do the
   same today (DESIGN.md §4); its own placement should, per device (roadmap item 6).
2. *Strict arithmetic by default.* They need `tornado.enable.fma=false` plus the `repro` NVRTC
   profile on CUDA. Xolve uses `withStrictFloatingPoint()` per plan.
3. *Decide while planning, with reasons.* An `EXPLAIN` that says per subtree why it stayed on the
   CPU, and metrics for decisions made on the machine.
4. *Library operators where kernels can't go.* cuDF for group by, sort and stream compaction, and
   fetching only the surviving prefix (in their measurement, 0.75 MiB → 0.075 MiB at 10%
   selectivity).

**What Xolve brings to it:** zero-copy Arrow input (no gather step for columnar sources), null
handling, a portable float path for Metal/OpenCL, and Groovy as the front end.

**How they would fit together:** Xolve as a second `AcceleratorProvider` for that SPI, since
built (DESIGN.md §5b). The
accelerator IR maps almost one-to-one onto Xolve's `Expr` (`AccelInputRef`→`Col`,
`AccelLiteral`→`Lit`, `AccelCall`→`Arith`/`Cmp`/`Logic`/`Call`), so a small translator would put
Xolve under Flink SQL with no planner work. For the ASF, the shared, vendor-neutral piece is the
**accelerator SPI and IR in Flink itself (the FLIP)**. Providers such as flink-jitsql and Xolve
compete on top of it, the way Velox and DataFusion both sit under Spark. A Spark counterpart would
use the same IR shape behind a Gluten-style `ColumnarRule`.

### Elsewhere

* *[§3](DESIGN.md#3-key-design-decisions).* Arrow buffers that *are* TornadoVM arrays remove the
  copy loop that cost about 1.6 s per iteration in the Groovy + Flink + TornadoVM K-means post.
* *[§5c](DESIGN.md#5c-built-jitnn-models-inside-queries-xolve-jitnn): what jitNN offers beyond models:*
  * its engine records operations lazily, rewrites them (fusion, buffer reuse), compiles a whole step
    into one TornadoVM task graph cached by structure, and replays it with data kept on the device.
    That is the design Xolve's executor should grow into: fuse a whole pipeline, not one operator;
  * its Vector API CPU backend is prior art for the open question of Xolve's CPU performance.

### GPU compaction in Apache Paimon (TornadoVM and cuDF)

[apache/paimon#11211](https://github.com/apache/paimon/pull/11211) (open; packaged out of tree as
[jitPaimon](https://github.com/beestream-ai/jitPaimon), from the flink-jitsql authors) adds an
optional `paimon-gpu` module for primary-key compaction. Paimon still selects, schedules and
commits; per batch, cuDF reads the Parquet files and sorts by key and `_SEQUENCE_NUMBER`, a
TornadoVM kernel keeps the last row per key (dropping retractions where the level drops deletes),
and cuDF gathers and writes the survivors. Anything outside its scope, a device failure or a failed
result check goes back to Paimon's rewriter, and the tests require the same rows and file metadata
as Paimon's own. A full compaction of 93.3M records into 49.4M rows: 3.78 s with one GPU writer on
an RTX 4090, against 6.58 s for Paimon's fastest CPU setup (16 writers) and 45.81 s for one. Its
fixes to TornadoVM's cuDF tasks (an `INT(8)` column, files from both parquet-mr and libcudf) are in
TornadoVM 8.2.0. The same stance as Xolve's: optional, refuse or fall back rather than be wrong,
checked against the host engine. DESIGN.md roadmap items 9 and 12 take it up.

### Iceberg v4 column updates

The [proposal](https://github.com/apache/iceberg/issues/15146) (open; design doc linked there) and
Lisa N. Cao's [walk-through](https://blog.dataengineerthings.org/apache-iceberg-v4-column-updates-are-about-to-change-feature-engineering-9551b3acd62c)
of the v4 draft: a column file holds one or more whole fields for every row of a base file and is
listed on the base file's manifest entry. A one-column backfill of a 300.9 MB, 200-column file
writes about 1.6 MB instead of 301.1 MB. Readers substitute the column file's array for the base
file's ("reference substitution"), slice batches where row groups differ, and apply the deletion
vector after stitching. The every-row layout, rather than sparse changed-rows files, was chosen
because contiguous Arrow arrays (arrow-rs, PyArrow, arrow-go) can't redirect per row, which is
Xolve's case too. It is a write-side saving; reads cost a little more until compaction. DESIGN.md
roadmap item 11 has what Xolve would need.

## Alternatives not taken

* *[§5g](DESIGN.md#5g-built-xolve-as-an-apache-wayang-platform-xolve-wayang).* Wayang's SQL API
  doesn't help Xolve read expressions. In 1.2.0, its generated functions (`FilterPredicateImpl`,
  `ProjectMapFuncImpl`) turn each Calcite `RexNode` into Wayang's own call tree when they're built.
  The tree's classes are package-private, each call keeps its operation as a lambda chosen from the
  `SqlKind` (so even the operator is gone), literals are widened to `Double`, and aggregates keep
  only their `SqlKind`s. The API doesn't set `withSqlImplementation` either, and its table sources
  are Postgres, CSV or JDBC, with no Parquet. So no engine can read expressions back out of a plan
  the SQL API has made, which is why Xolve has its own Calcite front end (DESIGN.md §5h).
* *[§5t](DESIGN.md#5t-built-xolve-in-jupyter-notebooks-groovy-jupyter).* The notebooks' charts are
  SVG rather than Vega-Lite, which the kernel also supports: Vega-Lite would be interactive in
  JupyterLab, but a front end without a Vega-Lite renderer, such as GitHub's, shows only a
  placeholder.
* *[§5zb](DESIGN.md#5zb-built-expressions-as-groovy-closures-xolve-groovy).* Why not a macro:
  Groovy's macro methods match a call by name and argument shape only: types aren't known that
  early, so a `filter` macro would rewrite every `stream.filter { ... }`, and a macro that declines
  has nothing to decide with. A global transform that leaves other closures unchanged has no such
  problem.

**Other routes into engines.**

* **Flink without the fork.** An `AbstractStreamOperator` + `BoundedOneInput` (the FLINK-41296
  workaround from the K-means post) fills a `DeviceBatch` in `processElement`, so records never
  become `List<float[]>`, and runs the operator chain in `endInput`. DESIGN.md §5b uses the fork's
  accelerator SPI instead.
* **Substrait,** which Velox also consumes, would make the plan format engine-neutral (DESIGN.md roadmap item
  18); Calcite's `RexNode` → IR is built (DESIGN.md §5h).

## Tried and removed

* *[§5d](DESIGN.md#5d-built-pipeline-fusion-filter--projection--group-by-in-one-task-graph).*
  Folding the partials on the host instead of with a reduce kernel was slower in every configuration
  tried, so the option was removed.
* *[§5g](DESIGN.md#5g-built-xolve-as-an-apache-wayang-platform-xolve-wayang).* With the Wayang
  conversion first written through per-row maps, and costed too cheap, Wayang put the source on
  Xolve and the job ran 4.3× slower than Java alone (4.7 s). Measuring the real cost and fixing the
  conversion made the same decision right (515 ms).
* *[§5za](DESIGN.md#5za-built-semantic-filters-a-models-yesno-per-row).* jitLLM on the CPU (through
  the Vector API): Mistral 7B had used 90 CPU-minutes on the judge demo without finishing, so it was
  stopped; the demo runs with `-Duse.tornadovm=true`.

## Dependency pitfalls

* *[§5d](DESIGN.md#5d-built-pipeline-fusion-filter--projection--group-by-in-one-task-graph): Groovy in TornadoVM kernels* (none of these show up on the CPU; all are fatal to TornadoVM's compiler):
  * `int % int` and `int / int` compile to Groovy's `NumberMath` (boxing, `instanceof`), not to
    `irem`/`idiv`. The reduce kernel takes its aggregate index from a 2D grid instead.
  * `KernelContext.globalIdx` is a boxed `Integer`, so `ctx.globalIdx * 5` boxes. Assign it to an
    `int` first.
  * A bare `{ ... }` on the line after a method call is parsed as a closure argument to that call.
* *[§5p](DESIGN.md#5p-built-apache-opendal-for-object-stores-xolve-opendal).* MinIO no longer
  publishes community images, so the S3 test server is SeaweedFS.
* *[§5t](DESIGN.md#5t-built-xolve-in-jupyter-notebooks-groovy-jupyter).* TornadoVM's
  `getDeviceName()` is an id (`metal-0-0`); `getPhysicalDevice().getDeviceName()` is the hardware's
  name.

* *[§5zd](DESIGN.md#5zd-built-start-up-with-a-leyden-aot-cache-and-an-on-disk-kernel-cache): a slow
  native scan.* The first native image of the scan ran 19 times slower than the JVM: 2.5 µs per
  value written. Ruled out in turn, each with a measurement: the scan's threads (the pool had 11
  workers), TornadoVM's arrays (fast natively), parquet-java's reading (faster natively), Arrow's
  bounds checks (`ARROW_ENABLE_UNSAFE_MEMORY_ACCESS`, read at run time: Arrow's classes are
  initialised at run time, which GraalVM's class-initialisation report confirms), the
  `sun.misc.Unsafe` access mode (fixed at build time in an image, so only the build option
  counts), GraalVM's `Unsafe` itself (1 ms per 1M writes in a plain Java image) and Arrow itself (5
  to 7 ms in plain Java, even with Xolve's class path and metadata). Statically compiled Groovy
  writing the same values from a closure that captured variables took 5.1 s against 4 ms in a
  method: each captured read is `Reference.get()` then an `invokedynamic cast`. In the scan it was
  a cast per row in the null-handling loop. GraalVM CE has no profile-guided optimisation, but
  that wasn't the cause.

* *[§5zf](DESIGN.md#5zf-built-apache-pinot-as-the-serving-layer-xolve-pinot).* The JDK's HTTP client
  asks a plain-http server to upgrade to HTTP/2 (h2c); Pinot's controller (Grizzly) then times out
  reading the request body, so `PinotRest` speaks HTTP/1.1. A table dropped a moment ago can't be
  recreated until Pinot's clean-up finishes (HTTP 409, "external view still exists"), so
  `addTable` retries. Pinot's single-stage engine rejects `ORDER BY SUM(x)` when the select list
  names `SUM(x)` `x` too ("Unsupported function: sum"): order by the alias. Its multi-stage engine
  takes that, and the subqueries Superset's virtual datasets make.

* *[§5zg](DESIGN.md#5zg-built-sparks-partial-aggregate-inside-xolves-node): two hot-loop slips.*
  `0x9E3779B9` doesn't fit a signed int, so in Groovy it is a `long`, and `@CompileStatic` then
  refuses the int arithmetic (a named `int` constant fixes it). And
  `JAVA_LONG_UNALIGNED.withOrder(LITTLE_ENDIAN)` inside the per-row method made a new layout on
  each call, which the JIT can't treat as a constant. The string-keyed aggregate went from 190 ms
  to 450 ms; a `static final` layout brought it back to about 110 ms.
* *[§5zh](DESIGN.md#5zh-built-apache-kyuubi-in-front-of-spark-with-xolve): looking in the wrong
  place twice.* The first run said "Spark alone" for both queries, though they had run in Xolve:
  `EXPLAIN` under adaptive execution shows the plan before columnar rules run per stage. Reading
  the engine's log then found nothing, because Kyuubi numbers each new engine's log upwards and the
  demo read `.log.0`. And the `pkill` that should have stopped the engine matched nothing: the
  pattern expected the app name after the engine's class name, but spark-submit puts it before.
* *[§5zh](DESIGN.md#5zh-built-apache-kyuubi-in-front-of-spark-with-xolve): an engine that stopped
  itself.* Xolve behind Kyuubi's JDBC engine answered its first query and rejected the second
  ("query rejected"). It looked like a stale engine from the run before, so each run got fresh
  subdomains and a fresh embedded ZooKeeper; it still happened. The engine's log said why: the
  engine runs `SELECT 1` when it starts, Xolve's SQL refused a SELECT without FROM, and the engine
  stopped itself, finishing only the session already open. The fix was in Xolve (constant rows),
  since every JDBC pool sends that query too.
* *[§5zi](DESIGN.md#5zi-built-apache-fluss-log-tables-xolve-fluss): a slow first number, a silent
  failure and a stall.* The first demo run had Xolve at 2,173 ms against 624 ms for a row loop: the
  writer had sent 100,000 batches of about 9 rows, and each became a Xolve batch. Gathering them
  into 64K-row batches was the fix in the reader, which a low-latency stream needs anyway. Then the
  demo exited with status 1 and printed nothing: the in-process cluster swallows `System.err`, where
  an uncaught exception goes, so the demo now prints failures to stdout. The exception was the
  reader's own: a bucket's end was detected only from Fluss's reported progress in a poll that
  also carried that bucket's records, which a poll doesn't always do; the reader now also counts
  what its batches cover. That left a stall in Fluss itself (§5zi), seen with its own row scanner
  too, with large writer batches.

* *[§5zk](DESIGN.md#5zk-built-ginq-over-xolve-results-and-ginqs-sql-backend-over-xolve): Arrow's Flight SQL JDBC driver*
  shades its own Arrow, with only Netty's allocator. In a JVM that also has Xolve's unshaded Arrow
  (and so `-Darrow.allocation.manager.type=Unsafe`), the driver looks for an unsafe allocator it
  doesn't have: set the type to `Netty` there. On its own it needs `--add-opens java.base/java.nio`.
* *§5zk: Gradle and a server the demo starts.* A failed `JavaExec` skips its `doLast`, so a server
  started in `doFirst` and stopped in `doLast` is left running. The demo starts and stops it itself.

* *[§5s](DESIGN.md#5s-built-arrow-flight-sql-and-an-apache-superset-dashboard-over-xolve): Arrow's Flight SQL JDBC driver*
  (20.0.0) has two faults with times that have no time zone. `setTimestamp` writes milliseconds into the parameter whatever unit the
  server asked for, so a server that asks for microseconds gets a time in January 1970: Xolve asks for milliseconds.
  And `getTimestamp(n)` shifts the value by the JVM's time zone; `getObject(n, LocalDateTime)` and `getString(n)` don't. Not
  reported from here, and not checked against its open issues.
* *[§5zl](DESIGN.md#5zl-built-apache-kafka-through-iceberg): Iceberg's Kafka Connect sink* is built against
  Kafka 3.9 (Iceberg 1.12). It runs on Connect 4.3.2, and doesn't on 4.4 (see Waiting on other projects). Running Connect in a JVM of its own keeps its classpath apart from
  Xolve's. From 4.0 on, Connect brings no SLF4J provider, so without one it logs nothing. The sink's control producer is
  transactional, so a one-node broker needs a transaction state log with a replication factor of 1.
* *§5zl: Groovy's `Path.text`* comes from the `groovy-nio` module, which a module that only has
  `groovy` lacks: there it's a MissingPropertyException at run time. `path.toFile().text` works anywhere.

* *[§5zm](DESIGN.md#5zm-built-string-predicates-and-date-columns): Arrow's `DateDayVector.getObject`*
  returns an `Integer` (the day count), not a date, so each place that reads rows (Xolve's results,
  XolveSql's rows) turns it into a `LocalDate` itself. Calcite's DATE literal gives the same day count
  from `getValueAs(Integer)`, and its own engine keeps DATE values as `Integer`s inside, so a table
  Calcite scans hands it the count, not a date.

* *[§5zn](DESIGN.md#5zn-built-xolve-as-an-mcp-server-for-agents-xolve-mcp): an `Error` in an MCP tool handler.* The MCP Java SDK
  sends nothing back when a sync tool handler throws an `Error` (an `UnsupportedClassVersionError` from
  launching on a newer JDK than TornadoVM's preview-feature jar allows), so the client just waits for its
  timeout. Catch `Throwable` in handlers, and pin the launcher's JDK.

* *[§5zo](DESIGN.md#5zo-built-an-agent-loop-beside-apache-doris-xolve-agent): jitLLM on the GPU* needs `-Duse.tornadovm=true` (and
  `-Dtornado.device.memory`). Without it an 8B model runs on the CPU, minutes per answer. An operator must not
  close a model it was handed: the caller may use it again (to embed the agent's queries).
* *§5zo: a small agent model* counted its search results when asked for numbers, and once invented a table.
  The prompt says numbers come from SQL, the search tool says it returns a sample, and the schema goes
  in the prompt.
* *[§5zp](DESIGN.md#5zp-measured-spark-43s-small-data-work-project-feather-with-xolve): Spark's `ArrowColumnVector`*
  reads through Arrow's getters, which throw on a NULL ("Value at index is null"), where Spark's on-heap
  vectors return 0. Bulk reads such as `getFloats` hit that; copy the Arrow buffers instead.

* *[§5zq](DESIGN.md#5zq-built-a-table-cache-for-repeated-queries): Arrow's `VarCharVector`* fills a NULL's offsets only when a
  later row is set (or the value count is), so reading offsets straight from the buffer for a range that
  ends in NULLs finds stale values. Take the byte span from the first to the last non-NULL row.
* *[§5zr](DESIGN.md#5zr-built-ai_filter-and-ai_classify-in-sql-with-parallel-model-calls): Calcite and functions it can't run.*
  A deterministic function whose operands are all constants is folded by `FILTER_REDUCE_EXPRESSIONS`,
  which calls its implementation: `AI_FILTER` and `AI_CLASSIFY` have none, so they say they are
  nondeterministic. A local Ollama on one GPU gains little from parallel calls (28.9 s to 24.0 s for
  four batches): `parallel` pays off against remote services. It is opt-in (default 1), because a
  `ChatModel` of the user's own may not be thread-safe.
* *[§5zs](DESIGN.md#5zs-spike-a-xolve-query-as-an-apache-hop-transform-xolve-hop): Apache Hop.* Its jars
  declare their libraries `provided` (`hop-engine` brings no `hop-core`); plugins are found through
  a Jandex index in the jar, which a Gradle build has to write; `BaseTransform`'s `log` field isn't
  reachable from Groovy.
* *§5zs: macOS on exFAT and network volumes* writes AppleDouble files (`._part-00000.parquet`)
  beside every file. A table directory's listing must skip names starting with `.` or `_`.
* *[§5zt](DESIGN.md#5zt-built-vector-search-in-xolve-sql): Calcite checks a function's operand
  types before it infers a parameter's,* so a strict ARRAY check rejects `COSINE_SIMILARITY(emb, ?)`:
  accept any types and check in the translation. It also simplifies `emb = emb` into a NULL test
  before Xolve sees it.
* *§5zt: a batch sized for 64K rows* is 268 MB for a 1,024-float vector column. Size it by the rows
  to be read; and size work items by rounding up, not down.
* *§5zu: an IVF index's fixed cost per query* (planning, opening files, starting a kernel: 12 to 16
  ms) outweighs the rows it reads below about 32 lists. HNSW, or keeping a query's plan and files
  warm, is the next lever, not a smaller nprobe.
* *[§5zv](DESIGN.md#5zv-built-sparks-vector-functions-under-the-spark-rule): Spark 4.3's vector functions*
  sum in double, eight products at a time, and round to float; a float kernel differs in the last
  bits, and by more where a dot product cancels (1.6e-4 on a result of -7.46 whose terms were about
  10^4). A float times a float is exact in double, so a device that fuses multiply-adds still gets
  Spark's cosine and inner product; L2's squares are rounded, so it can't be promised there. They are
  `RuntimeReplaceable`, so the physical plan holds a `StaticInvoke` of `VectorFunctionImplUtils`, and
  Spark infers `isnotnull` on the array column beside them. Spark 4.2's versions summed in float:
  the same SQL gives different last bits across minor versions, so Xolve checks Spark's own
  functions against its port before taking them.
* *[§5zw](DESIGN.md#5zw-built-sparks-order-by--limit-k-over-xolve): Spark's TakeOrderedAndProject* copies
  every input row before comparing it, so what reaches it matters more than how fast it was computed.
  It also evaluates a sort expression that isn't selected itself, with no Project in the plan: a rule
  that matches only Project and Filter never sees it.
* *§5zw: a test of a tie needs the winner to come last.* Two versions of the test for -0.0 passed with
  the bug in place: the zeros weren't at the cut-off, and then the winning rows came before the bar
  had risen. Breaking the code on purpose showed both.
* *[§5zx](DESIGN.md#5zx-built-spark-43s-nearest-by-join): Spark's nearest-by join* carries both vectors through every
  pair and sorts the pairs: its cost is moving data, not scoring it. It also estimates a filtered table
  by its files, so a few queries picked from a large table aren't broadcast.
* *§5zx: giving up rows for memory must not give up their scores.* The first version started each query
  afresh after sending its rows on, so nearly every later row was kept, and Spark's final sort ran out
  of heap. A partial result can drop its rows as long as it keeps what later rows must beat.
* *§5zx: with one partition, Spark 4.3 merges the partial and final aggregate* into one (Complete), so a
  rule that looks for a partial aggregate doesn't see it. Other Xolve rules (§5zg) may miss it too.
* *[§5zy](DESIGN.md#5zy-built-tpc-h-under-the-spark-rule-and-the-types-it-asked-for): count refusals on a whole workload* before choosing what to build. Hand-picked
  demos hid that Xolve took part in 4 of TPC-H's 22 queries, and that one reason (a BIGINT key's NULL
  test) blocked most of them. Taking more then exposed the join, 3 to 6 times slower than Spark's: coverage
  without a timing beside it would have looked like progress.
* *§5zy: closures and boxing per row* were every one of the join's problems: `each` over a map, a
  closure as an `IntFunction`, `HashMap<Object, Integer>`, a string `==` in a per-row test. Under
  `@CompileStatic` they still cost a call through a method handle each.
* *§5zy: TornadoVM and long literals:* Groovy puts a `long` constant in a static field (`$const$0`),
  which the kernel compiler refuses (TC-E1003), and the query quietly falls back to the CPU. Check where a
  kernel ran, not only what it answered.
* *[§5zz](DESIGN.md#5zz-built-decimal-under-the-spark-rule): prove a batch can't overflow, rather than check each row.* A DECIMAL's type
  promises far less than its values deliver, and the largest value in a batch costs one pass to find. The
  same idea now serves whole-number arithmetic in Xolve SQL, by file statistics rather than by batch.
* *[§5zm](DESIGN.md#5zm-built-string-predicates-and-date-columns): a constant can change its meaning inside another's optimizer.* Calcite's literal of a moment is at UTC, its TIMESTAMP is
  whoever's, and a rule that joins two comparisons into one range keeps only one type for both. Settle what a constant means before handing it over.
* *[§5zzc](DESIGN.md#5zzc-built-dates-and-times-under-the-spark-rule): being able to take work isn't a reason to.* Dates and times gave Spark's answers long before they gave them faster, and the cost model, whose
  numbers come from larger batches, said to take them. Measure the default, not only the backend you hope for.
* *§5zzc: TornadoVM 8.3.0 on Metal isn't safe when one thread closes a plan while another runs one, even with no data in common (freed buffers are handed on):* a SIGSEGV in `objc_msgSend`, under `MetalObjects.waitForValue` ([TornadoVM #1428](https://github.com/beehive-lab/TornadoVM/issues/1428)). Mended in 8.3.1.
* *§5zm: a "GPU check" has to check that it was on the GPU.* A query with too many columns for one TornadoVM task runs on the CPU, gives the right answers, and proves nothing about the device.
* *[§5h](DESIGN.md#5h-built-sql-through-apache-calcite-xolve-sql): an optimizer may simplify a condition to one with another answer for NULL.* Calcite 1.41 and 1.42 can, inside an `IS NOT FALSE` or an `IS NOT TRUE`,
  also one they write themselves for a CASE. The wrong condition is in the plan, so every engine that takes its plan from Calcite gets it. Random conditions over a join found it, checked against three-valued
  logic in plain Groovy; comparing with Calcite's own answers wouldn't have. Turning one rule off wasn't enough, as `RelBuilder` simplifies too, in SQL's translation and inside other rules.
* *[§5h](DESIGN.md#5h-built-sql-through-apache-calcite-xolve-sql): a plan should ask the code that decides, not describe it.* `EXPLAIN` and the backend share one
  method for where a kernel runs, and a test compares what the plan said with what the profile then shows.
* *[§5zm](DESIGN.md#5zm-built-string-predicates-and-date-columns): a column type nobody handles should fail, not fall through.* Parquet keeps a short DECIMAL
  in an INT32, and a `switch` on the physical type alone took it for a whole number, so the DSL read 1.00 as 100. Ask for the logical type first.
* *§5zz: Spark's partial DECIMAL sum has state beyond its value:* `isEmpty` tells "no values" from "passed 38
  digits", both of which are NULL at the end in their own way, and an overflow stays even if the sum returns.
* *§5zz: a cost floor needs to know what the other engine is bad at.* `minCost` compares an expression with
  Spark's generated code in general, and DECIMAL sums are where that code is slow: Spark keeps them as objects
  past 18 digits. A grid of sums, rows kept and groups showed no case worth an extra condition.
* *[§5zm](DESIGN.md#5zm-built-string-predicates-and-date-columns): time a whole query against another engine, not only each part against itself.* Xolve SQL took 800 ms over TPC-H's q1,
  where [jitSQL](https://github.com/beestream-ai/jitSQL) took 28 on the same file. The guess was DECIMAL sums, and a profile said otherwise: the two string keys made three objects
  a row. The benchmark beside it had only whole-number keys, so it never showed.
* *[§5h](DESIGN.md#5h-built-sql-through-apache-calcite-xolve-sql): a warm benchmark can hide work done every time.* Each repeat of a SQL query compiled its kernels
  again, as a counter in their column names had moved on. Every run was equally slow, so nothing stood out. Count the compilations, not only the time.
* *§5h: a planner's estimate is only as good as its guess for a join.* Calcite's default for an equality is 15% of all pairs, whatever the keys.
* *§5zm: a cast inside a loop that several threads run is worse than slow.* `for (Layer l : layers)` casts each element, which Groovy does through a dynamic call site, and the
  threads queue for its cache: over half of a HAVING's time. An array of the type has no cast where its element is called (`layers[i].forget()`), but it has one
  where the element is handed on (`eval(exprs[i])`) or indexed again (`words[c][row]`), and so does each use of a variable a lambda or closure took from around it. So: an object for
  each element, with what it needs in fields, and one flat array for numbers. `javap -c | grep invokedynamic` shows them. That took a top ten of 1.5M groups from 750 to 240 ms.
* *§5zm: `Arrays.parallelSort` with a Comparator isn't stable, though documented to be* (nor is a parallel stream's `sorted`; JDK 17 to 27-ea). 300,000 records with 500 different
  keys had 44 out of order. A test with many equal keys found it; one with few would not have. Give each element its number if the order of equals matters.
* *[§5zzd](DESIGN.md#5zzd-built-exact-group-bys-by-jitsql-xolve-jitsql): two engines that agree on the sums need not agree on what is done with them.* Division by 0, where NULLs sort and how an average is rounded all
  differ between jitSQL and Xolve SQL. Handing over only the part that is exact, and keeping the rest, gave the same answers to the last bit.
* *§5zzd: run what has failed a second time.* jitSQL checked a join's keys on a query's first run only, so the second gave a wrong answer. A test that runs each query once wouldn't see it.
* *§5zzd: random queries against another engine test both.* They found two faults in Xolve SQL's joins that its own tests had not.
* *[§5za](DESIGN.md#5za-built-semantic-filters-a-models-yesno-per-row): write an adapter's test with the data a table has.* One blank review failed a whole query, as LangChain4j's decision
  models refuse blank text. The demos' twelve reviews had none.
* *§5zz: count rows, not refusals.* Aggregates above Spark's joins were the most common thing Xolve refused in
  TPC-H, and looked like the next thing to build. Spark's own row counts showed they hold almost no time.
  A profile that mixes runs with and without Xolve misleads as well: record one mode at a time.
* *§5zz: a plan node needs equality.* Spark reuses the shuffle of a repeated subquery by comparing canonical
  plans. A node holding an object without `equals`, or expressions inside an object Spark doesn't look into
  (their ids differ in each repeat), silently turns that off. Timing the aggregate alone showed a gain where
  the query lost: measure the query.
* *§5zv: staging isn't the cost of a vector query under Spark, reading is*: about 85 ms of task time
  against 13 ms staging and 20 ms in the kernel. A bulk copy and Xolve's own scan were both measured
  before building anything, and neither would have helped.
* *§5zv: Hadoop's output committer on exFAT* fails (`.__temporary does not exist`): the AppleDouble
  files again. Spark writes its benchmark data to the internal disk.
* *Flaky:* `XolveFlussTest` once failed in CI with `NotLeaderOrFollowerException`, from Fluss's
  embedded cluster still electing leaders, and once with "Leader not found". The tests now wait until every
  bucket of a new table answers.
* *Publishing (`gradle/publishing.gradle`).* Two things show up only when Xolve is used from a Maven
  repository. TornadoVM's API jar has a build per Java version, and a POM can't choose between them: the
  core leaves it out, so its users add `tornado-api` for their Java, while `xolve-sql` and most other modules
  bring the `jdk21` one, which Java 25 won't load. And Grape looks in its own cache before `~/.m2`, so a
  snapshot published again isn't seen until `~/.groovy/grapes/io.github.paulk-asert/xolve*` is deleted.
* *[§5zza](DESIGN.md#5zza-built-a-spike-apache-ignite-2-with-xolve-and-jitnn-on-its-nodes-xolve-ignite), Ignite.* Its former ML library hangs, rather than fails, when a node can't load a
  cached object's class: its retry loop swallows the exception. `withKeepBinary(true)` on the dataset builder
  avoids needing the class. Several nodes in one JVM share its statics, so anything a job keeps must be
  keyed by node.
* *Merging partial aggregates in Groovy:* `x ?: y` takes a sum of 0 for a missing one. Compare with null.
* *A static property read in a closure in a static method is slow*, even under `@CompileStatic`: from Groovy 5 it
  compiles to `Closure.getProperty` (in 4, and still in an instance method, to a direct call), about ten times
  slower in a loop. `ClassName.D`, a private field or a local avoids it. §5zza's reference k-means took over an
  hour that way; with a local and a plain loop the whole demo takes 4 minutes.
* *`./gradlew run` starts every module's `run`*, the MCP server's among them, which waits for its input for ever. The
  demo, and the sales files in `build/sales`, are `:runCpu` or `:runGpu`. And `clean` takes `build/`'s data and tools too.
* *Gradle says the directory "does not contain a Gradle build"* when `settings.gradle` is there: seen once, on a
  very busy machine, from a daemon with a stale view of the files. `--no-daemon --no-watch-fs` got past it.
* *INTEGER aggregates were wrong past 2^24 until December 2026.* The fused kernel folds in float, and nothing kept
  large INTEGERs out of it: `MAX(i)` gave 2,000,000,000 for 2,000,000,009. Xolve SQL then gave a SUM the column's
  type, so a total past 2^31 came out as 2,147,483,647. The existing tests compared with Calcite, but over small
  integers. Writing Ossie's tests (§5zzb) found both; see §5d for what is fused now.
* *[§4](DESIGN.md#4-platform-notes), FLOATs very near 0.* Random queries found in December 2026 that on an Apple GPU
  `f = 0` is true of 1e-40. It isn't TornadoVM's doing: the same comparison in a few lines of Metal gives the same, with fast-math
  on or off, and Metal's specification (8.1) allows it. Comparing the bits as whole numbers would have put
  comparisons right and not arithmetic; looking through each batch does both, and costs little, since the loop has no
  branches and so becomes SIMD (an early exit made it take twice as long).
* *Why Hegel for random queries.* It cuts a failing query down, which counts for more here than anything else: the first failure is
  often nested conditions over many rows. jqwik does too, but since 1.10 its authors ask that AI agents not use it;
  vavr-test and Zazr's zazr-test don't, and Zazr needs Java 25. Hegel is a beta with a native library (none for Intel
  Macs), so its version is pinned, and only the drawing of queries in `SparkRandomQueriesTest` depends on it.

* *[§5m](DESIGN.md#5m-built-apache-iceberg-tables-xolve-iceberg): who may read a table may not be allowed to list what is around it.* In Polaris a grant on a table
  doesn't let its holder list namespaces, and Calcite asks whether each part of a name is a namespace before it looks for a table.
  The stand-in catalog of the first tests allowed everything; a real one found it.
* *§5m: a catalog's keys are for one table.* Iceberg's credential prefixes are plain string prefixes, and Polaris gives one without a
  trailing slash, so the table's own location has to match it too.
* *§5m: Iceberg's scans leave out column statistics* unless asked to keep them (`includeColumnStats`), so a test of the
  bounds a writer gave has to ask.
* *§5m: Groovy's `or` for a `BitSet` isn't Java's.* Groovy's own `BitSet.or(BitSet)`, which is what `|` calls, returns a new
  set, and it wins over Java's method of that name, which changes the one it is called on. So `a.or(b)` as a statement does nothing; `a = a | b` says it.
* *§5m: an equality delete's key inside a struct* has to be given to Iceberg's `DeleteFilter` (1.12) with the column it is in: left to add
  the fields a projection lacks, it adds the inner one as if it were a column (a TODO there).
* *§5zzh: a Hardwood writer holds about 4 MB from the moment it is made* (1.1.0, 7 columns): buffers for its row group, by `rowGroupTargetRows` and
  `rowGroupBufferTargetBytes`, not by what has been written. Fine for a file or eight, not for one a partition of hundreds, so Iceberg's writes give it a
  writer's first files only. Buffers that grew with the rows would lift that; not asked for upstream.
* *§5zzh: what is on a class path decides who reads Parquet there.* A module whose tests have `xolve-hardwood` tests Hardwood's scan, not Xolve's, unless
  it sets `-Dxolve.parquet=xolve`; the core's and SQL's tests don't have it.
* *§5p: OpenDAL's Java binding starts threads that aren't daemons*, so a program that has used an object store
  doesn't end when its `main` does; the Druid demo calls `System.exit`.
* *§5zze: Druid's Iceberg extension can't read S3 as it comes.* It has Hadoop's S3A, which needs the AWS SDK's S3 client
  and transfer manager, and doesn't have them; they are copied from `druid-s3-extensions`. Its S3 client also wants a
  region when Druid starts, even when an ingestion spec gives one.
* *§5zzf: a closure's parameter names are kept only with Groovy's `parameters` option*, so a dataflow that goes by them
  needs it where the steps are compiled; without it they are `arg0`, `arg1`.
* *Groovy 6.0.1: a syntax error can be reported at another line.* A map key that is an expression needs parentheses, as
  ever (`[("x.$a".toString()): v]`), but without them 6.0.1 says "Missing ')'" at the first parameter of some other method,
  before or after it, where Groovy 3, 4 and 5 point at the ':'. In a 450-line test it took a search by halves. It is
  GROOVY-12875, mended for 6.0.2.
* *§5h: Calcite keeps a schema's tables.* Its root schema caches them unless made without, which would have kept a catalog's table at its first snapshot.
* *§5zzg: in Embabel 1.5.5, `withoutThinking()` turns thinking on for Ollama models.* It sets `Thinking.NONE`, which has
  no token budget, and the Ollama converter then leaves `think` out of the request, so qwen3 thinks by default, spends its
  tokens there and returns no content ("No content to map"). With no thinking option at all, the converter sends
  `think=false`. The agent sets none. A logging proxy in front of Ollama showed it.
* *§5zzg: an 8B model held to a JSON schema can repeat itself until Ollama stops it* ("token repeat limit reached", an
  HTTP 500). Ollama's plain JSON mode, with the fields described in the prompt, doesn't; Embabel puts its schema in the
  prompt too.
* *§5zzg: pyarrow raises a Flight `INVALID_ARGUMENT` as `ArrowInvalid`*, not a `FlightError`, so a Python client that
  catches Flight errors misses Xolve's refusals.
* *§5zzg: Spring Boot logs with Logback and won't start beside slf4j-simple*, so the Embabel source set doesn't take the
  build's `logging` provider.
* *§5zzg: an agent whose prompt is its trail must see its repeats.* At temperature 0 the same prompt gives the same step,
  so a repeated query that isn't written into the trail is asked for again and again, until Embabel's action budget ends
  the process with no result (a `NullPointerException` from Kotlin).

## What changed, and when

Answers that were wrong, and things that were refused or slow, with the day they were mended. [DESIGN.md](DESIGN.md) has only how they are now.

* **13 December 2026**
  * *§5n:* a distinct-count sketch over DataFusion's four partitions gave four times the count.
  * *§5zm:* `CAST(s AS VARCHAR(2))` ignored the length in Xolve SQL, so a filter on one could miss rows.
  * *§5zm:* `MIN` and `MAX` of a BIGINT went through a double, so one past 2^53 could be off by one.
* **14 December 2026**
  * *§5h:* the names of what a query computes counted on from one query to the next, so a query that was run again compiled its kernels again.
  * *§5zm:* the DSL read a short DECIMAL column as its units, without a word: 1.00 was 100. It refuses one now.
  * *§5zm:* an INTEGER cast to a SMALLINT stayed as it was, however large. One that doesn't fit is NULL now.
  * *§5zm:* GROUP BY with several keys, or a string, made an object for each row, and a BOOLEAN key failed.
* **15 December 2026**
  * *§5zm:* a GROUP BY's groups are found on several threads, and ORDER BY with a LIMIT holds only the rows it may need. The Beam table (§5zm) was measured before that.
  * *§5za:* one blank text made a decision model's whole query fail.
  * *§5u:* a condition on a joined string column was refused after a left join, and after some inner ones.
  * *§5h:* some conditions with a CASE gave the wrong answer for a NULL (Calcite's simplifier, below).
  * *§5zd:* a process kept every kernel it had compiled, about 30 KB each, and a test of thousands of random queries ran out of memory.

* **15 December 2026**, later
  * *§5m:* a table with S3 keys from its catalog refused an S3 file they weren't for, but would have read a file on
    another store, or the local disk, with what the machine itself can read.
  * *§5m:* Google Cloud Storage's and Azure's tokens from a catalog are used, as S3's were; before, such a table was refused.
  * *§5zze:* an unpartitioned Iceberg table that Xolve wrote on an object store had files under another name than its
    metadata gave (`data/x` for `data//x`): Xolve read them, Druid couldn't.
  * *§5h:* a scan looked its table up by the last part of its name. That was right while every table was registered by one name; with catalogs, a table could have stood in for another.
  * *§5zzg:* a column compared with a scalar subquery (`price > (SELECT AVG(price) ...)`) was refused as "a join without an
    equality condition", about a join nobody wrote; an agent sent the same query again and again. The reason now says to run
    the subquery on its own and put its value in.
  * *Build:* the core passed slf4j-simple on to everything that depended on it, Xolve's published POM included, so an
    application had two SLF4J providers and a warning, or, with Spring Boot, didn't start; the MCP server had slf4j-nop
    and slf4j-simple both, and Spark's, Beam's, Hop's and Wayang's tests had theirs too. A module's own runs and tests now get
    one provider through `logging`, without the ones those platforms bring, and nothing that depends on a module gets it.
* **16 December 2026**
  * *§5n:* a DataFusion table was Xolve's whatever it held, so a plain scan or a query with nothing for the GPU took DataFusion
    2 to 3.5 times as long as reading the files itself. DataFusion now gets those, the files and the query as a view.
  * *§5n:* the demo's heavy query no longer reached the GPU: its sines and cosines may drift there, which Xolve now allows
    only when asked. The demo's GPU command asks (`-Dxolve.allowDrift=true`).
* **24 December 2026**
  * *§3:* TornadoVM's arrays have no header since 8.3.1, so a column's buffer is Arrow's from its first byte, and `DeviceColumn.HEADER` is gone.
    jitLLM has to move with TornadoVM: 3.2.0 needs the header, 3.3.0 needs it gone.
  * *§5zzc:* a query no longer waits for the device to be empty before it leaves it (`DeviceGate.alone`): TornadoVM 8.3.1 mends the crash that was for.
  * *§5zzd:* a query that found no room on the GPU is given to jitSQL again, 10 seconds later: TornadoVM 8.3.1 mends the crash that a second run was.
  * *§5c:* jitNN is on Maven Central (0.3.0), so `xolve-jitnn` is always built, and tested in CI. It runs on JDK 25, as before; the core stays on 21.
  * *Versions held back:* datasketches-java stays at 6.2.0, Spark 4.3's (9 is compiled for JDK 25); `xolve-gluten` at Spark 4.2.0, which Gluten 1.8's bundle is
    for; Kafka at 4.3.2, not 4.4 (below); Flink at the `gpu-offload` fork, as 2.4.0 hasn't its accelerator interface.
* **28 December 2026**
  * *§5m:* Iceberg tables partitioned by days, buckets and Iceberg's other transforms can be written, and made (`partitionBy: ['day(ts)']`); before, both were refused.
  * *§5m:* a table with equality deletes is read, without the rows they name; before, it was refused.
  * *§5m:* a write with a file open for each of many partitions took 2 MB of heap for each, and an hour-partitioned table ran out of it.
  * *§5m:* the first write to a new table on the local disk failed, as nothing had made its `data` directory.
  * *§5m:* `PolarisTest` is run against Polaris 1.10.0 (25 December), which needed no change here.
* **2 January 2027**
  * *§5zzh:* Parquet can be read and written by Hardwood 1.1.0 (`xolve-hardwood`): by adding the module, or for one query or table by name. It writes in a third of the time or less, and reads faster in each case measured.
    Its Flink format (`hardwood-parquet`, merged on 1 January, not yet released) needs nothing here: a job chooses it in its table's options, upstream of Xolve's `Calc`.

## Waiting on other projects

Fixes and decisions elsewhere that Xolve works around or follows, as of 15 December 2026, and what to do here once they are released.

| What | State | Then, in Xolve |
|---|---|---|
| Calcite simplifies some conditions to ones with another answer for NULL (§5zk) | 1.43's snapshot of 14 December has `(NOT (k IS NULL OR k < 5)) IS NOT FALSE` right, but `CASE WHEN (CASE WHEN k IS NULL THEN TRUE ELSE (k = 9) IS TRUE END) THEN FALSE ELSE TRUE END` still keeps a NULL `k`. It drops an `IS NOT NULL` and leaves a cast to NOT NULL alone, as in [CALCITE-7987](https://issues.apache.org/jira/browse/CALCITE-7987), which is open | drop `XolveSql.conditionsToKeep`, if random conditions agree without it |
| jitSQL's `COUNT(x)` goes by another table's `x` | [jitSQL#2](https://github.com/beestream-ai/jitSQL/pull/2), merged on 14 December ([#1](https://github.com/beestream-ai/jitSQL/pull/1), a join's repeated keys, is merged) | build from its main, and see whether a query still needs a catalog of its own tables (§5zzd) |
| Iceberg's Kafka Connect sink fails on Kafka Connect 4.4 (§5zl): `NoClassDefFoundError` for `org.apache.kafka.common.utils.AppInfoParser`, which 4.4 moved to `internals` | seen with Iceberg 1.12.0 on 24 December; not reported | move `xolve-kafka` past 4.3.2 |
| The parts of a second in Ossie's `EXTRACT` and `DATE_PART` | its pull request 873, open on 14 December: `SECOND` is to keep its fraction, exactly, where Xolve gives a whole number; `MILLISECOND` (0 to 999), `MICROSECOND` and `NANOSECOND` are to count within the second, where Xolve declines them. `SECOND()` stays as it is | follow it (§5zzb; item 24 of §7) |

Settled: Ossie took the cases a29 to a31 from here (its pull request 999), and has removed two old copies of renumbered ones (1035), which Xolve's copy of the suite had left out.
It has also specified NULL for `GREATEST` and `LEAST` (933).

## Upstream asks

Changes in other projects that would make Xolve's integrations simpler or faster.

* *[§5zzg](DESIGN.md#5zzg-built-one-sql-task-for-agents-on-spring-ai-embabel-and-apache-burr-xolve-agents), Embabel.*
  `LlmOptions.withoutThinking()` should send `think=false` to Ollama, as no thinking option does; in 1.5.5 it leaves
  `think` out, so a qwen3 model thinks (see Dependency pitfalls). Not reported yet.

* *[§5zh](DESIGN.md#5zh-built-apache-kyuubi-in-front-of-spark-with-xolve), jitLLM.* Tool calls from its
  OpenAI-compatible server (`tools` in, `tool_calls` out), which its own API already has
  (`ChatContent.ToolCall`): agents such as Kyuubi's Data Agent engine need them.
* *[§5zj](DESIGN.md#5zj-built-apache-celeborn-as-sparks-shuffle-under-xolve), Celeborn.* Its Spark
  shuffle manager declared as a `BlockingShuffleManager`, which Spark 4.3 requires (it has the one
  method the interface adds), so Spark 4.3 can use it without a shim.
* *[§5zi](DESIGN.md#5zi-built-apache-fluss-log-tables-xolve-fluss), Fluss.* `pollRecordBatch` (Arrow
  record batches from the log scanner) on the public `LogScanner` API, and with projection, so a
  reader asks only for the columns a query uses. And the read stall seen with large writer batches,
  once reproduced against a real cluster.
* *[§5c](DESIGN.md#5c-built-jitnn-models-inside-queries-xolve-jitnn), jitNN.* `Tensor.of(FloatArray,
  int numel, int... dims)`, a public zero-copy factory, so `ColumnTensors` needn't reach the private
  `Tensor` constructor by reflection.
* *[§5g](DESIGN.md#5g-built-xolve-as-an-apache-wayang-platform-xolve-wayang), Wayang.* Smallest
  first: the SQL API's converters already hold each `RexNode` and could call
  `withSqlImplementation`. As far as the 1.2.0 source shows, the Postgres filter mapping needs that
  text, so filters from SQL queries can't be pushed down today (not yet confirmed by running it).
  Then a real expression form on Wayang's function descriptors (the `RexNode`, or Substrait) next to
  the lambda, and a Parquet table type in the SQL API's schema.
* *[§5g](DESIGN.md#5g-built-xolve-as-an-apache-wayang-platform-xolve-wayang), Wayang.* An Arrow
  channel, so columnar platforms (Xolve, DataFusion, Velox, Spark's columnar batches) can hand
  batches to each other.
* *[§5i](DESIGN.md#5i-built-xolve-under-apache-beam-xolve-beam), Beam.* Beam's push-down interface
  could take projections with expressions, and aggregates, as Spark's and Calcite's do.
* *[§5n](DESIGN.md#5n-built-apache-datafusion-java-as-a-peer-engine-xolve-datafusion), DataFusion
  Java.* A partition count on `ExecutionPlan`, which DataFusion Java's native plan would report as
  its output partitioning, so XolveTables could hand it partitions.
* *[§5p](DESIGN.md#5p-built-apache-opendal-for-object-stores-xolve-opendal), OpenDAL.* `xolve-opendal`'s
  NIO `FileSystemProvider` has nothing Xolve-specific in it, so it could be offered to
  OpenDAL itself.
* *[§5zk](DESIGN.md#5zk-built-ginq-over-xolve-results-and-ginqs-sql-backend-over-xolve), Groovy (GEP-26).*
  Notes from running the reference implementation against two engines, for the PR:
  * `==` becomes `IS NOT DISTINCT FROM`, which is right for Groovy's null-safe equality. A bound
    value is never null, though, so `=` would serve, and some engines plan `=` better.
  * The native provider has one dialect, ANSI. `FETCH FIRST` and `NULLS LAST` suit Calcite, but
    not MySQL-family engines such as Doris, so they need jOOQ. A small dialect choice in the
    native provider (`LIMIT`) would avoid that.
