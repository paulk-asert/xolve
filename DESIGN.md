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

# Xolve: a JVM-native composable execution engine

Status: working prototype, December 2026. Xolve is a working name. How the design got here (prior
art, alternatives not taken, options tried and removed, upstream asks) is in [NOTES.md](NOTES.md).

<picture>
  <source srcset="docs/img/xolve-overview.svg" media="(prefers-color-scheme: light)">
  <img src="docs/img/xolve-overview-dark.svg" alt="Xolve under Spark, Flink, Beam, Wayang, its own SQL front end, Groovy, Python and AI agents (through its MCP server, Spring AI, Embabel and Apache Burr), with models in the query">
</picture>

* Xolve overview: one execution engine brick under many stacks. Solid
shapes are built: Spark (§5e, §5f; through Gluten, §5k; behind Kyuubi, §5zh; with Celeborn's shuffle, §5zj), Flink (§5b), Beam (§5i), Wayang (§5g), Python through
Arrow Flight with Apache Hamilton (§5j), SQL through Calcite (§5h; behind Kyuubi's JDBC engine, §5zh), the
Groovy DSL (§2), Airflow (§6), Parquet, and, under every Xolve brick, Arrow columns shared with
TornadoVM, generated kernels for the GPU or the CPU (§3), the C Data export through FFM (§5l),
Iceberg tables (§5m), Paimon tables (§5zc), Fluss log tables (§5zi), Ignite caches (§5zza), Apache Ossie metrics (§5zzb), Apache Pinot serving Xolve's results (§5zf), DataSketches
sketches (§5ze), DataFusion Java as a peer engine (§5n), object stores through OpenDAL (§5p), ORC files (§5q), DolphinScheduler workflows (§5r), Apache Superset dashboards over Arrow Flight SQL (§5s), Jupyter notebooks in Groovy (§5t), and models in the query: a trained
neural network compiled into the fused kernel, the same model under every engine (§5o), and jitNN
models (§5c), vector search with a jitLLM judge (§5z, §5za), embeddings computed in the query through jitLLM (§5zo), a
Groovy dataflow DAG (§5zzf), and agents on Spring AI, Embabel and Apache Burr with Xolve as their SQL tool (§5zzg). Dashed
shapes are the roadmap (§7): peer engines exchanging Arrow batches through the C Data interface (Velox).*

## 1. Why

On 7 December 2026 the Linux Foundation announced its intent to launch a Velox Foundation for
Meta's Velox, a C++ library of reusable execution components (types, Arrow-compatible vectors,
expression evaluation, functions, operators, I/O, serializers, resource management). Engines embed
it rather than each writing its own vectorized runtime: Presto C++, Spark via Apache Gluten, and
others.

Xolve asks what the equivalent looks like in the ASF's traditional territory, the JVM:

* Data stays in **Apache Arrow** off-heap memory from **Apache Parquet** to the result.
* Expressions are compiled at runtime to **Apache Groovy** source, then to JVM bytecode. HotSpot
  runs that bytecode on the CPU, and **TornadoVM** JIT-compiles the same bytecode to Metal,
  OpenCL, CUDA/PTX or SPIR-V.
* Models (**jitLLM**, and later jitNN) run in the same JVM and on the same GPU as the operators.
* Host engines (**Spark**, **Flink**, **Calcite**-based systems) plug in the way Gluten plugs
  Velox into Spark.

It is not a Spark competitor. It is a substrate under Spark, Flink and friends, as Velox is.

## 2. What Xolve does today (all measured on an Apple M4 Pro)

```
Parquet files ──► ParquetScan ──► FilterProject (one generated kernel) ──► [Enrich (model)] ──► HashAggregate
                 decodes straight   filter + all projections, SQL nulls,    in-process          vectorized,
                 into shared        selection bitmap, CSE, constant          BatchModel SPI      primitive slots
                 Arrow/Tornado      folding; CPU or GPU by cost, CPU
                 buffers            fallback if the GPU can't compile it
```

```groovy
Query.parquet('build/sales')
     .filter('price > 20 && qty != null')
     .project(region: 'region',
              revenue: 'price * qty * (1 + tax)',
              discounted: 'qty >= 10 ? price * qty * 0.9 : price * qty',
              oddRatio: 'sqrt(price) / (qty - 5)')          // x / 0 -> NULL
     .aggregate(['region'], sum('revenue'), avg('discounted'), count(), count('oddRatio'))
     .execute()
```

| Velox component | Xolve today | Status |
|---|---|---|
| Type | Arrow types. Kernels compute INT and FLOAT, DATE and TIMESTAMP (as whole numbers, §5zm), and DOUBLE (on a GPU with fp64, else on the CPU); strings by code on the host (§5zm); BIGINT and DECIMAL in 64 bits, in SQL (§5zm) and under the Spark rule (§5zy, §5zz) | partial |
| Vector | Arrow vectors whose buffers are also TornadoVM arrays (`DeviceColumn`, `DeviceBatch`) | done |
| SelectivityVector | selection bitmap written by the kernel, honoured downstream; rows aren't moved after a filter | done |
| Expression eval | IR + Groovy DSL + Groovy-syntax parser → simplifier → generated `@GpuKernel` Groovy class | done |
| Functions | registry of scalar functions mapped to `TornadoMath`; parts, truncation and differences of dates and times (§5zm); spatial (§5y) and vector (§5z) functions | small set |
| Operators | scans, fused filter and projection, hash aggregate (fused too, §5d), broadcast hash joins (§5u), top-k, model steps (§5za, §5zo) | core set |
| I/O | Parquet: own page decoder into the shared buffers, row-group prefetch and pruning, parallel columns (§5f, §5w); ORC (§5q); Iceberg, Paimon and Fluss tables (§5m, §5zc, §5zi); object stores (§5p); writing Parquet and ORC (§5v) | partial |
| Serializers | Arrow over Flight and Flight SQL (§5j, §5s), and the C Data Interface (§5l) | done |
| Resource management | Arrow allocators (accounting, leak detection), a memory budget per query (§5x), recycled batches, bound TornadoVM plans | no spilling |
| GPU path (cuDF in Velox) | TornadoVM: one source of kernels for every vendor | done |
| AI operators | trained networks in the kernel (§5o), jitNN (§5c), a model's yes/no and classes (§5za), embeddings (§5zo); jitLLM judges and embeds in-process. Free text from jitLLM (`JitLlmModel`) compiles, but has no test | partial |

### Results

* **Correctness.** A randomized check generates expressions with nulls, zero divisors, nested CASE
  and Kleene AND/OR, and compares every row with a naive reference interpreter (`gradle test` on
  the CPU, `gradle testGpu` on the device). With strict floating point (the default), Metal
  matches the CPU **bit for bit**: 306,103 rows over 200 random expressions using `+ - * /`,
  comparisons, `abs`, `least` and `greatest`. With `-Dxolve.fastMath=true` the rows agree within
  1e-5 relative. Transcendental functions are not in the random set; see §4.
* **Runtime.** TornadoVM 8.3.1 from Maven Central (`tornado-runtime` plus
  `tornado-drivers-metal|opencl|cuda`) on a plain JVM: no SDK, no launcher. The SDK route remains
  as `runGpuSdk`/`testGpuSdk`.
* **End to end, 4M rows, query above.** 55 ms warm: the scan (§5f) takes 30 ms of that and the
  fused kernel 26 ms on the CPU. This kernel's cost (36) is below the GPU floor, so it stays on the CPU on both backends.
* **Kernel throughput, 4M rows already in memory** (`runGpu -Pargs=bench`):

  | expression | cost/row | CPU (all cores) | GPU (Metal) |
  |---|---|---|---|
  | `price * qty * (1 + tax)` | 3 | 2.3 ms | 3.4 ms |
  | 15 transcendental ops | 265 | 68–75 ms | 2.9 ms strict, 3.2 ms fast-math (~25×) |

  Hence **per-kernel placement**: a kernel goes to the GPU only when its estimated work per row
  (`KernelGenerator.cost`) is at least `xolve.minGpuCost` (default 40). Below that, moving the
  columns costs more than the GPU saves.

## 3. Key design decisions

1. **One buffer, two views (zero copy between Arrow and TornadoVM).** TornadoVM's native arrays
   hold their elements from offset 0, as Arrow's buffers do. Each column buffer is allocated from an
   Arrow allocator. Arrow gets it via `loadFieldBuffers`, and TornadoVM wraps the same memory with
   `FloatArray/IntArray/ByteArray.wrap`, with no copy loop. TornadoVM still moves data
   between host and device for each execution; on discrete GPUs that is a PCIe transfer.
2. **Recycled batches, bound plans.** Operators refill the same `DeviceBatch`, so each
   `TornadoExecutionPlan` is built once per operator with its buffers bound. The row count goes in
   a one-element `meta` IntArray, so tail batches don't need a new plan.
3. **Eight rows per work item.** Each work item assembles whole bytes of Arrow validity bitmaps
   and of the selection bitmap. There are no atomics and no CPU packing pass, and the outputs are
   valid Arrow as written.
4. **SQL three-valued logic without branches.** Every value carries a 0/1 validity int. AND/OR use
   "known true"/"known false" flags combined with `&`, `|` and `1 - x`. x/0 is NULL, as in Spark
   (non-ANSI) and Presto.
5. **Kernel-friendly code only.** The generator emits no `&&`/`||`, ternaries, compound
   assignment or objects. Literals are hoisted to locals, and `@GpuKernel` keeps float arithmetic
   in float. One generated class holds `gpu` (KernelContext), `cpu` (fork/join range) and the host
   TaskGraph.
6. **Simplify before generating.** Constant folding, Kleene short cuts, dead CASE branches,
   identities, and common subexpressions evaluated once per row.
7. **Never fail a query because of the device.** If TornadoVM can't compile a kernel, or the
   kernel has more than 19 array parameters (Task20), that operator continues on the CPU, as
   Gluten falls back to vanilla Spark.
8. **Groovy as the language of the platform.** Groovy is used for the user DSL, the expression
   front end (Groovy's own parser: `price > 10 && qty != null`, `a > 1 ? x : y`), the kernel
   language with `@GpuKernel`, and the runtime compiler. TornadoVM reads kernel bytecode through
   the kernel class's loader, so `KernelClassLoader` also serves the classes it defines as
   resources.

## 4. Platform notes

* **The simplifier drops arithmetic identities** (`x * 1`, `x + 0`, `x / 1`) as an optimisation;
  `-Dxolve.identities=false` keeps them, to compare.
* **The fp64 issue is a device issue more than a Groovy one.** On devices with fp64 (most
  CUDA/OpenCL GPUs) such kernels would compile, only slower. Apple GPUs have no fp64, so anything
  that leaks a double is fatal there and triggers the CPU fallback.
* **Metal compiles with fast-math by default.** Division is then about 1 ulp off and the sign of
  zero is not kept. `TornadoExecutionPlan.withStrictFloatingPoint()` turns that off per plan;
  Xolve uses it by default, and on this hardware it costs nothing measurable.
* **Transcendental functions can drift on the device.** Device `exp`, `ln`, `pow`, the trig
  functions and `tanh` differ from `java.lang.Math` ([flink-jitsql](https://github.com/beestream-ai/flink-jitsql) measured 36.9% of scores
  different, up to 23 ulp), and in a *filter* that changes which rows a query returns.
  `Functions.DRIFT_SENSITIVE` lists them, and each generated kernel names the first it calls
  (`GeneratedKernel.drift`). The Flink and Spark translators keep a filter that uses one with the
  engine, since it could select different rows. Any other kernel that calls one runs on the CPU
  backend, which calls `java.lang.Math` as the engines do, so the results stay exact:
  * **Elsewhere, opt in.** The core backend does this for every engine on the GPU (Calcite, Beam,
    Wayang, DataFusion, Flink's accelerator, the Groovy DSL); `-Dxolve.allowDrift=true` lets them
    drift. Under Spark the planner decides, and such a projection stays with Spark unless
    `spark.xolve.allowDrift=true`.
  * **Models, allowed by default.** A model's output is a score, not an exact value, so a model
    compiled into Xolve expressions (`Exprs.model`, which `FraudModel.expr()` calls) keeps its EXP,
    TANH, LN, SIN and COS on the GPU. Only Xolve's API knows an expression is a model's: the same
    network sent to an engine as SQL text (`FraudModel.byRegionSql`) is ordinary SQL, so the Beam
    fraud demo opts in (`-Dxolve.allowDrift=true` in `beamFraudDemo`).
  * **On an Intel GPU** (OpenCL, fp64, `sparkDemo`, 10M rows). By default the double haversine
    query is refused, with the reason. With `spark.xolve.allowDrift=true` it runs on the GPU, and
    3,654,342 of its 10M distances (36.5%) differ from Spark's, by up to 5 ulp (for example
    118.43563429303603 against 118.43563429303606). It was no faster than Spark for it: all 10M
    rows go back to Spark, and the kernels were a small part of the time. The timings come from one
    run on a machine with light background load, and are indicative only. In that run the same
    Spark plan took between 372 and 513 ms. Where little comes back (the fraud model, §5o; the
    partial aggregates, §5zg), the GPU did better in the same session.
* **Some devices take a FLOAT very near 0 for 0.** Values nearer 0 than about 1.2e-38 (subnormals) can be computed with
  as 0: Metal's specification allows it, and Apple's GPUs do it, fast-math or not. There `1e-40 = 0` is true, so a filter would
  select other rows than the CPU does. On such a device the backend looks through each batch's FLOAT columns first, and runs a
  batch that has one on the CPU, as it does a kernel with such a constant; Metal is known to need it, and any other device is
  asked once (`TinyValues`). Looking takes about 0.13 ms for a million values, which was 1.5 to 3.4% of GPU queries over 4M rows
  with three FLOAT columns. `-Dxolve.flushTiny=true` (under Spark, `spark.xolve.flushTiny=true`) leaves it out, and takes
  the device's answers.
  * **What it doesn't see:** such a value that comes of ordinary ones, as `1e-30 * 1e-10` does. The device makes that 0, where
    the CPU has 1e-40. The batch's largest and smallest values could show that none can, as they do for DECIMAL (§5zz);
    that isn't built.
  * **Vector columns aren't looked through:** a component so small can't change a similarity, unless that is nearly as small.
* **A cast in `@CompileStatic` code can be a lock.** A cast from an interface to a class
  (`(IntVector) v` for a `FieldVector v`) compiles to an `invokedynamic` cast (Groovy 4, 5 and 6
  alike), not a `checkcast`. When several classes pass one such site, it looks up Groovy's
  synchronized call-site cache on every call: about 50 ns a cast on one thread, and threads running
  the same code queue on the lock (2M casts: 0.1 s on one thread, 1 s on four). After an
  `instanceof` test, flow typing needs no cast at all, so per-value loops over vectors of several
  types (the writers, §5v) test rather than cast. In a native image the same cast costs about
  2.5 µs a call, every call: one such cast per row in the scan's null-handling loop made a native
  scan 19 times slower than the JVM's (§5zd). Per-value code keeps casts out of its loops: the
  `DeviceColumn` setters test with `instanceof`, and the decoder types the column's array once,
  before the loop. An array's element handed on (`f(array[i])`) is such a cast as well, though one that is called
  (`array[i].f()`) isn't, and so is each use of a variable that a closure or lambda took from around it (§5zm, `GroupRows`).
* **Dynamic Groovy is not IEEE for boxed floats.** `0.0f != -0.0f` is true dynamically (it uses
  `equals`/`compareTo`) and false statically. The generated kernels are `@CompileStatic`, so they
  follow IEEE/SQL; the test oracle had to do the same.
* **parquet-java is still Hadoop-coupled.** With `PlainParquetConfiguration` the writer needs
  nothing more, but the reader still loads a MapReduce class (one jar), and compression codecs
  go through Hadoop's `Configuration` (commons-collections4). Decoding value by value through
  `ColumnReader` runs at about 10M rows/s per column, which is why Xolve has its own page decoder
  (§5f).
* **parquet-java's decompressors are not thread-safe, and pages are decompressed lazily.**
  `CodecFactory` caches one decompressor per codec, a page is decompressed when its column first
  reads it, and a file reader's `close()` releases the decompressors, even when row groups read
  from that file are still being decoded. Decoding columns in parallel, or prefetching the next
  file, needs a decompressor per thread and a release that waits for the scan's end
  (`ThreadLocalCodecs`). `readNextRowGroup()` also releases the previous row group, so a prefetch
  uses `readRowGroup(i)`, which doesn't.

## 5b. Built: Xolve as a Flink accelerator provider (`xolve-flink/`)

Xolve implements the fork's `AcceleratorProvider`. With `table.exec.accelerator.enabled`,
ordinary Flink SQL (no hints) is offered to Xolve one Calc at a time, through `ServiceLoader`.

* **`FlinkIrTranslator`** turns accelerator IR into Xolve IR, typed as Flink types it. FLOAT
  arithmetic stays float; `SQRT(FLOAT)` is computed in double because Flink's SQRT returns DOUBLE;
  DECIMAL literals become doubles as in Flink's generated code; division follows Java (x / 0.0 is
  Infinity), not Spark's NULL. Anything that would differ is **declined with a reason**, and Flink
  keeps its own operator: integer arithmetic (wraps in Flink), casts to INT, MOD, REGEXP, UDFs,
  computed non-numeric columns, and filters using drift-sensitive functions.
* **Nullable columns are accepted.** The fork's planner passes nullability through ("the provider
  decides"), and Xolve evaluates SQL three-valued logic.
* **Per-device decisions in `accept()`:** DOUBLE work is declined on a device without fp64 (Apple
  GPUs), with the device named in the reason. The claimed speed-up comes from Xolve's cost model.
* **`XolveCalcOperator`** writes Flink rows straight into the device-visible Arrow columns
  (columns passed through unchanged never go near the device), runs the fused kernel per batch
  (strict floating point), and emits only selected rows.

Results on the M4 Pro, 2M rows, each query run by Flink alone and with the accelerator
(`./gradlew :xolve-flink:flinkDemo -Pargs="rows=2000000"`):

| query | decision | result vs Flink alone |
|---|---|---|
| cheap FLOAT arithmetic, nullable input | the planner keeps it on the CPU (below its cost floor) | identical, 1.63M rows |
| FLOAT polynomial (cost 98/row), filter on a nullable column | **Xolve, Metal GPU** | **identical, 1.85M rows, NULLs included** |
| DOUBLE haversine | Xolve declines: no fp64 on this device | identical |
| INT arithmetic | Xolve declines: computed INT column | identical |

End to end, the offloaded query is no faster (about 4.3 s either way): its kernels take **38 ms of
the job**. The rest is CSV parsing, row staging, and the collect sink shipping 1.8M rows to the
client. The next gains are columnar hand-offs on both sides of the operator: Arrow batches in from
the source (no row staging) and out to the sink. Those are the places Xolve's shared buffers were
designed for.

Building the fork (about 4.5 minutes) under a separate version, so it can never shadow a real
Flink release in `~/.m2`:

```
cd ~/working && git clone --depth 1 --branch gpu-offload https://github.com/beestream-ai/flink flink-gpu-offload
cd flink-gpu-offload
./mvnw versions:set -DnewVersion=2.3.0-gpu-offload -DgenerateBackupPoms=false -DprocessAllModules=true
./mvnw install -DskipTests -Dfast -Djdk21 -Pjava21-target -Drat.skip -Dcheckstyle.skip -Dspotless.check.skip \
  -pl flink-table/flink-table-planner-loader,flink-table/flink-table-planner,flink-table/flink-table-api-java-bridge,\
flink-table/flink-table-runtime,flink-clients,flink-connectors/flink-connector-files,flink-formats/flink-csv -am -T 1C
```

`settings.gradle` includes `xolve-flink` only when that version is in `~/.m2`.

## 5c. Built: jitNN models inside queries (`xolve-jitnn/`)

[jitNN](https://github.com/beestream-ai/jitNN) (Beestream, Apache-2.0, about 104K lines of Java,
0.3.0) is a deep-learning and classical-ML library on TornadoVM: tensors and autograd,
layers and optimisers, ONNX/TensorFlow/GGUF importers, a DJL engine, k-means, kNN, PCA, trees and
boosting. Its TornadoVM backend is validated on CUDA, OpenCL and Metal (M4 Pro), and it has a
multithreaded Java Vector API CPU backend.

**Zero-copy hand-off.** A jitNN tensor's storage is a TornadoVM native array, and so is a Xolve
`DeviceColumn`'s data buffer (the memory Arrow sees). `ColumnTensors` wraps a column as a tensor
through `Storage.ofHost(column.values, F32, rows)` and stacks columns into `[rows, features]` on
jitNN's device. jitNN's public zero-copy factory (`Tensor.of(FloatArray, dims)`) wants an array of just the tensor's size,
and a batch's column has room for more rows, so the private `Tensor` constructor is reached by reflection in that one class. Batches with nulls take a copying path, since a
tensor has no validity bitmap.

**`TensorModelOperator`** applies a model to feature columns per batch and adds the result as a
column. It is plugged in through `Query.then { child, allocator -> ... }`, the core's extension
point. The demo is the whisky clustering from the Groovy + Flink + TornadoVM post, as a query:
synthetic profiles seeded from the 86 real distilleries, k-means fitted by jitNN, predicted per
batch, and aggregated by Xolve (`./gradlew :xolve-jitnn:whiskyDemo -Pargs="rows=4000000 runs=3"`).

| 4M rows, M4 Pro | jitNN on TornadoVM (Metal) | jitNN CPU (Vector API) |
|---|---|---|
| k-means fit, 65,536 rows, 97 iterations | 1.0 s | 1.5 s |
| predict in the query, tensors over the Arrow buffers | **157 ms** | 523 ms |
| predict in the query, features copied into tensors | 346 ms | 519 ms |
| whole query (scan, predict, aggregate) | 884 ms | 1,218 ms |

The two backends reach identical inertia and centres, and 3 of 4,000,000 rows are assigned
differently (near-equidistant points; jitNN's kernels use the device's default math). Zero-copy is
worth 2.2× in the model step on the GPU and nothing on the CPU, where compute hides the copy. The
scan is again the largest cost.

**Version split.** jitNN needs JDK 22+ (TornadoVM `-jdk22plus`), so this module runs on JDK 25. The
core is compiled for 21 and runs on both. `xolve-flink` stays on 21 because Flink 2.3 has no JDK 22+
profile.

## 5d. Built: pipeline fusion (filter + projection + GROUP BY in one task graph)

`Query` plans `[filter] [project] aggregate` as one **`FusedAggregate`** whenever the group key
is an INT column and the Parquet footers' statistics bound its range (up to 4096 values, plus a
NULL group). Otherwise it plans FilterProject + HashAggregate. `-Dxolve.fuse=false`
compares the two.

The kernel adds up each batch in float, so a SUM, AVG, MIN or MAX of an INTEGER column is fused only when the
footers' statistics show that this is exact: no value, and no batch's total, past 2^24. Otherwise
HashAggregate does it, in double. In Xolve SQL a SUM of integers is a BIGINT, refused past 2^53.

**Global aggregates** (no GROUP BY) fuse too. The kernel reads no key column and folds every
selected row into a single group. As SQL requires, both paths return exactly one row even over no
input: COUNT 0, the other aggregates NULL. For `SELECT
COUNT(*), SUM(price * qty), MIN(tax), MAX(price) FROM sales WHERE price > 20` over 4M rows on the
CPU, it takes 41 ms against 233 ms unfused, the aggregation itself 6.7 ms against 159 ms.
FusionTest checks fused against unfused (with empty inputs), and `testGpu` checks Metal against
the CPU bit for bit. On the GPU this cheap kernel is slower (88 ms: per-batch launch costs), so
the cost model keeps it on the CPU unless forced.

One TornadoVM task graph, two kernels (`KernelGenerator.generateAggregate`):

1. **fused row kernel**: each work item takes R rows, evaluates the filter and the aggregated
   expressions in registers (no projected column is ever written anywhere), and folds them into
   per-group accumulators. With few groups (groups x aggregates <= 64) these are **registers**, one
   local per group and aggregate, written once to the item's slice at the end. With more groups the
   item updates its slice in memory. No atomics: each item owns its slice, so MIN and MAX work and
   results are deterministic;
2. **reduce kernel** on a 2D grid (group x aggregate) combines the slices.

The slices **never leave the device**; per batch only groups x aggregates values come back. Unused
projections disappear. A hidden COUNT(*) records which groups have rows, so a group whose values are
all NULL still appears, as in HashAggregate. The CPU backend runs the same two kernels: with the same
R and strict floating point, CPU and GPU results are **bit-identical** (`testGpu`, 200,005 rows with
NULL keys and values). Against HashAggregate, which sums doubles per row, the difference is float
rounding, about 1e-7 relative.

**Measured** (`runGpu -Pargs="bench fusionBatch=N"`, GROUP BY region over 4M in-memory rows, M4 Pro):

| | unfused (FilterProject + HashAggregate) | fused | best batch |
|---|---|---|---|
| CPU, cheap expression | 31 ms | **11 ms (2.8x)** | 256K |
| CPU, heavy expression | 99 ms | 84 ms (1.2x) | 256K |
| GPU, cheap expression | 34 ms | 28 ms (1.2x) | 1M |
| GPU, heavy expression | 36 ms | **19 ms (1.9x)** | 1M |

What the experiments showed:
* **On the CPU, fusion is the big win** for cheap expressions: no materialised columns, no per-row
  hash lookups.
* **On the GPU, batch size matters more than fusion.** Every `execute()` has a fixed cost (launch,
  synchronisation, transfers) of roughly 0.4-0.9 ms. At 64K-row batches that fixed cost dominates
  both plans; at 1M-row batches fusion pays off. The single-batch kernel benchmark (4M rows, 3.2 ms
  for the heavy expression) shows how much is still left. Next: per-backend batch sizes, and
  several batches per execution.
* **Rows per work item is device-specific.** The GPU wants about 4K work items per batch, and the
  reduce walks one slice per item, so R grows with the batch (64K rows: 64, 1M rows: 256). The CPU
  wants 64. `FusedAggregate.rowsPerItem` encodes that; `-Dxolve.rowsPerItem` overrides it.

## 5e. Built: Xolve under Spark SQL (`xolve-spark/`)

The Gluten/Comet pattern: `spark.sql.extensions=xolve.spark.XolveSparkExtensions`
injects a `ColumnarRule`. Before Spark inserts its row/columnar transitions, the rule replaces
`ProjectExec`/`FilterExec` (a Project over a Filter becomes one node) over a columnar child, the
vectorized Parquet scan, with **`XolveCalcExec`**, a columnar node that runs one Xolve kernel. Spark
then puts its own ColumnarToRow above it. Spark's plan nodes are Scala case classes, so the layer
Spark sees (extension, rule, exec node; about 90 lines) is Scala. The translator, planning decision
and batch runtime are Groovy.

<!-- Drawn from docs/img/inside-spark.json: docs/img/slim-archify.py says how to redraw it -->
<picture>
  <source srcset="docs/img/inside-spark.svg" media="(prefers-color-scheme: light)">
  <img src="docs/img/inside-spark-dark.svg" width="880" alt="Xolve inside Spark. In the driver, Spark's physical plan (filters, joins, aggregates) goes to Xolve's rule, which asks whether Xolve can do it, with the same answer, and whether it is worth it; if so Xolve's plan node holds the translated expressions and is sent with each task. In each executor, one JVM, a Parquet scan (Spark's or Xolve's own) gives batches to a batch iterator, one for each task, which gives batches to Spark's next operator (a shuffle, a final aggregate). The iterator runs compiled kernels, one for each expression, which probe join tables, one for each broadcast. The kernels ask the device gate for one of its 2 slots: with one they run on the GPU through TornadoVM, without on the CPU cores. Kernels, join tables and the gate are shared by all the executor's tasks.">
</picture>

*Purple is one for all of an executor's tasks. What the rule leaves alone stays Spark's operator, and a batch whose arithmetic might overflow is evaluated by Spark: see the diagram under Placement below.*

**Matching Spark's semantics** (`SparkTranslator`; anything else is refused, and Spark keeps its plan):
* types as Catalyst types them. Spark divides in double, so `price / qty` on FLOAT columns is
  DOUBLE arithmetic, and float literals arrive as folded casts;
* **ANSI mode** (Spark 4's default): division must raise an error on division by zero, so it is
  refused. Outside ANSI mode x / 0 is NULL, which is Xolve's `/`;
* **total-order comparisons**: Spark compares floating point values with NaN = NaN and NaN above
  everything, unlike IEEE. The IR's `Cmp` gained a total-order mode, generated as branch-free NaN
  tests;
* refused: integer and decimal arithmetic (overflow), LN/LOG (NULL for x <= 0 in Spark),
  LEAST/GREATEST (Spark skips NULLs), casts to integers, filters using drift-sensitive functions.
* Spark 4.3's vector functions (`vector_cosine_similarity` and friends) in Spark's own arithmetic:
  §5zv.

**Data movement:** numeric inputs are bulk-copied from Spark's vectors into device-visible Arrow
columns, since Spark's Parquet reader doesn't produce Arrow buffers. Unfiltered outputs go back as
`ArrowColumnVector`s over Xolve's buffers (no copy), with `close()` disabled because Spark closes
batches it has consumed and Xolve reuses the buffers. Spark batches have no selection vector, so
filtered output is compacted, column by column, from the list of selected rows.

**Placement** (`XolvePlanning`, on the driver): `spark.xolve.backend=gpu` offloads only when
TornadoVM is present, the device can run the kernel (fp64 for DOUBLE), and the cost per row reaches
`spark.xolve.minCost` (40). `spark.xolve.backend=cpu` runs anything translatable on Xolve's CPU
backend, which is how DOUBLE semantics were checked on this fp64-less Mac.

<!-- Drawn from docs/img/who-runs.json: docs/img/slim-archify.py says how to redraw it -->
<picture>
  <source srcset="docs/img/who-runs.svg" media="(prefers-color-scheme: light)">
  <img src="docs/img/who-runs-dark.svg" width="853" alt="Who runs a batch of a Spark filter or projection. Once, when the query is planned, Xolve asks: can Xolve do it (functions, types), is the answer the same (drift, fp64), and is it worth it (cost per row)? Any no leaves Spark's operator, and the log says why. Then for every batch: do its DECIMALs and times fit 64 bits? If not, Spark evaluates that batch. Is a GPU slot free (2 by default)? If so the GPU kernel runs it, through TornadoVM; if not, or if the GPU fails, the CPU kernel does, from the same code.">
</picture>

*A filter or projection with the plugin's defaults (`backend=gpu`). Joins (§5zx) and aggregates have rules of their own, and so do dates and times, which need more other work beside them (§5zzc).*

Results, 1M rows, local[2], each query run by Spark alone and with the extension, compared row by
row (`./gradlew :xolve-spark:sparkDemo -Pargs="rows=1000000 runs=3"`):

| query | decision | vs Spark alone |
|---|---|---|
| FLOAT polynomial, nullable column, filter, strings passed through | **Xolve on the Metal GPU** (21 ms of kernels) | identical, 923,634 rows |
| cheap FLOAT arithmetic | kept: cost below the floor | identical |
| DOUBLE haversine, ANSI on | kept: ANSI division | identical |
| DOUBLE haversine, ANSI off | kept: no fp64 on this GPU | identical |
| DOUBLE haversine, ANSI off, CPU backend | Xolve CPU | identical (sin, cos, pow, asin, sqrt) |
| SQRT of negatives, compared (NaN) | Xolve CPU | identical (total order) |
| division, ANSI off | Xolve CPU | identical (x / 0 is NULL) |
| INT arithmetic with an INT filter | arithmetic kept; the filter offloaded | identical |

`gradle :xolve-spark:test` runs these checks against a local Spark, in both modes of §5f. Timings
are in §5f, measured through Spark's no-op sink (collecting rows to the driver would dominate
them). Spark's whole-stage codegen moves no data at all. As in
Flink, the gains need Arrow on both sides of the operator: an Arrow-producing scan (§5f does this
with Xolve's own ParquetScan as the leaf) and Arrow-consuming operators above, which is what Gluten
does by taking over whole stages rather than single nodes.

Apache Sedona's `ST_` functions are translated too, when they test a point of columns against a
constant geometry (§5y).

**Broadcast hash joins.** After the Project/Filter pass, a second pass, bottom-up, replaces
`BroadcastHashJoinExec` with `XolveJoinExec` when Xolve can give Spark's answer:
* **Join types:** inner, left outer building the right side, right outer building the left (Xolve's
  left join, probed from the right), left semi, and left anti, which is not null-aware, so NOT
  EXISTS. The streamed side must be columnar: Spark's Parquet scan, or a scan or Project/Filter Xolve
  took over. There must be no condition besides the keys. Keys are INT, BIGINT, SMALLINT, TINYINT
  or strings, one or several, and columns are INT, BIGINT, FLOAT, DOUBLE or strings. Anything else
  keeps Spark's join, with the reason in the decision log.
* **The build side** stays Spark's: its broadcast exchange, the exchange's reuse, and AQE's broadcast
  stages. On each executor, `XolveBroadcastRows` walks Spark's `HashedRelation` key by key. It sits
  in Spark's own package because `HashedRelation` is package-private, as Gluten does. The rows become
  a `JoinTable` (`JoinTable.fromRows`), keyed directly for one INT key on both sides, and mapped to
  ids otherwise.
* **The streamed side's batches** are copied into Xolve batches (`SparkJoin.BatchSource`), and run
  through the same join pipeline as `Query.join`: `Query.from(source).join(options, table)`, with
  the probe in kernels, a key map, an expand for repeated keys, and host columns for strings. The
  results are compacted back into Arrow vectors, since Spark batches have no selection vector.
* **Inferred filters:** Spark infers `IS NOT NULL` on an inner or semi join's keys. Xolve never
  matches a NULL key, so a filter that is only that, over a columnar child, is dropped. A BIGINT key
  would otherwise leave a row-based filter Xolve can't read, and the join with Spark.

```
XolveJoin[cpu] inner join on (region, channel) = (region, channel), keys mapped
:- XolveScan[cpu] 3 Parquet file(s) [id, region, channel] filter ((region IS NOT NULL) AND (channel IS NOT NULL))
+- RowToColumnar
   +- BroadcastExchange HashedRelationBroadcastMode(...)
```

`SparkJoinTest` runs each query with Spark alone and with Xolve, with AQE on and off. It checks that
Xolve took the join, and compares the rows: doubles within 1e-9 relative, sums being added in
another order, everything else exactly. The queries cover:
* inner, left, right outer (Spark broadcasting the left side), semi and anti joins, with NULL keys
  and keys missing on either side;
* a composite key with repeated pairs (one-to-many), BIGINT keys past INT's range, and a string key;
* an aggregate over a join;
* a condition besides the keys, which stays with Spark.

`xolve-gluten` runs the same test against Spark 4.2.

## 5f. Built: data movement (scan, Spark scan takeover, compaction)

Getting data in and out is most of the cost of a query like the demo's, in Xolve and in Spark
alike, so four pieces handle it:

**A page decoder** (`io/ColumnChunkDecoder`, `io/HybridDecoder`) replaces parquet-column's
value-at-a-time `ColumnReader` for flat FLOAT/DOUBLE/INT32/UTF8 columns:
* a PLAIN page range with no nulls is one `MemorySegment.copy` from the page into the column's
  shared Arrow/TornadoVM buffer (both formats are little-endian);
* dictionary ids and definition levels are decoded a run at a time (RLE runs become an
  `Arrays.fill`, bit-packed runs use parquet-encoding's generated unpackers), then a gather from a
  primitive dictionary array;
* validity bits for all-valid ranges are set a byte at a time.

It handles data page v1 and v2, any codec, and dictionaries that overflow into plain pages part of
the way through a chunk. Chunks with other encodings (DELTA_*, BYTE_STREAM_SPLIT) or nesting fall
back to the ColumnReader within the same scan. `ParquetScanTest` checks it cell by cell (bit
patterns for floating point) against the ColumnReader over v1/v2, dictionary/plain/overflow,
gzip/snappy/uncompressed, nulls in runs and at random, with batches crossing page and row-group
boundaries.

**Prefetch and parallel columns.** The next row group is read on a background thread while the
current one is decoded, and the columns of a batch are decoded in parallel on the common pool.
**Projection pushdown:** `Query` works out which columns the steps read, backwards from the
aggregate, and decodes only those.

`./gradlew scanBench` (4 files, 4M rows, uncompressed):

| | all 7 columns | the 4 the demo query reads |
|---|---|---|
| ColumnReader (before) | 392 ms, 10 M rows/s | 200 ms, 20 M rows/s |
| page decoder | 111 ms (3.5×) | 49 ms (4.1×) |
| + prefetch | 104 ms (3.8×) | 39 ms (5.1×) |
| + parallel columns | **48 ms (8.2×)**, 84 M rows/s | **32 ms (6.3×)**, 126 M rows/s |

**Spark: Xolve as the scan** (`XolveScanExec`). A Project/Filter directly over a local,
unpartitioned, unbucketed Parquet scan of INT/FLOAT/DOUBLE/STRING columns replaces the scan
too. Xolve's ParquetScan decodes each file (one Spark partition per file) into the shared buffers,
the kernel runs on them in place, and Spark receives `ArrowColumnVector`s over the same memory. No
staging copy is needed. Otherwise the calc runs over Spark's
scan (`XolveCalcExec`). `spark.xolve.scan=false` turns the takeover off;
`spark.xolve.batchSize` sets the batch size (default 65536).

**Arrow-to-Arrow compaction** (`memory/Compaction`). Spark batches have no selection vector, so a
filter's output must be dense. It is compacted on raw memory: 4- or 8-byte words by selected
index, validity a byte of output at a time, strings by offset arithmetic and one copy each, and
booleans packed into a `BitVector`. That is about 3× faster than going through Spark's
`ColumnVector` accessors value by value (96 ms against 294 ms on the GPU query below).

Spark results, 10M rows, local[2], best of 5 into Spark's no-op sink. All 9 queries gave rows
identical to Spark alone in both modes:

| query | Spark alone | Xolve over Spark's scan | Xolve as the scan |
|---|---|---|---|
| FLOAT polynomial, filter, strings through (Metal GPU) | 220 ms | 306 ms | 330 ms (300 ms with 1M-row batches) |
| DOUBLE haversine, Xolve CPU | 149 ms | 134 ms | 148 ms |
| SQRT/NaN comparisons, Xolve CPU | 163 ms | 150 ms | 171 ms |
| INT filter, Xolve CPU | 81 ms | 77 ms | 80 ms |

**What this shows.** Measured properly (not by collecting rows to the driver, which hid
everything), Spark's whole-stage codegen is hard to beat for a single Project/Filter. It fuses
scan, filter, arithmetic and the row output into one loop, and the JVM vectorizes it. Xolve's
parts are each fast (GPU query, as the scan, summed over tasks: 131 ms scan, 76 ms kernels, 96 ms
output). But Spark still turns the result into rows above the node, and that boundary costs
about as much as everything Xolve does. With 1M-row batches, the GPU kernels shrink from 76 ms to
28 ms and the boundary dominates. The speed-up needs the operators above to stay columnar too,
as Gluten does: partial aggregation inside the stage, so a few rows cross the boundary rather
than 9M.

**Done since, on the host (§5zg).** The partial aggregate is now done inside Xolve's node, in
double on the host, to Spark's bits; both aggregate queries there beat Spark alone, by 2.1× and 1.6×. Why it
couldn't use the device's fused aggregate: that (§5d) accumulates each batch's partials in float
on the device, since Metal has no fp64. Spark's SUM of a FLOAT column is a DOUBLE sum, so
replacing Spark's partial aggregate would change results in the low bits. That waits for a
double-capable device path, or a declared approximate mode.

**Not done:** scanning on the device (decoding pages on the GPU, as cuDF does); splitting large
files by row group into several Spark partitions; remote files in Spark (OpenDAL is built, §5p, but Spark lists files through Hadoop); the Flink equivalent
(the fork's SPI has a device-scan hook, and Flink's columnar reader would need an Arrow output).

## 5g. Built: Xolve as an Apache Wayang platform (`xolve-wayang/`)

**Where the boundary is.** Wayang and Xolve sit at different levels. Wayang is a cross-platform
optimizer: it takes a logical plan and chooses, operator by operator, which platform runs it
(Java streams, Spark, Flink, a JDBC database, TensorFlow). It also plans how data moves between
platforms (channels and conversions). Xolve is an execution engine, like Velox: it decides how a
stage runs (generated kernels, CPU or GPU, fusion). So Xolve belongs *under* Wayang as one more
platform, as Velox belongs under Gluten or Presto, and `xolve-wayang` builds exactly that.

**How it plugs in.** It mirrors Wayang's JDBC platform template, which turns a chain of operators
into one SQL statement:
* mappings offer Xolve versions of `ParquetSource`, `FilterOperator`, `MapOperator` and
  `ReduceByOperator`. An offer is only an option: Wayang's optimizer picks among every platform's
  offers by cost (`wayang-xolve-defaults.properties`);
* the operators don't run. Each adds its part to a `XolveStage` (file, filters, projection,
  GROUP BY), and between them flows a plan channel, not data;
* `XolveExecutor` walks a stage and hands the plan on. `XolveToStreamOperator`, on the Java
  platform, runs it as one fused Xolve `Query` and streams the rows on as Wayang `Record`s.

**Results** (`./gradlew :xolve-wayang:wayangDemo`). The plan has the demo query's shape: Parquet
source, filter, map, reduce by key, on one 4M-row file. Every function is a Java lambda, the kind
Wayang's Java platform runs, plus SQL text, which Xolve reads:

| case | Wayang's placement with Xolve offered | Java only | Java + Xolve | results |
|---|---|---|---|---|
| every function has SQL text | the whole chain on Xolve (fused, 37 ms scan + 22 ms kernel) | 1,087 ms | **82 ms** | same groups and counts, sums within 1.1e-7 |
| the filter is only a lambda | source on Xolve, filter/map/reduce on Java | 1,060 ms | **515 ms** | identical |
| 20,000 rows | everything on Java (Xolve's fixed cost per stage loses) | 19 ms | 25 ms | identical |

**What it shows.**
1. **Expressions are the real boundary.** Wayang's operators carry opaque Java lambdas. An
   engine that compiles needs to see the expression. Wayang's only hooks are
   `withSqlImplementation` strings on predicates, keys and reductions, which its own Javadoc calls
   "not built to last… while we are still figuring out how to express functions in a
   platform-independent way". Maps have none, so Xolve adopts a convention: a map's
   `TransformationDescriptor.withSqlImplementation(table, "expr AS name, ...")`. An operator
   without SQL text stays on Java (case 2).

   Plans from Wayang's SQL API keep no expressions an engine can read back (NOTES.md has why), so
   Xolve has its own Calcite front end (§5h), which builds Wayang plans with the SQL text attached.
2. **Wayang's channels are rows.** Data moves between platforms as Java streams, collections or
   RDDs. Leaving Xolve costs about 34 ns a row (4M rows in 96–136 ms) to turn columns into
   Records. That is the same row boundary measured in Spark (§5f). After a GROUP BY it is free (8
   rows); for a bare scan it is the main cost.
3. **Placement is only as good as the cost numbers.** Wayang's costs are static formulas per
   operator and platform (cycles as a function of cardinality). With the conversion's real cost
   measured, Wayang puts the source on Xolve in case 2 and the job takes 515 ms. Wayang can learn
   its cost parameters from execution logs. Xolve's operator statistics (time per row per kernel)
   are the data that learning would need.
4. **Placement happens twice.** Wayang places operators on platforms. Inside its stage, Xolve
   still places each kernel on the CPU or the GPU by its own cost per row, and Wayang doesn't see
   it. The alternative is a second platform for the GPU (`XolveGpu`) with its own costs, letting
   Wayang choose, at the price of fusion only within each.
5. **Fusion fits naturally.** A Wayang execution stage is a chain of operators on one platform,
   which is exactly the unit Xolve fuses, as the JDBC platform makes a stage one SQL statement.

Wayang's spatial filter maps to Xolve too, when its key is a point of two columns (§5y).

**Not done:** more operators (joins, sorts, global reduce), `ParquetSource` over several files or directories (Wayang's takes one file), and
the GPU as a separate platform.

**Compared with Airflow (§6) and Hamilton:** Airflow schedules whole jobs. Wayang optimizes one
job's plan across engines. Xolve runs a stage. They nest: an Airflow task runs a Wayang plan whose
stages may run on Xolve.

## 5h. Built: SQL through Apache Calcite (`xolve-sql/`)

```groovy
def sql = new XolveSql().table('sales', Path.of('build/sales'))
println sql.execute('''
    SELECT region, SUM(price * qty) / COUNT(*) AS avg_sale
    FROM sales WHERE tax > 0
    GROUP BY region HAVING COUNT(*) > 100
    ORDER BY avg_sale DESC LIMIT 3''').table()
```

Calcite parses, validates and plans against Parquet tables (`ParquetTable`: the row type and row
count come from the footers). A few rules line the logical plan up for fusion (filters below
projections, merged projections). Then:
* `RexToXolve` translates Calcite's expressions (`RexNode`) into Xolve's IR, **typed as Calcite
  types them**. REAL is float; DOUBLE and FLOAT are double. Each call is computed in its Calcite
  result type, with explicit casts. A floating-point column is compared with a DECIMAL or DOUBLE in double,
  so `price > 20.1` is exact; whole numbers with decimal constants are exact (§5zm). Division of floating point values is IEEE, as Calcite's own runtime
  does it. SEARCH (`IN`, `BETWEEN`) is expanded;
* the plan translator makes scan, filters, projections and one GROUP BY into one Xolve `Query`,
  which fuses them (the fused GPU/CPU aggregate when the key and types allow). What follows the
  GROUP BY (HAVING, expressions over aggregates, ORDER BY, LIMIT) runs on the host over the
  aggregate's result, through `RowEvaluator`, on several threads (`GroupRows`, §5zm);
* `STDDEV` and `VARIANCE`, with their `_SAMP` and `_POP` forms (`stddev('price')` and so on in the `Query` API), are computed on the
  host in double, by Welford's method on each value less its group's first. A sum of squares would be quicker and could fuse, but for
  values far from zero and close together it keeps no correct digits. They are DOUBLE whatever they are of, where Calcite's own give a whole number
  for an INTEGER. `SpreadTest` compares them with exact decimal arithmetic, to 12 digits. By region over 4M rows: 34 ms, against 19 ms for a fused SUM;
* joins become `Query.join` (§5u; below, "Joins");
* refused, with the reason: joins other than equi-joins on integer and string keys, correlated subqueries
  Calcite can't decorrelate, strings in expressions (string columns can pass through and be grouped on), `IS NULL` on a string column, arithmetic
  that might not fit 64 bits, and casts of strings to numbers. (DECIMAL columns and constants are computed exactly: §5zm.)

**EXPLAIN** gives Calcite's plan, Xolve's steps, and then where each operator would run and why, without running the query:
`sql.explain(query)`, or `EXPLAIN SELECT ...` as a statement, for JDBC, Flight SQL and MCP clients. `Query.explain()` gives the last part for the
DSL. On this Mac:

```
Runs on tornado (its device has no fp64):
  HashAggregate[by [region]: [a2]]: on the JVM, not fused into a kernel: a kernel adds up in float, and it aggregates DOUBLEs
    FilterProject[compute [e1]]: on the CPU: it computes in DOUBLE, and the device has no fp64
      ParquetScan[1 file(s)]: on the JVM
```

* **A kernel on the CPU** is there because it is cheap, calls a function only the CPU has or one that may drift, computes in DOUBLE on a device without fp64, has
  too many columns, or failed on the device before. `Backend.place` decides that, and running and explaining both ask it, so they can't disagree.
* **A GROUP BY on the JVM** says what kept it from fusing with the kernel (§5d): its keys and their range, what it adds up, or a string tested before it.
* **A join's build side isn't run**, so the plan takes it to have one row for each key, and says so. Keys that repeat, or a table in another layout, can change
  the plan of the query itself.
* **Arithmetic that might overflow** is found as the operators are built, so the plan ends with the refusal. Files' footers are read, and a text given to `EMBED` is embedded.

`ExplainTest` checks 16 queries for the reason they should give, and `testExplainGpu` runs them on the device and compares each kernel's place with the profile's.

**Spatial.** Calcite's `ST_` functions are on: a point of columns against a constant geometry
runs as a kernel (§5y).

**Joins.** An equi-join becomes a broadcast hash join (§5u), on one key or several (`ON a.x = b.x
AND a.y = b.y`), each an integer (INTEGER, BIGINT, SMALLINT, TINYINT) or a VARCHAR. Calcite widens
an INTEGER key to join a BIGINT one with a `CAST`, which is translated as the column itself, since
the value is the same. Before translating,
Calcite's rules push each side's conditions into it (`FILTER_INTO_JOIN`, `JOIN_CONDITION_PUSH`), so
a dimension's filter runs once while its table is built, and trim each side to the columns used
(`PROJECT_JOIN_TRANSPOSE`). `IN` and `EXISTS` over subqueries become joins first
(`FILTER_SUB_QUERY_TO_CORRELATE`, then Calcite's decorrelator): against the subquery's distinct keys,
or a left join and `IS NULL` for `NOT EXISTS`. Then:
* the probe side is the larger input by an estimate from the footers' row counts, so
  `FROM regions JOIN sales` still probes `sales`. Calcite estimates the filters. A join is taken to give as many
  rows as its larger side, as one side is nearly always the other's key: Calcite expects 15% of all the pairs,
  which made two joined tables look larger than any third, and TPC-H's q3 built its table from 3.2M lines; an outer join's preserved side probes (a RIGHT
  join is a left join the other way round); FULL joins are refused;
* the probe side continues the query being built; the build side is translated as a query of its
  own (any scan, filter, projection or GROUP BY; after a GROUP BY its projections and filters go
  into the query too, as kernels over the aggregate's results, rather than to the host);
* the joined row's fields are the probe's then the build's, in Calcite's order, with build columns
  renamed where a name is taken; an inner join's build key is the probe key, not carried twice;
* a condition besides the key, across both sides, is a filter after the join (inner joins only).

**Tables of a catalog** (`TableCatalog`, `CatalogSchema`). `sql.catalog('lake', catalog)` gives queries every table a catalog has, by its full name:
`lake.sales.orders` is `orders` in the namespace `sales`. After `sql.use('lake', 'sales')`, `orders` will do. Nothing is listed or read until a query names
it, and then it is asked for again in each statement, so a query has the table as it is now. Within a statement a table is looked up once:
one that a query names twice, or that is planned twice, is at the same snapshot both times. Calcite's own cache of a schema's tables is off, as it would keep the first
version for good. A scan uses the table that Calcite resolved, not one found by its last name, which a registered table can share.

What a query computes is named `a0`, `e1` and so on, afresh in each query, skipping names its tables use. The names are in
the kernels' source, which is what compiled kernels are kept by: names that counted on from one query to the next would have a query that is
run again compile its kernels again (25 ms for TPC-H's q1).

The core planner's rewrites keep it fused: projections merge (and absorb a join's extend), and
filters move ahead of projections. So the star-schema query
`SELECT s.region, SUM(s.price * r.weight), COUNT(*) FROM sales s JOIN regions r ON s.region =
r.region WHERE r.weight > 0.5 AND s.qty > 3 GROUP BY s.region` is one `FusedAggregate[filter ((qty >
3.0) AND match(regions[4 rows, array] on region)), by region: SUM((price * regions.weight[region])),
COUNT_STAR(*)]`, and on Metal (`sqlDemo` with `-Dxolve.minGpuCost=0`) it and a one-to-many join
with an EXISTS give the CPU's answers exactly. For aggregates to feed kernels, `HashAggregate` and
`FusedAggregate` return their INT and floating point results as device columns.

**`RowEvaluator`** (core) is the IR evaluated one row at a time with the generated kernels' exact
semantics: the same type promotion, NULLs, IEEE or total-order comparisons, and functions. It runs
the host steps here and Wayang's Java lambdas (below). `RowEvaluatorTest` checks it against the
CPU kernels bit for bit, over random expressions, DOUBLE arithmetic, casts and math functions.
Groovy widens `float + float` to double even under `@CompileStatic`, so every float result is
narrowed explicitly.

**Correctness oracle.** `ParquetTable` is also a Calcite `ScannableTable`, so Calcite's own
row-at-a-time Enumerable engine can run the same SQL. `XolveSqlTest` runs 29 queries both ways
(the joins below among them) and
compares every cell: NULL logic, IN/BETWEEN, CASE, functions, IEEE division by zero, DOUBLE from
DECIMAL literals, fused and unfused GROUP BY, a global aggregate, an INTEGER AVG (truncating),
HAVING, ORDER BY with LIMIT, and strings passed through. All agree: integers, strings and booleans
exactly, floating point within 1e-5. Kernels can't read a string column's validity yet, so
`review IS NOT NULL` is refused.

Notes from the demo (`./gradlew :xolve-sql:sqlDemo`, 4M rows, CPU):
* Calcite rewrites `SQRT(x)` as `POWER(x, 0.5)`, which Xolve keeps off the GPU, as a device's `pow` may drift. So SQL has a
  `SQRT` of its own (`MathFunctions`), which Calcite leaves alone: a square root is rounded the same way everywhere, and can go to a device with fp64
  (it is a DOUBLE, so not to Metal). `EXPLAIN` showed this up. On the CPU nothing changes for ordinary numbers: 4M prices gave the same answers either
  way, in the same time. The two differ at -0.0 and -Infinity, where `SQRT` now has IEEE's answers (-0.0 and NaN);
* the DSL's demo query written in SQL differs in one column, by design. SQL division by zero is
  IEEE (Infinity), not NULL, so `COUNT(SQRT(price) / (qty - 5))` counts every row;
* a GROUP BY with no keys fuses (§5d) when its values are REAL or INTEGER; `AVG(price * 1.1)`
  computes in DOUBLE, so that one stays unfused. `XolveSqlTest` checks the global cases against Calcite, the empty one included.

**SQL to Wayang** (`SqlToWayang`, in `xolve-wayang/`). The same front end builds Wayang plans in
which every function carries both implementations Wayang needs: a Java lambda (`RowEvaluator`,
with the kernels' semantics) and the SQL text Calcite renders (`withSqlImplementation`). The Xolve
platform turns a stage back into one SQL statement and runs it through this front end, as
Wayang's JDBC platforms send one statement to a database. Aggregates are decomposed the Wayang
way: a map emits the key and each aggregate's input (1 or 0 for a COUNT), ReduceBy combines
pairwise, and a final map computes AVGs. That last map is a lambda only, so it stays on Java.
`./gradlew :xolve-wayang:sqlOnWayang`, 4M rows:

| query | Wayang's placement with Xolve offered | Java only | Java + Xolve | results |
|---|---|---|---|---|
| GROUP BY with SUM, COUNT, AVG, MAX | scan, filter, map, reduce on Xolve; final map on Java | 5,362 ms | **95 ms** | same 8 rows, within 1e-7 |
| a filter and a computed column | scan, filter, map on Xolve | 2,305 ms | **85 ms** | same 3,591 rows |
| either query, 20,000 rows | everything on Java | 29–51 ms | 30–60 ms | identical |

All three runs (Java only, Java + Xolve, the front end directly) give the same answers. The
Java-only times are slow partly because every row goes through `RowEvaluator`, an interpreter.
A Wayang plan written by hand with Java lambdas runs about 1.1 s (§5g).

## 5i. Built: Xolve under Apache Beam (`xolve-beam/`)

Beam 2.79, on the Direct, Flink and Spark runners (below). There are two ways in, and they draw the boundary in different
places:

**`XolveRead`: the whole query pushed into Xolve.** A Beam transform over SQL:
```groovy
pipeline.apply(XolveRead.query('SELECT region, SUM(price * qty) AS revenue, AVG(price) AS p ' +
        'FROM sales WHERE price > 20 GROUP BY region').table('sales', '/data/sales'))
```
Each Parquet file is one element, so the files spread over the runner's workers. A worker runs
the query on its file through Xolve's Calcite front end (§5h), fused, on the GPU or the CPU. A
GROUP BY is split the way distributed engines split it. Calcite's `RelBuilder` rewrites the
aggregate into partials (an AVG becomes a SUM and a COUNT), `RelToSqlConverter` renders them back
to SQL for the workers, `Combine.perKey` merges the partials (SUMs add, MINs and MAXs compare,
NULLs are skipped), and a last step finishes the AVGs. It is all or nothing: a query Xolve can't
run (a function of a string, say) is refused while the pipeline is built, with the reason.

**`XolveTableProvider`: Beam SQL over Xolve tables.** Beam SQL plans the query itself. Its
push-down rule offers each table the filters (as Calcite `RexNode`s) and the columns it needs; the
Xolve table takes the filters Xolve can evaluate and reads only those columns, and Beam computes
everything else (expressions, aggregates, joins, the filters Xolve declined) on its runner. Beam
SQL uses its own relocated copy of Calcite (1.40, `org.apache.beam.vendor.calcite...`), so its
`RexNode`s can't be handed to Xolve's translator. Each filter is rendered back to SQL text with the
vendored Calcite, and Xolve's front end checks it. SQL text is the interchange again, as with
Wayang (§5g).

**Checked against Beam itself.** Beam SQL can also read Parquet with its own table (through
Avro), so the same Beam SQL runs over Beam's table and over Xolve's, and must give the same rows.
`XolveBeamTest` checks that, and checks `XolveRead` against Xolve's front end run directly:
GROUP BY with AVG over partials, global aggregates (an empty one too), a two-key GROUP BY with a
string key, and rows out.

`./gradlew :xolve-beam:beamDemo` (4 files, 4M rows, best of 2):

| query | Beam SQL alone | Beam SQL + Xolve table | `XolveRead` | Xolve SQL directly |
|---|---|---|---|---|
| GROUP BY region: SUM, COUNT, AVG | 27,955 ms | 16,712 ms (filters pushed) | **111 ms** | 64 ms |
| a filter and a computed column | 28,894 ms | **137 ms** | 133 ms | 112 ms |
| a string filter plus GROUP BY | 31,481 ms | 13,199 ms (`tax > 0` pushed, `<>` stays in Beam) | refused | |
| the same, since §5zm | 29,257 ms | 8,324 ms (both pushed) | **205 ms** | 395 ms |

The answers agree everywhere (within 3e-6 for sums, which are accumulated in different orders).
With `backend=gpu` the fused stages run on Metal inside Beam's workers, with the same answers.

**On Beam's Flink runner** (`beam-runners-flink-2.2`, Flink 2.2.1, an embedded local cluster
with parallelism 4: `beamDemo -Pargs="runner=flink"`). It runs unchanged: the same transforms, the
same answers, checked by `XolveBeamTest.onTheFlinkRunner`. With `backend=gpu` the fused kernels
run on Metal inside Flink's chained task threads (recorded per worker). 4 files, 4M rows, CPU
backend, best of 2:

| query | Beam SQL alone | Beam SQL + Xolve table | `XolveRead` | Xolve SQL directly |
|---|---|---|---|---|
| GROUP BY region: SUM, COUNT, AVG | 17,233 ms | 3,481 ms | **593 ms** | 63 ms |
| a filter and a computed column | 13,932 ms | **519 ms** | 517 ms | 111 ms |
| a string filter plus GROUP BY | 13,626 ms | 2,310 ms | refused before §5zm; not re-measured here | |

A one-row pipeline costs 492 ms on this runner (37 ms on the Direct runner): that is the floor
for any Flink job here, so `XolveRead`'s GROUP BY is about 100 ms of work. Flink makes Beam's own
execution about twice as fast as the Direct runner, and the table path four times as fast (3.5 s
against 15 s), but the ordering doesn't change. What decides the time is still how many rows cross
into Beam.

**On Beam's Spark runner** (`beam-runners-spark-4`, on Spark 4.3.0 in `local[4]`, though the runner is built with 4.0.2:
`beamDemo -Pargs="runner=spark"`). Unchanged again, with the same answers
(`XolveBeamTest.onTheSparkRunner`). Each Parquet file becomes a Spark task (TIDs 0 to 3 in the
record of where kernels ran), and with `backend=gpu` all four tasks run their kernels on Metal
concurrently. Two classpath details: Spark 4 and Flink 2.2 ask for two different artifacts of
lz4-java with the same classes (Gradle keeps the newer), and Spark logs in through Hadoop's
`UserGroupInformation`, so it needs `hadoop-auth` beside Xolve's minimal Hadoop. 4 files, 4M
rows, CPU backend, best of 2:

| query | Beam SQL alone | Beam SQL + Xolve table | `XolveRead` | Xolve SQL directly |
|---|---|---|---|---|
| GROUP BY region: SUM, COUNT, AVG | 4,517 ms | 3,235 ms | **159 ms** | 50 ms |
| a filter and a computed column | 3,590 ms | **78 ms** | 88 ms | 122 ms |
| a string filter plus GROUP BY | 3,184 ms | 1,909 ms | refused before §5zm; not re-measured here | |

A job costs 242 ms here. Beam's own execution is much faster on Spark than on Flink or the Direct
runner (4.5 s, 17 s and 28 s for the GROUP BY), so the table path gains least on Spark: it still
hands about 3.2M rows to Beam. `XolveRead`, which hands over partial aggregates, stays 28× faster
than Beam alone.

**What this shows.** The win is decided by how many rows cross into Beam, the same row boundary
as in Spark (§5f) and Wayang (§5g). Through the table, Beam pushes down only filters and columns;
the arithmetic and the aggregation stay in Beam, so for the GROUP BY about 3.2M filtered rows
still become Beam Rows. With `XolveRead`, only partial aggregates cross (8 groups from each of 4
files). The Direct runner is Beam's slowest, so the absolute "Beam alone" numbers would be
smaller on Flink or Spark (both measured above), but the rows crossing don't change.

**Not done:** real Flink and Spark clusters rather than in-process ones; splitting files by row group; a Beam
`BoundedSource` instead of `Create` over file names (for dynamic work rebalancing); pushing
projections with expressions through Beam SQL.

## 5j. Built: Python through Arrow Flight (`xolve-flight/`)

Xolve as an **Arrow Flight** service: a client sends SQL as the flight's command and reads the
result as Arrow record batches. Any Flight client works (pyarrow, Java, Go, Rust, ADBC); here it
is Python.
* `GetFlightInfo(command = SQL)` plans the query with Xolve's Calcite front end (§5h) and returns
  its Arrow schema, with the SQL as the ticket. A query Xolve can't run fails here, and the client
  sees the reason (`Xolve can't run this: ...`).
* `DoGet(ticket)` runs it. Rows straight out of the kernels take the **columnar path**: each
  batch's selected rows are compacted column by column on Arrow memory (`Compaction`, §5f) into
  the outgoing batch, with no rows built. What follows a GROUP BY, HAVING or ORDER BY (a few rows)
  is written row by row. Xolve's aggregates are computed in double, so a SUM over REAL (which
  Calcite types REAL) is declared DOUBLE rather than rounded on the way out.
* `ListFlights` lists the tables; `DoAction("explain", SQL)` returns Calcite's and Xolve's plans, and where each part runs (as does `EXPLAIN` as a statement, §5h).

On the Python side (`xolve-flight/python/`):
* `xolve_flight.Xolve`: `query(sql)` gives a `pyarrow.Table`, plus `explain` and `tables`;
* **Apache Hamilton (incubating)**: `sales_dataflow.py` is a Hamilton dataflow. Each function is a
  node, and its parameters name the nodes it depends on. The SQL-shaped nodes
  (`revenue_by_region`, `big_orders`) run in Xolve, so only results cross into Python; the others
  (`revenue_share`, `big_orders_by_category`) are pandas. This answers the in-process DAG question
  of §6 for Python: Hamilton orchestrates and Xolve fuses inside each node;
* `check_against_pyarrow.py`, the oracle: pyarrow reads the same Parquet files, pandas computes the
  same answers (float32 arithmetic, as in the kernels), and every result is compared. They agree:
  a GROUP BY with SUM, COUNT, AVG, MIN and MAX; 19,591 filtered rows with strings, exactly; and a
  global aggregate with NULLs.

`./gradlew :xolve-flight:pythonDemo -Pargs="rows=1000000 files=4"` (it makes `build/python-venv`
with uv: pyarrow 26, pandas 3.1, apache-hamilton 1.90), 4M rows:

| | CPU backend | GPU backend (forced) |
|---|---|---|
| the Hamilton dataflow, warm (two Xolve queries over Flight, two pandas steps) | 157 ms | 254 ms |
| a 3.6M-row, 59 MB result into Python | **77 ms (47 M rows/s, 767 MB/s)** | 115 ms |

Both backends give the same answers. These kernels are cheap, so the CPU is the faster choice, as
the cost model would choose without `-Dxolve.minGpuCost=0`. `XolveFlightTest` checks Flight against
Xolve run directly on both paths, plus refusals, `explain` and the table list.

Arrow Flight SQL, for SQL tools, is §5s. **Not done:** authentication and TLS, and `DoPut` (Python
sending Arrow tables in to be queried).

## 5k. Built: Xolve as an Apache Gluten backend (`xolve-gluten/`)

Apache Gluten (a top-level project since March 2026) is how Velox and ClickHouse get under Spark.
Xolve is a Gluten 1.8.0 backend, beside Velox, ClickHouse and Bolt.

**Two levels of backend.** In Gluten's source, a `SubstraitBackend` (`gluten-substrait`: ten API
traits, about 1,600 lines of interfaces) is what the native backends implement. Gluten turns Spark
plans into Substrait and hands them to C++ over JNI. Underneath it is a plain `Backend`
(`gluten-core`), a component with a name, rules and optional costers. Gluten finds components
through `META-INF/gluten-components/<class>`, starts them with Spark's driver and executors
(`spark.plugins=org.apache.gluten.GlutenPlugin`), and gives them its rule injection, its transition
planner between row and batch types, and its cost model. Xolve is a JVM engine, so it is a plain
`Backend`: no Substrait and no JNI. Its rule offloads Spark's plan directly, as Xolve's own Spark
extension does (§5e, §5f), and Gluten does the rest.

`XolveBackend` is about 40 lines of Scala:
* `injectRules`: like Gluten's own backends, remove transitions (`RemoveTransitions`, pre-transform),
  offload Project/Filter and the Parquet scan under them (`XolveOverrides`, transform), and insert
  transitions again for the batch type Xolve's nodes produce (`InsertTransitions`, post-transform).
  That type is Spark's own columnar batch (`VanillaBatchType`), because Xolve's batches are
  Arrow-backed `ColumnVector`s;
* `costers`: `XolveCoster` for Gluten's legacy cost model. Xolve's nodes are cheap, transitions cost
  what Gluten's own legacy coster charges, and nodes left in vanilla Spark are expensive;
* `onDriverStart` / `onExecutorStart`: register Spark's row and batch types (with their transitions).

Two things a JVM backend has to do that Gluten's native backends do somewhere else: registering a coster is also what registers the `legacy` cost model kind (Velox's comes
with `gluten-substrait`; without it Gluten looks "legacy" up as a class name), and Spark's row and
batch types are registered lazily, by the backend at start-up (Velox's listener does it).

**Getting Gluten.** It isn't on Maven Central, and there's no macOS binary. The release's
`apache-gluten-1.8.0-bin-spark-4.2.tar.gz` is one bundle jar: Gluten, the Velox backend, and
Linux native libraries. The build downloads it from downloads.apache.org, checks its published
SHA-512, and derives a JVM-only Gluten jar (6,807 classes) by leaving out the Velox backend's
component registration, its classes and the native libraries, so Gluten finds only Xolve. Spark is
4.2.0, which that bundle is built for. Xolve's Spark integration (`xolve-spark`, Spark 4.3) is
compiled again against 4.2, since Catalyst's internals aren't binary compatible across minor
versions.

**Results** (`./gradlew :xolve-gluten:glutenDemo -Pargs="rows=10000000 backend=gpu"`, every row
compared with Xolve's offload off, which leaves Gluten loaded and idle): the heavy FLOAT polynomial
runs as one `XolveScan[gpu]` node under Spark's `ColumnarToRow`, on Metal, with identical
results (9,235,112 rows). A DOUBLE query (no fp64 on this GPU) and a cheap one (below the cost
floor) stay in Spark, with the reasons logged. The timings are those of §5f: 376 ms through Gluten
against 257 ms for Spark alone, because the row boundary above Xolve's node costs as much as
Xolve's work. `XolveGlutenTest` checks that Gluten loads Xolve as its only component, and that
offloaded queries return Spark's rows exactly, with `XolveScan` in the executed plan.

**What Gluten adds over Xolve's own extension.** Today, mainly the shared framework: one plugin for
any backend, transitions planned between batch types, a cost model, and Gluten's fallback and UI
machinery. The real gain would come from Gluten's columnar shuffle and from operators that stay
columnar end to end, which is how Velox avoids the row boundary under Spark. For a JVM backend that
means a Xolve batch type (Arrow on device buffers) with transitions Gluten can plan, and Xolve
implementations of aggregate and shuffle operators: the same direction as partial aggregation in
the stage (§5f).

## 5l. Built: the Arrow C Data Interface through FFM (`xolve.cdata.CData`)

Native engines (DataFusion, DuckDB, Velox, Arrow C++) take Arrow data through the C Data
Interface: an `ArrowSchema` and an `ArrowArray` struct, or an `ArrowArrayStream` (the C Stream
Interface) for a sequence of batches, with buffer pointers and callbacks (`release`, `get_next`,
`get_schema`, `get_last_error`). Arrow Java's `arrow-c-data` exports them through its own JNI
library, and Comet's Rust side implements JNI entry points. `CData` writes the structs with the FFM
API alone. The buffer pointers are Xolve's Arrow buffers, and the callbacks are FFM upcall stubs, so
a consumer calling `release` or `get_next` calls straight into Java. There is no JNI and no native
library of Xolve's own. About 400 lines of Groovy in core.

* `exportBatch(batch, columns, schemaAddress, arrayAddress)`: one batch as a struct array (a record
  batch), zero-copy. Its buffers are reference-counted until the consumer releases them. A batch
  with a selection (a filter) is compacted first, since C Data has no selection vectors.
* `exportStream(operator, allocator, streamAddress)` and `exportQuery(query, backend, address)`: a
  query's results as a stream. Xolve recycles its batches, refilling the same buffers on every
  `next()`, and the C Data contract says buffers stay valid until released. So by default each
  batch is copied into buffers the export owns, which is safe for consumers that keep their input
  (DataFusion collects batches). With `zeroCopy` the batch is lent instead, and a consumer asking
  for the next batch before releasing the last gets `EBUSY` and a message from `get_last_error`,
  never data that has been overwritten.

**Checked against two independent consumers** (`CDataTest`, 5 tests):
* **Arrow Java's own C Data importer** (JNI-based, a separate implementation) reads an exported
  batch with a selection, NULLs, strings and a computed column, cell for cell; and exported streams
  of row results and of a GROUP BY, identical to running the query. Afterwards no export is left
  live. It also showed why streams copy by default: Arrow Java's stream reader asks for the next
  batch before releasing the previous one.
* **A plain C program** (`src/test/c/xolve_cdata_consumer.c`, compiled by the build with the system
  C compiler and called through an FFM downcall) reads the structs as a native engine would. It
  sums every numeric column, honouring validity bitmaps, adds up string lengths, and calls back
  through `release`, `get_next` and `get_last_error`. It agrees with Xolve in all three modes, and
  gets `EBUSY` with the right message when it holds batches from a zero-copy stream.

`./gradlew cdataBench` (4M rows, 4 columns out, to the C consumer, best of 5):

| | in Java (no handoff) | zero-copy | copying |
|---|---|---|---|
| no filter | 43 ms | **59 ms (68 M rows/s)** | 85 ms |
| with a filter (a selection, compacted either way) | 52 ms | 104 ms | 96 ms |

The zero-copy handoff, the C side's own pass over 16M values included, costs about 15 ms over
consuming the rows in Java. With a filter, the selection has to be compacted for C, so lending and
copying cost the same: C Data's lack of selection vectors is a real cost for an engine that
filters by bitmap, as Velox and Xolve both do.

**Not done:** DataFusion itself (needs a Rust toolchain: a `datafusion` crate registering the
stream as a table through `arrow::ffi_stream`), importing C Data into Xolve (the reverse
direction), and dictionary or nested types.

## 5m. Built: Apache Iceberg tables (`xolve-iceberg/`)

Iceberg 1.12. The division of labour is the usual one between a table format and an engine.
Iceberg picks the snapshot and plans the data files a scan needs, pruning by partition values and
column statistics. Xolve scans those Parquet files and runs the query on them, fused, on the GPU or
the CPU.

* `XolveIceberg.load(location)` opens a table (Iceberg's `HadoopTables`, so the local file system
  through Hadoop's shaded client). `plan(filter, snapshotId)` returns the files a filter needs, and
  `query(filter, snapshotId)` returns a Xolve `Query` over them with the filter applied.
* **The filter is translated for pruning only.** Xolve's filter becomes an Iceberg expression, and
  conservatively: whatever isn't translated is `alwaysTrue`. An AND keeps what it can, an OR only
  if both sides translate, a NOT nothing. A comparison is translated only when its literal compares
  exactly as the kernels compare it (the column's own type, or an integral literal for an INTEGER
  column). Xolve still applies the whole filter to every row, so pruning can only skip work, never
  change an answer.
* **SQL**: `sqlTable()` is a table for Xolve's Calcite front end (§5h), with its row type from
  Iceberg's schema. The front end asks a table which files a Filter directly over it needs
  (`ParquetTable.filesFor`, which returns every file for plain Parquet), so a WHERE clause prunes:
  `region IN (2, 5)` (SEARCH, expanded to an OR) reads 4 of 16 data files. If nothing can match,
  one file is still read for its schema, and the filter rejects its rows.
* **Time travel**: `plan(null, snapshotId)` reads an older snapshot.
* **Columns are found by field id**, not by name, as Iceberg's specification says. The table's
  schema says which columns a scan returns, and each file's own schema says which of its columns holds
  each of them (`FieldIdFormat`, in core, for any table format over Parquet):
  * columns renamed, reordered, dropped or added since a file was written; two that swapped names; and
    one dropped and added again under the same name, which is a new column, NULL in old files;
  * INT widened to BIGINT, and FLOAT to DOUBLE (by parquet-column's reader, not the page decoder);
  * a column a file doesn't have is the file's partition value, if its own partition spec has the
    column as it is (some writers leave such columns out of the data); else the column's initial
    default (format v3); else NULL. A file with none of a query's columns isn't read at all;
  * files written without field ids (imported ones) need the table's name mapping
    (`schema.name-mapping.default`), and are refused without one;
  * row-group pruning (§5w), the fused aggregate's key range (§5d) and the table cache (§5zq) go by the
    file's own column too;
  * an older snapshot is read in its own schema.
* **Rows deleted by position are left out by the scan:** deletion vectors (format v3) and position
  delete files (v2). Iceberg's own loader reads them, when the table is planned, into a bitmap of row
  positions for each data file (`FieldIdFormat.deletedRows`).
* **So are rows deleted by value** (`EqualityDeletes`): equality deletes, "the rows whose id is 7", as Flink's upserts
  write them. When the table is planned, the key columns, and no others, of each data file they apply to are read by
  Iceberg's own reader, and Iceberg's own filter says which rows are meant, so how NULLs, NaN and widened types compare is
  Iceberg's. The rows' positions go into the same bitmap, and the scan does the rest. Delete files usually apply to many
  data files, so each is read once for a plan. Data files are done side by side, one a core. A key may be of several
  columns, may be inside a struct or in the file's metadata alone (a partition's value), and may have been renamed,
  widened or dropped since.
* **Refused, with the reason, rather than read wrongly:** files that aren't Parquet.

**Deleted rows leave in the scan, not in a mask.** The plan was a bitmap that kernels read, like the
selection a filter writes. But a selection on the scan's batches is a rule every reader of them must
follow. The fused aggregate (§5d), for one, has its filter in its own kernel and takes no selection,
and an operator that forgot would count deleted rows with nothing to show for it. So `ParquetScan`
decodes a run of rows, then closes the gaps in place (`Compaction.keep`): each run of live rows moves
down to follow the one before. The batches that leave it have no deleted rows, so everything after
it is right as it stands, on either backend. Also:
* row groups without deletes cost nothing extra, and one whose rows are all deleted isn't read;
* the table cache (§5zq) holds row groups whole, so snapshots with different deletes share them;
* row-group pruning still holds: statistics that cover deleted rows too can only keep more;
* a SQL table has the deletes of when it was loaded. A WHERE makes Iceberg plan the files again, and if
  one of them has had more rows deleted since, the query stops and asks for the table to be loaded again.

At first Xolve matched by name, and refused a file that lacked one of the schema's names. That check
wasn't enough: with a column dropped and added again, or two names swapped, every name was there and
the answer was wrong (1,789 rows with a `qty`, where Iceberg's reader gives none). Paimon's reader
(§5zc) had the same fault.

`XolveIcebergTest` checks Xolve against Iceberg's own generic reader on a v2 table partitioned by
region, with two snapshots written by Iceberg's own Parquet writer (`SalesTable`). It covers
partition pruning (2 of 16 files for `region = 3`), SQL with `IN`, and time travel to the first
snapshot. `RowDeletesTest` compares every cell after position deletes, deletion vectors replacing one
another, a v2 table upgraded to v3, and schema changes between deletes, at older snapshots too.
`DeletedRowsTest` (core) covers every column type and the operators that read a scan's batches, with few
deletes and many, scattered and in runs. `SchemaEvolutionTest` changes a table's schema
seven times, appending after each change, and compares every cell with Iceberg's reader each time,
without the table cache, filling it and from it. It also covers initial defaults, partition columns
left out of the files, files without ids, older snapshots, and filters and GROUP BYs over columns only
some files have.

`./gradlew :xolve-iceberg:icebergDemo -Pargs="rows=2000000"` (4M rows, 16 data files; Iceberg's
reader given the same pruning expression, then Groovy for the arithmetic):

| query | files read | Xolve | Iceberg generic reader + Groovy |
|---|---|---|---|
| GROUP BY region over all partitions | 16 of 16 | 64 ms | 1,025 ms |
| the same over `region IN (2, 5)` | 4 of 16 | **16 ms** | 312 ms |

Same groups and exact counts; sums agree within 1e-6.

The same with rows deleted at random by deletion vectors (`deletes=0.1`; best of 10, so the first line
is lower than the table above). Scattered deletes are the hard case: at 10%, a run of live rows is
about 10 long.

| rows deleted | all partitions | Iceberg's reader | two partitions | Iceberg's reader |
|---|---|---|---|---|
| none | 49 ms | 961 ms | 14 ms | 284 ms |
| 1% | 58 ms | 1,070 ms | 15 ms | 339 ms |
| 10% | 70 ms | 960 ms | 19 ms | 309 ms |
| 50% | 78 ms | 828 ms | 20 ms | 256 ms |

Reading the deletion vectors is part of loading the table, for Xolve, and isn't in its times.

Rows deleted by value, by id in 10 equality delete files (`equality=0.1`; best of 10, with the loading apart, as finding
the rows is part of it):

| rows deleted | loading the table | all partitions | Iceberg's reader | two partitions | Iceberg's reader |
|---|---|---|---|---|---|
| none | 29 ms | 40 ms | 904 ms | 11 ms | 292 ms |
| 1% | 107 ms | 49 ms | 1,384 ms | 15 ms | 430 ms |
| 10% | 127 ms | 58 ms | 1,565 ms | 16 ms | 432 ms |

Iceberg's reader finds the rows again for each query; Xolve once for each time the table is loaded, which with a catalog is
once for each new snapshot.

**Tables of a catalog** (`IcebergCatalog`): Apache Polaris, or any catalog with Iceberg's REST API, or one of Iceberg's
own (Hive, JDBC, Glue) once opened.

```groovy
def lake = IcebergCatalog.polaris('http://localhost:8181/api/catalog', 'lake', 'client-id:client-secret')
lake.load('shop.sales').query('region == 3').execute()
new XolveSql().catalog('lake', lake).execute('SELECT region, COUNT(*) FROM lake.shop.sales GROUP BY region')
```

* **The catalog decides who may read what.** SQL asks it for a table each time a query names one (§5h), so a table that
  is no longer to be read isn't, and each query has the current snapshot. A table that hasn't changed since (the same
  metadata file) isn't planned again, nor its files' footers read again.
* **Each table has keys of its own.** A REST catalog can hand out short-lived keys for a table's files
  (`X-Iceberg-Access-Delegation: vended-credentials`, which Xolve asks for): S3 keys, a downscoped token for Google
  Cloud Storage, or an SAS token for Azure (ADLS or Blob). `PathFileIO`, Iceberg's `FileIO` over java.nio paths, gives
  them a private OpenDAL file system (§5p): no URI leads to it, and other tables on the same bucket or container have
  their own. Only the catalog's keys are used: nothing in the machine's environment, nor a cloud's metadata service. It
  asks the catalog for new keys when four fifths of their time has gone, and a read already under way keeps the old
  ones. Iceberg's metadata is read the same way, so no cloud's SDK is needed.
  * *Azure*: a token is used only for its own account. Polaris gives each in three forms (by the account's host, by
    its name, and bare); the bare one is taken only where the catalog says which account it is for, as one sent to
    another account's server would be that account owner's to use. Containers of the same name in two accounts have
    a file system each. An ADLS location (`abfss://container@account.dfs.core.windows.net/...`) is read at the
    account's Blob endpoint, which takes the same token.
* **A table's files are read with its keys or not at all.** Once the catalog has given keys for a table, a file they
  aren't for is refused, on any store (another bucket, GCS, Azure) or the local disk, rather than read with whatever the
  machine can read. Otherwise whoever writes the table's metadata could read that.
* **A client that may read a table but not list namespaces** (a common grant in Polaris) can still name it.
  Calcite asks whether each part of a name is a namespace before it asks for a table, so where a catalog won't say,
  a name is a namespace unless there is a table of that name.
* Tables on the local disk work too (`file:` locations), with no keys.

**Writing a query's rows into a table** (`IcebergWrites`) makes one new snapshot:

```groovy
lake.create('shop.daily', query, partitionBy: ['region'])     // a new table with the query's columns
lake.create('shop.events', query, partitionBy: ['day(ts)', 'bucket(16, id)'])     // or by Iceberg's transforms
lake.append('shop.sales', query, parallel: 4)                 // or one that is there
```

* The query runs as `Query.write` runs it (§5v): split into runs of row groups, written side by side, a GROUP BY by one
  writer. Each writer has a Parquet file open for each partition its rows are in, and starts another after `rowsPerFile`.
* **A table can be partitioned by its columns' values or by any of Iceberg's transforms** (year, month, day, hour, bucket,
  truncate). Iceberg's own functions make each row's partition, so a bucket's hash is the one other engines look for.
  Writing 16M rows takes as long by `bucket(8, id)` as by a column of 8 values: about 1.0 s against 0.9.
* **Many files open at once take little memory each.** Days or hours make hundreds of partitions, and Parquet's writer has
  buffers of a megabyte or two for each file (one to compress a page in, one for the stream). The files of one writer share
  their compressors (`ParquetBatchWriter.SharedCodecs`), and a stream's buffer grows with what is written: 28 KB for a new
  file, from 2 MB. The rows themselves are still in memory until their row group is written, so for very many partitions
  with much in each, a lower `parallel` or `rowGroupBytes` helps.
* The files are where the table's location provider puts them, written with the table's keys, and carry the table's
  field ids. Iceberg reads each footer back for the statistics its metadata keeps, so a later query is pruned as one
  over Iceberg's own files is. Then one commit; nothing is seen before it, and if anything fails, the files written go.
* Columns are matched by name and have to have the table's types: a FLOAT isn't written into an INT column, nor a
  DOUBLE into a FLOAT one, without a word. An optional column the query leaves out is NULL; a required one has to be
  there, and a NULL in it is refused as the rows are written.

`IcebergWriteTest` writes through the in-JVM catalog and S3 above and reads back with Iceberg's own reader, which knows
nothing of Xolve: a new partitioned table (each file in its partition, with its columns' bounds, so a query of one region
reads its files only), every transform over every type it takes (each file's rows read back, and their partition made by
Iceberg; NULLs, and moments before 1970), an append to a table with a column left out, rows split across files and writers, an aggregate,
string partitions, and the refusals: a wrong type, a missing column, an unknown one, a NULL in a required column, a key
that may only read, and a commit the catalog refuses, none of which leaves a file behind. Dropping the field ids, the
clean-up, the NULL check or the routing to partitions each makes it fail. `PolarisTest` writes a partitioned table through
Polaris too, one by buckets, deletes rows by value, and a principal that may only read a table is refused an append to it.
`EqualityDeletesTest` compares every cell with Iceberg's reader: rows deleted and added again, keys of several columns with
NULLs, beside position deletes and deletion vectors, by partition, at older snapshots and after schema changes.

<!-- Drawn from docs/img/catalog-keys.json: docs/img/slim-archify.py says how to redraw it -->
<picture>
  <source srcset="docs/img/catalog-keys.svg" media="(prefers-color-scheme: light)">
  <img src="docs/img/catalog-keys-dark.svg" width="880" alt="A catalog's table, read with its own keys. Sign in, once: IcebergCatalog sends Apache Polaris a client id and secret and gets a token. Each query asks for its tables: Xolve SQL asks IcebergCatalog for lake.shop.sales; IcebergCatalog asks Polaris to load it with keys, and Polaris checks the grant first; Polaris returns the metadata and keys for shop/sales, which last an hour or so; IcebergCatalog gives the table's files a file system of their own (PathFileIO, OpenDAL). Read with the table's keys: Xolve SQL reads the files planned, with ranged reads to the object store with this table's key and no other, and gets column chunks back, as batches for the kernels. The store is S3, Google Cloud Storage or Azure. Before they expire: when four fifths of their time has gone, the file system asks IcebergCatalog, which loads the table from Polaris again and gets new keys, or why not; reads under way keep the old ones. Never other keys: a file the keys aren't for is refused, not read with the machine's own keys.">
</picture>

`IcebergCatalogTest` runs against servers in the test's own JVM: an Iceberg REST catalog (Iceberg's own handlers over its
in-memory catalog) that hands out made-up keys for each table, and an S3 that refuses a key that is unknown, expired,
or for another table's files. Without the account a real store needs, it checks that each table reads with its own key,
that keys are renewed while a table is read for longer than they last, that a key that can't be renewed fails with the
catalog's reason, that each query has the table as it is now, and that a client that can't list can still name tables.
`OtherStoresTest` does the same on Google Cloud Storage and Azure, each a server in the test's JVM that wants the token a
catalog gave (GCS's as a bearer token, Azure's SAS signature): tables read and written, tokens renewed, one that may only
read writes nothing, near misses refused before anything is sent (the same container in another account, another container
in the same account, a Blob name for another account, a bucket whose name begins with the table's), and two accounts with a
container of the same name each read as itself. Dropping the account check, the renewal, or the account from a file
system's name each makes it fail. Polaris can only make GCS and Azure tokens with a real account, so those two aren't run
against Polaris itself.
`PolarisTest` does it against Apache Polaris 1.10.0 itself, with RustFS as its S3, both on localhost with made-up keys:
a principal that may read one table reads it and is refused the others, and its keys don't write.

```
polaris-bin-1.10.0/bin/server          # with POLARIS_BOOTSTRAP_CREDENTIALS=POLARIS,root,s3cr3t, and AWS_ACCESS_KEY_ID and so on as RustFS has them
rustfs /tmp/data                       # with RUSTFS_ACCESS_KEY, RUSTFS_SECRET_KEY and RUSTFS_ADDRESS=127.0.0.1:19000, then a bucket xolve-lake
./gradlew :xolve-iceberg:test --tests '*PolarisTest' -Dxolve.polaris=http://127.0.0.1:8181 -Dxolve.polaris.s3=http://127.0.0.1:19000
```

**Not done:** columns of
types the scan doesn't decode (nested and binary ones: left out of SQL tables, refused when
a query reads one), Azure's shared keys (`adls.auth.shared-key`, which a catalog gives rarely; a table with them is
refused), writing in a table's sort order, a limit on the files a write has open, overwriting (an `INSERT OVERWRITE` or a `MERGE`), SQL's `INSERT INTO`, and
Polaris's generic tables (Paimon, Delta, Parquet), for which it hands out no keys.

## 5n. Built: Apache DataFusion Java as a peer engine (`xolve-datafusion/`)

DataFusion Java (`org.apache.datafusion:datafusion-java:56.0.0`, DataFusion 56) runs DataFusion
inside the JVM through JNI, with native libraries for Linux and macOS in the jar, so no Rust
toolchain is needed. Its way in for Java data is `TableProvider`: a schema, and `scan(allocator)`
returning an `ArrowReader`, or `scanWithArgs` with the projection, filters and limit. DataFusion
Java hands the reader's batches to Rust through the C Data Interface, using Arrow Java's JNI
implementation (not §5l's FFM exporter, since it takes readers rather than raw structs).

`XolveTables.register(ctx, name, { -> query })` makes a Xolve query a DataFusion table. It can be a
plain scan (`registerParquet`) or a whole query: filter, arithmetic and GROUP BY, fused, on the GPU
or the CPU. DataFusion plans the SQL and runs what it runs (joins, strings, window functions), and
reads the tables from Xolve. Each scan builds the query afresh, takes only the columns DataFusion
asks for (projection pushdown), and compacts the selected rows of each batch, on raw memory, into
**new** vectors of DataFusion's allocator.

New vectors for every batch, as Arrow's own readers load them: DataFusion Java lends the reader's
buffers to Rust through the C Stream Interface, and DataFusion holds earlier batches (to coalesce
them) while it asks for more, so reusing a reader's vectors would overwrite data DataFusion still
holds. It is the same contract as §5l's, from the other side.

`XolveDataFusionTest` checks DataFusion over Xolve tables against DataFusion reading the same Parquet
files itself: a GROUP BY over a Xolve scan, `LIKE` and `upper()` (which Xolve can't run) over a Xolve
scan, rows out, and a whole Xolve aggregate query joined with a VALUES table inside DataFusion.

**Partitions.** DataFusion Java scans a Java table as one partition: the native side only ever
calls `ExecutionPlan.execute(0, ...)`, and the interface has no way to say there are more. But
DataFusion runs the inputs of a `UNION ALL` as separate partitions, side by side, and pushes
projections and filters through a union into each input. So `XolveTables.register(ctx, name,
query, backend, partitions)` (default: one partition per core, at most one per row group) splits
the row groups of the query's files into partitions of about equal size (by the footers'
uncompressed sizes, largest first into the smallest partition), registers one Xolve table per
partition (`name__xolve_p0`, ...), and makes `name` a `UNION ALL` view over them.
`Query.over(slices)` gives the same query over some row groups of some files, and `ParquetScan`
reads only those row groups. A query ending in a GROUP BY becomes partial aggregates
per partition, merged by the view: SUM and COUNT by SUM, MIN and MAX by themselves, AVG as a SUM
and a COUNT divided at the end, which is how §5i's Beam integration splits aggregates across
workers. `XolvePartitionsTest` checks that DataFusion Java still asks for partition 0 only (when
it learns partitions, that test fails and XolveTables should use them instead), that union inputs
run concurrently, and that partitioned tables and merged aggregates (grouped, global, empty) agree
with one partition and with DataFusion alone.
`rowGroupPartitionsOfOneFile` checks the split (every row group in exactly one partition, never
more partitions than row groups) and results over one file of many row groups.

**Plain scans read only what DataFusion asks for.** A table registered as a plain scan decodes
only the columns DataFusion projects, and those its pushed filters read (`Query.keep(names)`; at
least one column, for `SELECT COUNT(*)`), not every column of the files. And the reader prepares
batches ahead of DataFusion on a producer thread (`XolveTables.readAhead`, default 2), since
DataFusion otherwise waits inside `loadNextBatch` while Xolve decodes.
`./gradlew :xolve-datafusion:scanProfile -Pargs="dir [runs] [batch] [readAhead]"` separates the
costs: the Xolve scan alone, the scan and the reader's copy, the DataFusion query over it, and a
floor (DataFusion over batches made in advance).

Results (`./gradlew :xolve-datafusion:datafusionDemo`, 4M rows in one file of 8 MB row groups,
5 partitions; DataFusion uses every core; the same answers both ways, the transcendental sums
within 1e-6, since Xolve computes in float and DataFusion in double):

| query | DataFusion alone | DataFusion over Xolve |
|---|---|---|
| GROUP BY over a Xolve scan (DataFusion aggregates) | 9–10 ms | 22–29 ms |
| a selective filter pushed into Xolve | 7 ms | 24 ms |
| `LIKE` / `upper()` over a Xolve scan | 9 ms | 22 ms |
| a Xolve aggregate joined to names | 21–28 ms | 42 ms |
| 7 transcendental functions a row, Xolve on the CPU | 30–47 ms | 57 ms |
| 28 transcendental functions a row, Xolve on Metal, 1M-row batches | 104 ms | **57 ms** |

Partitions roughly halve the time over Xolve tables, up to about 4–5 of them; beyond that each
partition opens the file and builds its query, and each Xolve scan already decodes its columns in
parallel, so more partitions mostly compete for the same cores. On the GPU they add little: they
overlap scans, but kernels from every partition share one device (concurrent partitions on the
TornadoVM backend run without problems). The data's layout matters to both engines: with the same
4M rows in 8 smaller files, DataFusion alone takes 68 ms on the heavy query, and Xolve on the GPU
69 ms.

What remains over a plain scan is mostly allocation: fresh vectors for every batch are zeroed by
Arrow's `allocateNew` and then overwritten, and big blocks are mapped and unmapped by the OS (11% of
busy CPU). A pool of buffers that DataFusion returns on release, or decoding straight into the
fresh vectors, would cut it; DataFusion Java's bridge itself is a floor of about 8 ms.

**What this shows.** DataFusion is a fast CPU engine: multi-threaded, vectorized Rust reading
Parquet itself. For plain scans and cheap arithmetic it is the better engine, and a Xolve scan in
front of it costs 2–3.5× DataFusion alone. Xolve earns its place beside DataFusion where it has
something DataFusion doesn't: the GPU, for arithmetic-heavy work, with only results crossing. With
batches sized for the GPU (1M rows: 4 kernel launches instead of 62), DataFusion over Xolve is
1.8× faster than DataFusion alone on the heavy query. The division of labour is the same as
everywhere in Xolve: it fuses and offloads the numeric core, the host engine (here DataFusion)
does everything else, and the fewer rows cross between them, the better.

**Who runs a table.** So `XolveTables.register` hands DataFusion a table Xolve wouldn't be faster for, as the Spark
rule leaves Spark the work below `spark.xolve.minCost`. It builds the query's plan without running it (as `explain`
does) and asks the backend where each kernel would go: by its cost per row, as for any query, and whether its
functions may drift on the device. If none would run on the device, DataFusion reads the files itself
(`registerParquet`), and a query with steps becomes a view over them, written as DataFusion SQL by
`DataFusionSql`: filters, projections and a GROUP BY with SUM, COUNT, AVG, MIN and MAX, over numbers,
arithmetic (a quotient in double, NULL when dividing by zero, as Xolve's), comparisons, AND, OR, NOT, IS NULL,
CASE, casts and the math functions both have. Xolve keeps a table, and says why, when a kernel would run on the
device, when DataFusion has no SQL for a step (`ROUND`, a standard deviation, a model, strings computed from
strings), and when DataFusion can't read the files as Xolve does (ORC, parts of files, an object store with a
catalog's keys). `XolveTables.decisions` has each table's reason; `XolveTables.handBack = false`
(`-Dxolve.datafusion.handBack=false`) makes every table Xolve's, as asked, which is how the tables above were
measured. `HandBackTest` checks the views against Xolve's own answers, and each case of keeping a table.

On Metal (4M rows, one file of five row groups, best of 5), the plain scan and the revenue query go to DataFusion,
and the four queries over them take 8 to 17 ms, no more than DataFusion alone's 8 to 31, where Xolve's tables took 22 to 42;
the heavy query stays with Xolve, on the GPU: 66 to 73 ms against DataFusion alone's 112 to 113 (one partition,
best of 10), 1.5 to 1.7 times as fast. Its sines and cosines go to the device only with `-Dxolve.allowDrift=true`,
since Xolve keeps functions whose device results may drift off the device unless that is allowed (§4).

**Filter pushdown.** `supportsFiltersPushdown` receives DataFusion's filters as protobuf
`LogicalExprNode`s; `DataFusionFilters` translates what Xolve can evaluate into Xolve's IR, and the
scan adds it as a filter step, fused into Xolve's kernels before any row crosses. Translated:
INT/FLOAT/DOUBLE columns, numeric literals, comparisons, AND/OR/NOT, IS [NOT] NULL, BETWEEN, IN
lists, floating point + - * /, negation, safe numeric casts. Left to DataFusion: strings, LIKE,
functions (Rust's and Java's math libraries may differ in the last bit near a boundary), CASE,
integer arithmetic (overflow rules), and filters on a table whose Xolve query ends in a GROUP BY.

Pushed filters are reported **INEXACT**, so DataFusion re-checks every row it receives. That is
only safe if Xolve never drops a row DataFusion would keep, and the engines order floats
differently: Arrow's comparison kernels use IEEE *total order* (NaN above everything and equal to
itself, -0.0 below 0.0), Xolve's kernels IEEE comparisons. So every float comparison is pushed
as a superset, `(a op b) OR a != a OR b != b OR (a = 0 AND b = 0)`, which DataFusion narrows to
its own answer, and NOT / NOT BETWEEN / NOT IN are pushed only over exact (integer and null)
predicates, since the NOT of a superset is a subset. `pushedFiltersAreSafeForNaNAndSignedZero`
checks 15 filters against DataFusion alone on data full of NaN, ±0.0, ±∞ and NULLs;
`withoutTheWideningSomeAnswersWouldBeWrong` turns the widening off and shows the answers change.

What it buys: `price > 90 AND qty BETWEEN 5 AND 8` hands DataFusion 399,177 rows instead of
4,000,000, but is measurably no faster than without pushdown. Handing rows over is cheap (the
buffers are lent, not copied); the floor is Xolve's scan, and pushdown adds a filter kernel to it.
Pushdown pays where what DataFusion does next with each row is expensive (joins, strings, sorts),
and it is what lets a Xolve table carry DataFusion's filters into a fused GPU query.

A GROUP BY with a variance, a standard deviation or a sketch is computed in one partition, since their parts can't be
added up: with a sketch's, four partitions would give four times the distinct count.

**Not done:** real partitions once DataFusion Java supports them, partitions finer than a row
group (page ranges), choosing GPU batch sizes automatically (per-backend batch sizes are roadmap item 2), and the
other direction (DataFusion's results into Xolve).

## 5o. Built: analytics and AI in one query (fraud scoring)

Velox's pitch is that analytics and AI workloads shouldn't each rebuild execution. This demo puts
a trained neural network and the analytics around it in **one** Xolve step, the same step under
every front end.

**The model is an expression.** `FraudModel` is a small network: seven features computed from the
columns (log amount, log distance, merchant risk, the hour on a circle, log transactions in the last
24 hours, log account age), one hidden layer of 12 `tanh` units, a sigmoid output; 109 weights.
Feature standardization is folded into the first layer, so the score is one arithmetic expression:
`sigmoid(c + Σ v_j · tanh(b_j + Σ w_ij · f_i))`. Compiled into Xolve's IR (`FraudModel.expr()`), it
fuses with the filter, the features and the GROUP BY into one generated kernel, on the GPU or the
CPU, and the kernel generator computes each feature once although the network uses it 12 times.
Rendered as SQL (`FraudModel.byRegionSql`), it runs in any SQL engine, which is how it is checked
against each engine running it alone. Compiling models into query expressions is an established
technique (Microsoft's Hummingbird does it for tree ensembles); it suits small, dense models,
which is what most per-row scoring in data pipelines is. Big models stay in jitNN (§5c) or jitLLM.

**The data and the training.** `TransactionData` writes synthetic card transactions whose fraud
label follows a known, nonlinear rule: large amounts far from home, risky merchants, a night
window, bursts of transactions, new accounts, the interaction of amount and distance, card testing
(bursts of tiny amounts), and a regional effect. `FraudModelTrainer` (`./gradlew trainFraudModel`)
trains the network in plain Groovy with Adam (400K rows, 8 epochs, 2 s, deterministic) and writes
`src/main/resources/xolve/ai/fraud-mlp.json`. Held-out AUC **0.889**, against 0.863 for
logistic regression on the same features and 0.901 for the best possible (scoring by the true
probability): the hidden layer earns its place.

**The question.** Per region: transactions, money, the frauds the model expects (the sum of the
scores) and the money it puts at risk (the sum of amount × score). `fraudDemo` also shows the
actual frauds from the labels next to the expected ones, and that comparison finds the model's
blind spot: in one region the labels show about 50% more fraud than the model expects, because
the generator gives that region extra risk and the model has no region feature. Comparing a
model's expectations with outcomes, segment by segment, is the everyday analytics of deployed
models; here it is the same query.

**The same model in every engine, each checked against that engine alone:**

| front end | test | what runs in Xolve | typing |
|---|---|---|---|
| Groovy DSL | `FraudScoringTest` | filter, features, network and GROUP BY in one `FusedAggregate` (CPU and GPU) | float |
| Xolve SQL (Calcite) | `XolveSqlFraudScoringTest` | filter, features and network in one kernel; a hash aggregate after it | double |
| Spark (Xolve rule) | `SparkFraudScoringTest` | filter, features and network as one stage, with Xolve's scan or over Spark's | double |
| DataFusion | `DataFusionFraudScoringTest` | the whole DSL query as a table; DataFusion joins region names and ranks | float |
| Flink SQL (accelerator SPI) | `FlinkFraudScoringTest` | the Calc with filter, features and network, on Xolve's CPU backend | double |
| Beam (Direct, Flink, Spark runners) | `BeamFraudScoringTest` | `XolveRead`: per file, everything up to partial aggregates; Beam merges 8 rows a file | double |

What each engine needs for the model to fuse:
* **Spark:** Spark's `LN` is NULL for x ≤ 0 where `java.lang.Math` gives NaN or -∞, so it is
  translated as `CASE WHEN x > 0 THEN ln(x) END`, which is Spark's semantics exactly (NaN is above 0
  in Spark's total order, so `ln(NaN)` is NaN in both).
* **Spark:** Catalyst's CollapseProject won't merge the network's projection into the features'
  (Spark would evaluate each feature 12 times), so the rule collapses a Project over a Project
  itself before offering it to Xolve, whose kernels compute common subexpressions once. If Xolve
  refuses the collapsed stage the plan is left as it was.
* **Xolve SQL:** Calcite's ProjectMerge stops at a "bloat" of 100 for the same reason, so Xolve
  lifts the limit, and `TANH` (a library function in Calcite) is in the operator table.
* **Flink:** the accelerator planner merges the Calcs itself (so its own generated code evaluates
  `LN` 96 times and `TANH` 24 times a row: each feature again for every hidden unit, the network
  again for `amount × score`; Xolve's kernel evaluates 4 and 12). EXPLAIN's "GPU Offload" section
  says why a Calc stays on the CPU, and three settings matter: (1) on a device without fp64 the
  provider declines DOUBLE work, so `-Dxolve.flink.backend=cpu` accepts what Xolve translates and
  runs it on Xolve's CPU backend;
  (2) the planner offers EXP, LN, TANH... only under `table.exec.accelerator.approximate-projections`,
  a cluster-operator policy (on Xolve's CPU backend they are `java.lang.Math`, as in Flink, so
  nothing is given up there); (3) the fork's IR has no cast from INT to FLOAT, so for Flink the INT
  columns are cast to DOUBLE (`FraudModel.byRegionSql(table, 'FLOAT', 'DOUBLE')`), which COS, SIN
  and LN compute in anyway. Flink reads CSV here: the fork was built without the Parquet format.
* **Beam:** nothing to change. `XolveRead` already splits a GROUP BY into per-file partial
  aggregates merged by `Combine.perKey`, and Beam's Calcite knows `TANH`, so Beam SQL alone is the
  check on every runner.

**Float and double.** SQL types `LN`, `EXP`, `COS` and `TANH` as `DOUBLE`, so through SQL the
network computes in double, as Calcite and Spark do. That is correct, but the fused aggregate is
float-only and Metal has no fp64, so on this Mac the SQL path runs on the CPU, and the GPU path is
the DSL's (or DataFusion over a DSL table), in float, within 1e-6 of double. A float math dialect
for SQL, or fp64 kernels on CUDA, would close that gap.

**Against the alternatives.** `./gradlew fraudDemo` times the fused query on the CPU and GPU
backends against a per-row model call in the JVM (Xolve scans; a Java function scores each row, as
a scoring UDF in an engine would). `./gradlew :xolve-flight:fraudPythonDemo` times three Python
paths over the same files: Python alone (pyarrow, numpy in float32, pandas), Xolve exporting the
model's inputs over Arrow Flight to numpy and pandas, and Xolve doing it all with Python receiving
eight rows. Every path is checked to give the same per-region answers.

| 4M transactions (Apple M-series, Metal), best of 5 | time | rows/s |
|---|---|---|
| **Xolve, one fused query, GPU, 1M-row batches** | **85 ms** | 47M |
| Xolve, one fused query, GPU, 64K-row batches | 97 ms | 41M |
| Python does it all (pyarrow, numpy float32, pandas) | 301–313 ms | 13M |
| Xolve, one fused query, CPU (default 64K-row batches; 170–190 ms with 1M-row batches, §5t) | 369 ms | 11M |
| Xolve exports the inputs over Flight, numpy scores, pandas groups | 378–384 ms | 10M |
| Xolve does it all through SQL (double, CPU), 8 rows over Flight | 731 ms | 5.5M |
| Xolve scans, the model called per row in Java (a scoring UDF) | 1,636–1,745 ms | 2.4M |

**On an Intel GPU** (Windows, OpenCL, fp64; `fraudDemo -PtornadoDriver=opencl`, 4M transactions):
the model's TANH and EXP run on the device, because a model's expressions are allowed to drift
(§4), and the per-region answers are the same from every path. In one run on a machine with light
background load, the fused query took 153 ms on the GPU, against 870 ms on that machine's CPU and
2,182 ms calling the model per row (best of 5). The timings are indicative only.

**What it shows.** On the GPU, scoring and analytics in one fused query is 3.5× faster than
vectorized numpy over the same files and 20× faster than calling the model per row in the JVM,
which is how JVM engines usually run a model (a UDF). On the CPU, with the default 64K-row batches,
Xolve's fused query is about as fast as numpy, whose matrix products use every core; with 1M-row
batches it takes 170–190 ms, faster than numpy (§5t's batch-size sweep). Exporting the inputs to Python costs little
over Flight (about 80 ms for 4M rows of 7 columns), so "export and score in Python" is a fair
architecture; what it can't do is use the GPU without a second runtime, and the model then lives
in another language and process from the pipeline. The SQL path is the slowest of Xolve's: in
double, on the CPU, with a separate aggregate (see "Float and double" above).

**In Flink and Beam** (`flinkFraudDemo`, `beamFraudDemo`; 4M transactions, best of 3, Xolve's CPU
backend, double, as SQL types it):

| engine | alone | with Xolve | answers |
|---|---|---|---|
| Flink SQL, parallelism 1, CSV | 8,348 ms | **3,426 ms** (2.4×; 458 ms a run in Xolve's kernel) | the same |
| Beam, Direct runner | 64,207 ms | **521 ms** | the same up to Beam's float sums |
| Beam, Flink runner | 34,334 ms | **1,120 ms** | the same |
| Beam, Spark runner | 9,281 ms | **553 ms** | the same up to Beam's float sums |

In Flink, the gain is mostly common subexpressions: Flink's merged Calc evaluates `LN` 96 times
and `TANH` 24 times a row, Xolve's kernel 4 and 12. The rest of the Flink job is CSV parsing and
row staging, as in §5b. In Beam, Beam SQL alone evaluates the model row by row through Calcite's
generated code and Beam's row machinery; `XolveRead` hands each worker a file and gets back 8
partial rows. Beam SQL types `SUM(amount)` and `SUM(amount * score)` as FLOAT and adds in single
precision, so over millions of rows its own totals drift, differently per runner (1,541,207.9 on
the Direct runner and 1,541,089.8 on Spark for a total whose double value is 1,541,231.3, which is
Xolve's answer and the per-row reference's); the demo reports agreement up to that.

A kernel computing in double can't run on Metal (no fp64). `TornadoBackend` checks for fp64 up
front, as the Spark planner does, and remembers kernels the device failed, so such a kernel goes
straight to the CPU, reported once, rather than failing to compile on every query.

## 5p. Built: Apache OpenDAL for object stores (`xolve-opendal/`)

Xolve reads without Hadoop (the scan uses `PlainParquetConfiguration`), and Hadoop's s3a or gcs
connectors, the usual JVM route to S3 or GCS, would bring that dependency tree back. Apache OpenDAL
is the Hadoop-free route, and an Apache
project too: one Rust core, with a Java binding over JNI (`org.apache.opendal:opendal:0.51.0`, plus a
jar of native code per platform, which the build picks like os-maven-plugin's classifiers).

**An NIO file system, not a rewrite.** Xolve passes data files around as `java.nio.file.Path`
everywhere: queries, the scan, partition splits, Xolve SQL tables, DataFusion tables, Beam workers,
Iceberg. So `xolve-opendal` is a `FileSystemProvider` over OpenDAL, and an object store works
wherever a `Path` does: `Query.parquet(Path.of(URI.create('s3://bucket/sales/')))`. It's the
standard JVM way (Google's GCS connector and AWS's S3 NIO provider work like this), and nothing in
it is Xolve-specific.

* One provider per URI scheme: `s3`, `gs`, `azblob`, `memory` (tests), and `opendalfs` (the local
  disk through OpenDAL's fs service: the same code path as a store); one file system per bucket;
  one OpenDAL operator per file system, with OpenDAL's retry layer.
* Configuration: the bucket from the URI, then system properties `xolve.opendal.<scheme>.<key>`,
  then the env map of `FileSystems.newFileSystem(uri, env)`; the keys are OpenDAL's service options.
  Credentials can also come from where OpenDAL looks itself (for S3: the AWS variables and profiles).
* Directories are prefixes; listing, size and existence are OpenDAL's `list` and `stat`; reads are
  ranged reads; writes stream to one object.

**In core:** `XolvePaths.of(String)` makes a Path from a URI with a scheme or a local
path (and finds providers through the thread's class loader when an engine's workers have their
own), `XolvePaths.string(Path)` turns it back; `PathInputFiles.inputFile(Path)` gives Parquet a
ranged-read `InputFile` for any NIO path (local files keep Parquet's own `LocalInputFile`). The
scan, Xolve SQL's tables, Iceberg's schema read, `XolveRead` (workers get file names as strings)
and the Flight server use them.

**Reading an object store well.**
* big reads go as asked: Parquet reads a column chunk, or adjacent ones, in one call, so a query
  reads only its columns;
* small reads (a page header, a footer's length) round up to 64 KB (`xolve.opendal.readAhead`):
  tiny requests are what costs on a store;
* a read near the end of a file takes its last 64 KB in one request (the footer's length is in the
  last 8 bytes, the footer just before it), and the file system caches those tails by name and size:
  planning, the fused aggregate's key ranges and the scan each open a file, and only the first open
  pays (without the cache, a narrow query reads more bytes than the files hold).

**Tests.** `OpenDalTest` uploads the test data with `Files.copy` to OpenDAL's memory service and,
through its fs service, to a local directory; the fraud-scoring query, a sales query and a Xolve SQL
query with strings give exactly the same rows as from local files, row groups (for partitions)
included, and 2 of 7 columns read less than half the bytes. `S3Test` does the same over the S3
protocol against a local server, `-Dxolve.s3.endpoint=http://127.0.0.1:9000` (SeaweedFS in Docker:
`docker run -d -p 127.0.0.1:9000:8333 chrislusf/seaweedfs server -s3`). It passes dummy credentials and turns OpenDAL's own credential lookup off, so no
real AWS credentials are picked up. Reading 2 columns of 2 files took 2 ranged reads, 175 KB of
393 KB.

**Not done:** performance against a real store (a local server has no latency to hide; with a
cloud free tier, the next steps are measuring and then fetching column chunks in parallel through
OpenDAL's async operator, and more row groups ahead), Spark (it lists files through Hadoop, so an
s3a path needs Hadoop's connector before Xolve sees it), and Iceberg tables on a store (Iceberg's
own `FileIO`).

## 5q. Built: Apache ORC through ORC's Java library (`xolve-orc/`)

As with DataFusion (§5n), the first step uses the project's own Java library rather than a new
decoder: `org.apache.orc:orc-core:2.3.1`, through Hadoop's shaded client (as xolve-iceberg), with
`hive-storage-api` (its vectorized batches) and protobuf (its metadata), which orc-core expects to be
provided.

**A file format under Query.** Core has a `ScanFormat` (a name, a file extension, opening a scan
of some files' columns and units, and the size of each unit) and a `Scan` (an operator that can give
an INT column's min/max from statistics, which the fused aggregate uses for dense keys). Parquet is
`ParquetFormat`, the default; `Query.files(format, paths)` makes a query over any format's files,
and `Query.over(...)`, the fused aggregate and DataFusion's partition split work from the format.
So `OrcFormat.query('/data/sales')` takes everything built on Query: generated, fused kernels on the
GPU or the CPU, partitions (ORC's stripes are the units, as Parquet's row groups are), DataFusion
tables, the fraud model (`FraudModel.byRegionQueryOver(OrcFormat.query(dir))`).

**`OrcScan`** reads only the requested columns (ORC's include list) and only the selected stripes
(runs of consecutive stripes as ORC byte ranges), decodes with ORC's `RecordReader` into a
`VectorizedRowBatch`, and copies each batch into Xolve's device-visible columns: INT, BIGINT, FLOAT (ORC
keeps floats as doubles in its vectors; narrowing them back is exact), DOUBLE, STRING, DATE and TIMESTAMP, with NULLs
and repeated values. That is one copy more than the Parquet scan, which decodes pages straight into
those columns. `intRange` comes from the stripes' statistics.

**Dates and times.** ORC keeps a TIMESTAMP with its writer's time zone, so that readers elsewhere can show the same
date and time. Xolve reads in UTC, where no hour is skipped or repeated, and gets what was written whatever
the two zones are; it writes in UTC too. Files from writers on the old calendar, Julian before 1582 (Hive's), are converted, so a
date keeps its year, month and day. A filter that compares a DATE skips stripes and row groups; one on a TIMESTAMP
doesn't yet. A TIMESTAMP finer than a microsecond stops the query, and TIMESTAMP_INSTANT, which is a moment
rather than a date and time, is left out of SQL tables. `OrcTimesTest` checks this against ORC's own
writer and reader in five time zones, against Calcite and against the same rows as Parquet.

**Tests** (`OrcTest`): the sales and transaction data written as Parquet and as ORC (`OrcData`, the
same rows from the same seeds); a fused GROUP BY, rows with strings and NULLs, a global aggregate
over a nullable column, and the fraud model by region give the same answers from both (counts
exactly, float sums within 1e-5: the Parquet scan fills a batch across files and ORC's reader stops
at each file's end, so the kernel adds float partial sums in a different order); the fraud model
over ORC is one `FusedAggregate` over an `OrcScan`; and each stripe read on its own adds up to the
whole.

**SQL over ORC.** Xolve SQL's tables are `FileTable`s: files of one format, with the row type
and row count from the format's metadata, Xolve's scan from the format, and a row-at-a-time scan
(through the same format) for Calcite's own execution, the oracle. `ParquetTable` takes its metadata
from Parquet footers, as before; `OrcTable` (in xolve-orc) from ORC's schema and file metadata
(every ORC column is nullable). `new XolveSql().table('sales', new OrcTable(dir))` plans as it does
over Parquet. `OrcSqlTest` runs ten queries (NULLs and three-valued logic, CASE, functions, fused and
global aggregates, HAVING, ORDER BY with LIMIT, strings) and the fraud model's SQL over an ORC table,
against Calcite's own execution over the same table and against Xolve SQL over the same rows as
Parquet; refusals are unchanged. The Wayang bridge refuses non-Parquet tables (Wayang reads with its
own Parquet source).

**ORC's own filter pushdown.** A scan can take a query's leading filter as a hint
(`FilterableScan`; the query still applies the filter to every row returned). `OrcFilters` turns it
into an ORC `SearchArgument`, and ORC's reader skips stripes and row groups (10,000 rows each by
default) whose statistics rule it out. ORC returns every row of what it keeps, so the search
argument must keep a superset of what the filter selects, never less:
* literals are passed as Xolve compares them: a FLOAT column against 0.1 is compared with the float
  nearest 0.1, not the double; an INT column against an INT literal, or an integral float literal
  below 2^24 (exact in float, and rounding keeps order, so the float comparison selects the same
  rows as the exact one);
* within an AND, what translates is pushed; an OR only whole;
* NOT and != only over exact predicates (INT comparisons, null checks). Xolve's `x > c`, `x < c` and
  `x = c` are false for NaN, so skipping a group on its other values is safe; `NOT (x < c)` and
  `x != c` are true for NaN, and statistics that leave NaN out could skip those rows. Spark's
  total-order comparisons (NaN above everything) aren't pushed at all.

`OrcPushdownTest`: on data ordered by id, `id < 5000`, `id >= 45000 AND price > 10`, an OR, a NOT and a
range decode one or two of five row groups instead of all, with the same rows as without the search
argument; through Xolve SQL over an ORC table too. On a file built to trip up float statistics (row
groups of zeros and -0.0, of values below 1, of NaN mixed in, of NULLs), sixteen filters (`!=`,
NOT, IS NULL, column against column...) give the same rows with and without it. That file also
shows how ORC treats NaN: it doesn't prune a float column in a row group holding NaN at all, so of
its five groups only the one without NaN could be skipped (`x < -100` decoded 40,000 of 50,000 rows).
`-Dxolve.orc.sarg=false` turns it off.

**Not done:** ORC on object stores (ORC reads through Hadoop's FileSystem, so OpenDAL paths would need a
Hadoop FileSystem adapter), DECIMAL, skipping stripes by a TIMESTAMP, timing against Parquet, and a decoder writing straight into Xolve's
columns.

## 5r. Built: Apache DolphinScheduler runs Xolve workflows (`xolve-dolphinscheduler/`)

DolphinScheduler (Java, an Apache top-level project) is the second scheduler beside Airflow (§6).
Like Airflow it launches jobs and never touches batches, so the integration is ordinary tasks, not a
plugin: the fraud-scoring workflow (§5o) as three **Shell tasks**, each a Xolve job in its own JVM.

| task | does | passes on |
|---|---|---|
| generate | writes 1M transactions as Parquet (atomically, as the Airflow job) | `transactions`, `rows` |
| score | the fraud network and the per-region analytics in one fused query | `scores`, `expected_frauds` |
| report | expected frauds against the labels, per region; fails if the model is far off | `labelled_frauds` |

**Parameters** pass the DolphinScheduler way (Airflow's XCom): a job prints
`${setValue(name=value)}`, the task declares `name` as an OUT parameter, and DolphinScheduler adds it
to the workflow's variable pool. Paths and numbers pass, never batches: each task is its own JVM, so
a task should be a whole Xolve query, as with Airflow. In 3.4 a downstream task must also
**declare** each parameter it reads (direction IN): otherwise the value is in its variable pool,
but `${transactions}` in its script stays empty.

**Defined through the REST API**, so it is reproducible (`DolphinSchedulerDemo`): log in, create or
reuse a project, define the workflow (tasks, relations, layout; an earlier definition of the same
name is taken offline and replaced), release it, start it, wait, and read each task's state and log.
`FraudJobTest` runs the three steps without a scheduler; `DolphinSchedulerTest` runs the workflow
in a server (`-Dxolve.dolphinscheduler=http://127.0.0.1:12345`) and checks the parameters reached
each task and the fused query ran.

**Setup** (`apache/dolphinscheduler-standalone-server:3.4.3`, about 2 GB): its image runs Java 8,
and Xolve needs 21, so the tasks use a Linux Java 21 mounted into the container (Eclipse Temurin
21, checksum-verified); `./gradlew :xolve-dolphinscheduler:jobDist` collects the job's jars:

```
docker run -d --name xolve-dolphinscheduler -p 127.0.0.1:12345:12345 \
  -v $PWD/xolve-dolphinscheduler/build/xolve-job/lib:/opt/xolve/lib:ro \
  -v <linux jdk 21>:/opt/jdk21:ro -v $PWD/xolve-dolphinscheduler/build/data:/data/xolve \
  apache/dolphinscheduler-standalone-server:3.4.3
./gradlew :xolve-dolphinscheduler:dolphinDemo
```

![A DolphinScheduler run of the fraud workflow, and the score task's log with Xolve's plan](docs/img/dolphinscheduler-workflow.png)

Build the jars before starting the container: `jobDist` replaces the directory, and a running
container's bind mount keeps pointing at the old one (the tasks then can't find `FraudJob`). The
job's jars carry one SLF4J provider (slf4j-nop); with slf4j-simple too, every task's log began with
SLF4J's multiple-providers warning.

The workflow ran in about 4 s (each task a second or two, mostly JVM start-up; the fused query
scores 1M transactions in about 1 s on the container's CPU), with the same per-region answers as
`fraudDemo` and the same blind spot (islands: 44% more fraud than the model expects). Containers
under colima can't reach the Mac's GPU, so the tasks use Xolve's CPU backend.

**Not done:** a native "Xolve" task type. DolphinScheduler has a task plugin SPI, but in 3.x each
task type's form in the workflow editor is in its Vue front end, so a real task type (a query or SQL
instead of a command line) means changing DolphinScheduler's UI: a conversation with its PMC, as the
Flink accelerator SPI is with Flink's.

## 5s. Built: Arrow Flight SQL, and an Apache Superset dashboard over Xolve

**Flight SQL** (`XolveFlightSqlServer`, Arrow Java's `flight-sql` 20.0.0). §5j's Flight service
takes SQL as a flight's command, which pyarrow can use but SQL tools can't. Arrow Flight SQL is the
standard protocol SQL tools speak over Flight: ADBC (Apache Arrow's database connectivity, for
Python, Go, C...), the Flight SQL JDBC driver, DBeaver. The server builds on Arrow's
`BasicFlightSqlProducer` and §5j's engine (the same planning and streaming, refactored out):
* statements and prepared statements (the handle is the SQL; parameters typed by Calcite and bound
  over DoPut since §5zk), planned when a client
  asks for the flight's info, so a query Xolve can't run fails there, with Xolve's reason;
* metadata: one catalog `xolve` with one schema `main` holding the tables (with their Arrow schemas
  when asked), table types, and SQL info (server name, read-only, no transactions, `"` quoting).
  Tables stay unqualified in SQL; the catalog and schema are there because clients that list tables
  from the catalogs down (ADBC's `get_objects`) need them;
* endpoints without a location ("the server you asked"), so it works whatever name a client uses
  to reach it, from another container too; `log=true` prints each query with Xolve's plan.

`XolveFlightSqlTest` checks it with Arrow's own Flight SQL client (statements, prepared statements,
tables with schemas and filters, catalogs, SQL info, a refusal with its reason).

**From Python, and so Superset.** Superset reaches databases through SQLAlchemy, so
`xolve-sqlalchemy` (in `xolve-flight/python/`) is a small SQLAlchemy dialect over ADBC's Flight SQL
driver: `xolve://host:32010`, tables and columns from Flight SQL's metadata, no transactions, every
identifier quoted (Calcite reserves more words than SQLAlchemy knows, and Superset labels a
COUNT(*) metric `count`), a ping through ADBC's `get_info`, which runs no query, and a Superset engine spec
that names Xolve and its limits (equi-joins on integer and string keys) and writes its time grains, from a second to a year, as `XOLVE_DATE_TRUNC` (§5zm). `./gradlew
:xolve-flight:flightSqlPythonCheck` runs ADBC, SQLAlchemy's inspection and a Superset-shaped query
(a GROUP BY over a virtual dataset's subquery, quoted aliases, ORDER BY, LIMIT), and timestamps by the hour from a
`datetime` parameter, against pandas.

<!-- Drawn from docs/img/dashboard-query.json: docs/img/slim-archify.py says how to redraw it -->
<picture>
  <source srcset="docs/img/dashboard-query.svg" media="(prefers-color-scheme: light)">
  <img src="docs/img/dashboard-query-dark.svg" width="880" alt="A dashboard's query, in two parts. Can it run? Superset sends a chart's SQL to the Python client (SQLAlchemy and ADBC), which asks Flight SQL for the query's info; Xolve SQL plans it with Calcite and returns a plan, or why not; the client gets a schema and a ticket. Run it: the client sends the ticket, Xolve SQL plans and runs the query, the kernels (CPU or GPU) scan, filter and group, the groups are sorted and limited, and Arrow batches go back to the client, which gives Superset rows to draw.">
</picture>

*A query Xolve can't run is refused in the first part, with the reason, before anything is read. It is planned again for the ticket, since the server keeps nothing between the two.*

**The dashboard** (Superset 6.1.0 in Docker; `SupersetDemo` defines it through Superset's REST
API, `./gradlew :xolve-flight:supersetDemo`): a database (`xolve://host.lima.internal:32010`: the
Flight SQL service runs on the Mac, bound to localhost, and colima's host gateway reaches it), a
virtual dataset `fraud_scores` holding the fraud model's per-row scoring SQL (§5o), metrics over it
(transactions, expected and actual frauds, amount at risk, model and actual fraud rates), and four
charts: expected against actual frauds by region, the amount at risk, the fraud rate by hour (model
and labels), and a table. Each chart's data, as Superset computes it over 4M transactions, matches
Xolve running the same aggregation directly (within 1e-7), in about a second a chart. Superset's
GROUP BY over the model's view is one Xolve plan: scan, `amount > 0`, the features and the network
in one projection kernel, the GROUP BY; only the ORDER BY and LIMIT after it run on the host. The
charts show what the analytics are for: fraud at night around 8% (model) and 9% (labels) against
2% by day, and the region the model under-predicts (islands: 11,618 expected, 16,811 labelled).

![The Superset dashboard over Xolve: expected and actual frauds by region, the amount at risk, the fraud rate by hour (model and labels), and a table by region](docs/img/superset-fraud-dashboard.png)

Setup:

```
./gradlew :xolve-flight:flightSqlServer -Pcpu -Pargs="host=127.0.0.1 port=32010 backend=cpu tx=$PWD/build/fraud-1000000-4"
docker run -d --name xolve-superset -p 127.0.0.1:8088:8088 -e SUPERSET_SECRET_KEY=<random> \
  -v $PWD/xolve-flight/python/xolve-sqlalchemy:/opt/xolve-sqlalchemy:ro apache/superset:6.1.0
docker exec -u root xolve-superset sh -c 'cp -r /opt/xolve-sqlalchemy /tmp/x && uv pip install --python /app/.venv/bin/python adbc-driver-flightsql /tmp/x'
docker exec xolve-superset sh -c 'superset db upgrade && superset fab create-admin --username admin --firstname X --lastname D \
  --email admin@example.invalid --password <password> && superset init' && docker restart xolve-superset
./gradlew :xolve-flight:supersetDemo -Pargs="data=$PWD/build/fraud-1000000-4 password=<password>"
```

The SQL path computes in double (§5o, "Float and double"), so on the Mac it runs on the CPU. **Not
done:** a Superset chart over a time column (the grains' SQL is tested, but not from Superset itself), a dashboard over joined datasets (the
joins themselves run, §5h), parameters in prepared statements, and Flight SQL's JDBC driver and DBeaver, which should
work and haven't been tried.

## 5t. Built: Xolve in Jupyter notebooks (groovy-jupyter)

[groovy-jupyter](https://github.com/paulk-asert/groovy-jupyter) is a Jupyter kernel for Groovy
(Groovy 6, JDK 25) that renders a `List` of `Map`s, which is what a Xolve query returns, as an HTML
table. `notebooks/xolve-tour.ipynb` is a tour on it: a DSL query written with closures (§5zb;
`notebookLib` brings the `xolve-groovy` jar, and its transform applies to cells compiled after the
jars are added) and its plan, SQL through Calcite
(and a refusal, with its reason), and the fraud model (§5o) by region, with an SVG chart of expected
against actual frauds. It is committed with its outputs, executed headless by Jupyter's nbconvert:

```
./gradlew :xolve-sql:notebookLib      # build/notebook-lib: the jars the notebook adds to its session
uv venv build/jupyter-venv && uv pip install --python build/jupyter-venv/bin/python nbconvert nbclient jupyter_client
cd notebooks && ../build/jupyter-venv/bin/jupyter nbconvert --to notebook --execute --inplace \
    --ExecutePreprocessor.kernel_name=groovy xolve-tour.ipynb
```

Xolve isn't on Maven Central (`./gradlew publishToMavenLocal` puts it in `~/.m2`, see
`gradle/publishing.gradle`), so the first cell adds its jars to the session's class loader (as
groovy-jupyter's jitNN notebooks do for jitNN). Two things the jar set needs: TornadoVM's `jdk22plus` API jar instead of `jdk21` (the jdk21 jars are compiled with Java 21's
preview features, which Java 25 won't load; the core, compiled for 21, runs on 25, as in §5c), and
SLF4J (the kernel has it, but doesn't share it with notebook sessions). The kernel brings Groovy
itself.

**On the GPU** (`notebooks/xolve-tour-gpu.ipynb`): `./gradlew :xolve-sql:notebookLibGpu` adds
TornadoVM's runtime, its compiler and the platform's driver (`jdk22plus` builds; Metal here,
`-PtornadoDriver=opencl|cuda` elsewhere) in `build/notebook-lib-gpu`, and the notebook adds both
sets to its session. The kernel's existing JVM flags were enough. The fraud query (§5o) over 4M
transactions, best of 3, in the notebook, both with 1M-row batches: **60 ms on the Apple M4 Pro's
GPU** (Metal, the fused aggregate "on tornado") against 187 ms on all CPU cores, the same counts and
sums within 1.8e-6 (on a machine doing other things, runs vary: 50–86 ms and 171–244 ms). The
notebook's chart sweeps the batch size: the CPU gains from big batches too, not only the GPU:

| batch | CPU, all cores | GPU (Metal) |
|---|---|---|
| 64K rows (Xolve's default) | 350 ms | 101 ms |
| 256K rows | 182 ms | 70 ms |
| 1M rows | 171 ms | 50 ms |

Like for like (the same batch size), the GPU is about 3× faster than all the CPU's cores; §5o's CPU
figure (369 ms) uses the default batches. The fixed cost per batch is on both sides (a kernel launch on the GPU;
scheduling the cores and combining partial sums on the CPU), and 64K rows is a poor default for a
query this heavy on either.

**The Groovy shell.** The same jars work in Groovy 6's `groovysh`: `/classloader --add=build/notebook-lib`
adds them to the session, and `/img` draws a chart in the terminal.
[EXAMPLES.md](EXAMPLES.md#the-groovy-shell-with-charts-inline) has a session that scores 4M transactions
on the CPU and charts the result with XChart.

**Charts.** The notebooks draw their charts as SVG. groovy-jupyter 0.2 also attaches a 2x PNG copy
of each (`SvgFallbackRenderer`), which front ends that don't render SVG, such as IntelliJ's notebook
viewer, and untrusted notebooks in JupyterLab show instead; the notebooks were run on it.

Both notebooks are committed with their outputs; `docs/img/xolve-notebook-cpu.png` and
`xolve-notebook-gpu.png` are pictures of them, taken from nbconvert's HTML export with headless
Chrome at 2x.

## 5u. Built: broadcast hash joins, fused into the kernels

Velox's operator list starts with joins. Xolve's is the common analytic case: a large table joined
to a small one (a dimension), by an INT key or, mapped, by others.

```groovy
Query.parquet('orders')
     .join(Query.parquet('customers'), on: [cust: 'cust_id'], columns: ['weight'])
     .filter('weight > 1')
     .project(region: 'region', v: 'amount * weight')
     .aggregate(['region'], sum('v'), count())
```

**The build side** is any query (a dimension's files, or an aggregate), run once, collected by column, and laid out by
`JoinTable`, as Velox's hash table is, in one of two ways:
* **array mode**, when the keys span at most 4 slots per row: the key minus the smallest key
  indexes an `IntArray` of build rows, one load per probe;
* **hash mode** otherwise: an open-addressing table of (key, row) pairs, at most half full, with
  linear probing. The longest probe sequence is known once the table is built, so a kernel probes
  with a loop of fixed length (no `while` for the device compiler).

Build columns are TornadoVM arrays (with a validity array if any value is NULL). Rows with a NULL
key never match. Keys may repeat (one-to-many, below). The table's estimated size is charged to
the query's memory budget (§5x); `-Dxolve.join.maxBuildRows` (default 16M) also caps its rows. The table is built once per `Query` and shared by its
partitions (`Query.over`), so DataFusion's partitions (§5n) broadcast it, not rebuild it.

**The probe side is not an operator.** Two expressions, `JoinMatch(table, key)` (is there a build
row?) and `JoinValue(table, key, column)` (that row's value, NULL if none), are compiled by the
kernel generator like any other node: the probe is emitted once per row however many build columns
the row reads, and the build arrays are kernel parameters sent to the device once
(`FIRST_EXECUTION`), not with every batch. The planner rewrites a join into steps the existing
fusion already handles:
* inner: a filter (`JoinMatch`) and an *extend* (the build columns as `JoinValue`s, the input's
  columns passing through); left: the extend alone; semi: the filter; anti: `NOT JoinMatch`, which
  is never NULL, so a NULL key is kept (NOT EXISTS semantics);
* a filter after an extend moves ahead of it, reading the build columns straight from the build
  side, and adjacent filters merge; an extend followed by a projection merges into it;
* so `filter [project] aggregate` over the scan is again one `FusedAggregate`, the join inside it:
  `FusedAggregate[filter (match(customers[1800 rows, array] on cust) AND (customers.weight[cust] >
  1)), by region: SUM((amount * customers.weight[cust])), COUNT_STAR(*)]`.

What kernels can't carry (string and BIGINT build columns) `JoinColumnsOperator` adds on the host,
probing the same table row by row for selected rows only; numeric build columns and the join's
filter still run in kernels. **A test of such a string** (`town LIKE 'Ba%'`, `IN`, `IS NULL`, a regular expression) is worked out once for each row of the
table, when a query first asks, and kept there as a column of 1, 0 or NULL that a kernel reads like any other (`JoinTable.tested`). So it can stand
anywhere in a condition over both sides, inside an OR or a NOT, and is never asked of a probe row. A row that a left join finds no match for has NULL there, which is right for every test but `IS NULL`
and `IS NOT NULL`: those ask whether there was a match too.

A leading filter's join-free conjuncts still go to the scan for
statistics pruning (§5q, §5m). A build column with the same name as a probe column is refused
(`columns: [newName: 'buildColumn']` renames).

**One-to-many.** When a key repeats on the build side (customers joined to their orders), a probe
row becomes several rows, which no expression can do. `JoinTable` then orders the build rows by key
(keeping build order within a key), maps each distinct key to its first row, and records how many
follow it. Kernels probe that table exactly as before, so semi and anti joins, and the inner join's
filter, don't change. Where build columns come in, the planner adds an *expand* step, run by
`JoinExpandOperator`: for each selected probe row it walks the key's rows and gathers (probe row,
build row) pairs into a dense batch (`Compaction`'s raw-memory gathers: probe columns from the input,
build columns from the build side as Arrow vectors with a trailing NULL row for a left join's
misses), as device columns, so what follows runs as kernels again. A probe row with more matches
than a batch holds carries over to the next call. The planner keeps work ahead of the
multiplication: an inner join's misses are dropped by the kernel filter (`JoinMatch`) first, and a
later filter's conjuncts on probe columns alone move ahead of the expand, while those on build
columns stay after it:

```
HashAggregate[by [tier]: [sum_amount, count]]
  FilterProject[filter (amount > 500)]                              9,992 rows   on cpu
    JoinExpand[cust_id -> orders[47886 rows, 2100 keys, array]]    20,627 rows   900 probe rows in
      FilterProject[filter (match(orders[...] on cust_id) AND (tier < 2))]   900 rows   on cpu
        ParquetScan[1 file(s)]                                       1,800 rows
```

The expand is host code, and the operator after it is a `FilterProject` and `HashAggregate`, not a
`FusedAggregate` (that one reads a scan).

**Keys beyond one INT column.** `on:` takes several columns (`on: ['region', 'channel']`, or
`on: [cust: 'cust_id', day: 'day']`), and keys may be integers of any width or strings. One INT
column on both sides is probed as it is, fused as above. Any other key is mapped:
* while the table is built, each distinct key (a value, or a list of values for several columns) gets
  a dense id, in a hash map on the host, with integers of every width as `Long`, so an INT probe key
  matches a BIGINT build key of the same value;
* the table is then laid out by id (array mode, since the ids are dense);
* on the probe side, `JoinKeyOperator` looks each selected row's key up on the host and writes the id
  (NULL when there is no match, or a key column is NULL) to an INT device column of the planner's own,
  `#join0`;
* the match filter, the build columns and a one-to-many expand then run on that column in kernels, as
  for an INT key, and a projection drops the column before rows go out.

The lookup is host code, so a mapped join reaches `FusedAggregate` no longer (that one reads a
scan), but everything after it still runs in kernels:
`JoinKey[region, channel -> rates[28 rows, 26 keys, by region, channel]]`. Two things make this
work:
* an INT build column passed through by a join now stays INT (computed INTs are still widened to
  FLOAT), so it can be a GROUP BY key;
* the planner drops projection and extend outputs nothing downstream reads, so a projection
  never asks for a column the scan didn't decode, and unused string build columns are never fetched.

**Tests.** `JoinTest` checks every join type against a Groovy reference over the same rows: 50,000
orders with NULL keys and keys missing from the build side, 1,800 customers (array mode) with NULL
weights, 3,000 sparse account ids (hash mode), fused and unfused, numeric and string build columns,
an aggregate as the build side, the refusals, keys beyond one INT column (a composite key with
repeated pairs, BIGINT keys past INT's range, string keys, an INT key against a BIGINT one in semi
and anti joins, a NULL key part never matching, the key column never in the output), and
one-to-many inner, left, semi and anti joins
(customers to orders, in batches of 64 so a customer's orders span output batches; a left join's
customers without orders). `testJoinGpu` (run by `testGpu`) runs the fused array and hash joins
and a one-to-many join on the device: on Metal, the same answers as the CPU, exactly.
`JoinedConditionsTest` makes random conditions over both sides of eight joins, inner and left, and checks each, as a filter and inside a `SUM`, against three-valued logic
in plain Groovy (`-Prandom=300 -Pseed=5000` for others; 1,500 over each join agreed). `:xolve-sql:testJoinedGpu` does so on the device.

**Not done:** expanding on the device (a count, prefix sum and scatter); looking mapped keys up
in kernels (BIGINT and composite keys hashed on the device, so they fuse into `FusedAggregate`
too); build sides too big to broadcast (a partitioned hash join, and
spilling); building the table on the device; and Flink's lookup joins. Spark's
`BroadcastHashJoinExec` is handed over (§5e), and Calcite's joins are (§5h).

## 5v. Built: writing query results (Parquet and ORC)

A query's results can be written as files as well as returned as rows or Arrow, so a pipeline
step (a DolphinScheduler or Airflow task, say) can leave Parquet or ORC behind.

```groovy
query.write('out/revenue.parquet')                       // one file
query.write('out/revenue', rowsPerFile: 1_000_000)       // a directory of part files
query.write(XolvePaths.of('s3://reports/revenue'), compression: 'zstd')
query.write('out/revenue', format: OrcFormat.INSTANCE)
```

`Query.write` pulls the query's batches and hands each to a `WriteFormat.BatchWriter`, which writes
the batch's selected rows: the rows are never collected. Both formats write INT, BIGINT, FLOAT,
DOUBLE, BOOLEAN, DATE, TIMESTAMP and strings; a nullable column becomes an optional (Parquet) or nullable field.
* **Parquet** (core, `ParquetBatchWriter`) goes through parquet-java's `ParquetWriter` with its own
  `WriteSupport`: a record is a row index into the bound batch, and values go from the Arrow vectors
  straight to the column writers, with no record objects. No Hadoop `Configuration` or file system:
  any NIO path, so `XolvePaths` gives object stores (xolve-opendal) as well as local files. Options:
  `compression` (snappy by default; zstd, gzip, lz4_raw, uncompressed), `rowGroupBytes`, `dictionary`.
* **ORC** (xolve-orc, `OrcBatchWriter`) copies the selected rows column by column into ORC's
  vectorized batches. ORC writes through Hadoop's `FileSystem`, so local files only (the raw local
  file system, so no `.crc` files beside them). Options: `compression` (zstd by default, as ORC 2's),
  `stripeBytes`.

**Files appear whole.** A local file is written under a hidden temporary name and renamed into place
(atomically where the file system can), so a reader never sees half a file, and a failed write
leaves nothing behind; an object store's object appears only once its upload completes anyway. A
directory's existing files of the format are replaced. A query with no rows still writes one file,
so the schema is there.

**A directory is written in parallel.** parquet-java writes a file one value call at a time on one
thread, about 3.6M rows/s here, so one file can't go faster; separate files can. A directory write
splits the query into contiguous runs of row groups (or stripes) of about equal size, as DataFusion's
partitions do (§5n), and writes each with its own writer (`parallel`, default one per core) as
`part-PPPPP-KKKKK` files (partition, then sequence with `rowsPerFile`), so the directory read back is
in the query's order. A query ending in a GROUP BY is written by one writer: splitting it would write
partial groups. `./gradlew writeBench` (the 4M-row sales data set, 7 columns, CPU):

| | time | rows/s | size |
|---|---|---|---|
| scan alone (every column) | 57 ms | | |
| one file, uncompressed | 1,111 ms | 3.6M | 39.0 MB |
| one file, snappy | 1,110 ms | 3.6M | 38.9 MB |
| one file, zstd | 1,238 ms | 3.2M | 30.4 MB |
| a directory, snappy, 4 writers (4 source files) | **313 ms** | 12.8M | |

Both scans read BIGINT (INT64, ORC's LONG) columns, on the host (kernels don't compute in
int64 yet), so an aggregate's COUNT reads back.

**Tests.** `WriteTest` writes every column of the sales data, computed and filtered columns, an
aggregate, a join's string columns, an empty result, part files and parallel writers, and reads each
back to the rows the query returns; parquet-java's own footer reader checks the schema, nullability
and codec. `OrcWriteTest` does the same for ORC, with ORC's reader checking the schema;
`OpenDalTest` writes part files and a single file straight to OpenDAL's memory service.

**Not done:** partitioned output (a directory per key value, Hive-style; Iceberg tables are, §5m), ORC to object stores, and a Parquet writer that bypasses parquet-java's record API
(column by column from the Arrow buffers).
Hardwood's column writer is such a writer, and writes in Xolve's place where `xolve-hardwood` is added (§5zzh).

## 5w. Built: Parquet row-group pruning

A query's leading filter goes to the Parquet scan (`FilterableScan`, as ORC's does, §5q), which
reads each file's footer and skips the row groups whose statistics (min, max, null count) rule the
filter out; a file with nothing left is never opened. `ParquetPruning` analyses the filter for each
row group as two flags, "some row may be TRUE" and "some row may be FALSE" (a NULL is neither), so
AND, OR and NOT combine in three-valued logic, and a row group is skipped only when no row in it can
make the filter TRUE. The scan still filters every row it returns, so pruning can only skip work:
* comparisons of a column (or a cast of one) with a literal, `IS [NOT] NULL`, `x != x` and `x == x`
  (DataFusion's NaN widening, §5n), AND, OR, NOT and constants; anything else is "may be either";
* comparisons follow the kernels' types: INT with INT exactly, otherwise in the wider of float and
  double. Conversions are monotonic, so a converted min and max still bound the converted values:
  `n == 16777216.0` keeps the row group holding 16,777,217, which rounds to it in float. A literal
  is compared as the kernel has it: in Xolve's own syntax an untyped `0.1` is a FLOAT, so `d <= 0.1`
  keeps a DOUBLE column's row group of `0.1f`s, which the DOUBLE 0.1 would rule out;
* NaN is left out of Parquet's min and max, so a float column may always hold one: `x != 5` is TRUE
  for NaN, and in total order (Spark, §5e) NaN is above everything, so those never prune on a float
  column. A NaN min or max (older writers) means the statistics are not used. -0.0 and 0.0 compare
  equal, as in the kernels;
* a row group whose column is all NULL makes a comparison neither TRUE nor FALSE, so it prunes.

Join probes are left out of what goes to the scan (§5u). The fused aggregate's key range (§5d) comes
from the row groups that are read. `-Dxolve.parquet.prune=false` turns pruning off; the profile
says how many row groups were pruned.

**Tests.** `ParquetPruningTest` builds row groups around each trap (a NaN beside a constant, only
signed zeros, infinities, all NULL, INTs beyond float's exact range, only NaN) and runs 400 random
filters (comparisons with INT, FLOAT and DOUBLE literals either way round, IEEE and total order, IS
NULL, `x != x`, AND, OR, NOT) with pruning and without: the same rows every time, and more than a quarter of the
filters prune something. With the NaN rule removed, both the trap tests and the random filters fail.
On 4M rows in 12 row groups (ids ascending), `id < 100000 && price > 10` reads 1 row group (415K
rows) and 1 of 4 files: 9 ms against 24 ms, with the same counts.

A spatial predicate (§5y) prunes too. TRUE needs the point in or on the shape, so a row group whose
x and y ranges span a box that misses the shape's bounding box is skipped. The bounds are converted
as the kernel converts the coordinates. Predicates that never hold for a point (overlaps, crosses,
and contains or equals against a polygon) skip every row group, and DISJOINT, a NOT of intersects,
skips none it shouldn't. On 200,000 points sorted by x in 16 row groups, a triangle with x between
10 and 20 reads 3 of them, with the same rows as JTS (`SpatialTest`).

**Not done:** Parquet's page indexes (column and offset indexes, to skip pages within a row group),
and bloom filters (for equality on high-cardinality columns).

## 5x. Built: memory budgets per query

Each query has a memory budget, as each Velox query has a memory pool with a capacity:
`Query.memory('2g')`, `XolveSql.memory(...)` for every SQL query, or `-Dxolve.memory`. With
none of these, the default is half the machine's physical memory. Past the budget, the query stops
with `MemoryBudgetExceeded`, which names the operator that asked, instead of the process or the
machine running out:

```
query memory budget of 64.0 KB exceeded: ParquetScan[2 file(s)] asked for 512.0 KB with 0.0 KB in use.
Raise it with Query.memory(...) or -Dxolve.memory, or narrow the query.
join: the build side all sales takes about 18.1 MB, more than is left of the query's memory budget of
4.0 MB (0.0 KB in use). Raise it with Query.memory(...) or -Dxolve.memory, or narrow the query.
```

**How.** `Query.build` opens a `QueryMemory`: a child of the caller's Arrow allocator, capped at
the budget, with one child allocator per operator under it. Arrow counts every buffer against the
cap: scan batches, kernel outputs, aggregate results and a one-to-many join's expanded batches.
An `AllocationListener` on each operator's allocator records which one was refused, so the
message can name it. The join table is TornadoVM arrays and host lists, not Arrow buffers, so it
is charged as an estimate (`JoinTable.estimatedBytes`: slots, kernel arrays, validity, host values)
through an Arrow `AllocationReservation`, which counts bytes without allocating them. That happens
before the probe side reads a row, so an oversized build side is refused up front. A join's build
query runs within the probe query's budget unless it was given its own. Each operator's peak shows
in the profile (`... 2.4 ms  peak 1.0 MB  ...`).

`build` returns the root operator wrapped, so its profile and children are unchanged. Closing the
wrapper closes the scope after the operators, so every caller (SQL, DataFusion's partitions, Arrow
C Data export) runs within a budget unchanged. After a refusal the scope is closed too, and
`MemoryBudgetTest` checks that the caller's allocator is left with nothing allocated.

**Tests.** `MemoryBudgetTest` covers:
* budget strings: `512m`, `2G`, `1.5k`;
* a query within its budget, with every operator's peak in its profile and the same answers as without;
* a query over its budget, refused with the scan named;
* the caller's allocator left empty after a refusal;
* a join table too big for its budget, refused before the probe side runs;
* a build side running within the probe query's budget;
* a join that fits.

`XolveSqlTest` adds a SQL join refused under `XolveSql.memory('64k')`.

**Not done:**
* **Memory outside Arrow isn't counted:** `HashAggregate`'s groups on the JVM heap, the Parquet
  reader's own page buffers, and device memory on the GPU (TornadoVM allocates it per kernel).
* **No spilling:** past the budget the query stops; it doesn't spill to disk.
* **No arbitration between concurrent queries:** each has its own cap, not a share of one pool.
* **Partitions:** each partition of a query (`Query.over`) charges the shared join table to its own
  budget.

## 5y. Built: spatial predicates, the subset Wayang and Sedona share

Apache Wayang 1.2.0 has spatial operators:
* `SpatialFilterOperator` and `SpatialJoinOperator`;
* seven OGC predicates: INTERSECTS, CONTAINS, WITHIN, OVERLAPS, TOUCHES, CROSSES, EQUALS;
* geometries exchanged as WKT or WKB.

Its spatial plugin runs them with JTS on the Java platform, with Apache Sedona on Spark, and with
PostGIS on Postgres. Calcite has the same `ST_` functions, under the names Sedona uses. All of
these follow the same OGC semantics, so **consistent** here means giving JTS's answers: a point
on an edge or a vertex intersects and touches a polygon but is not within it.

Xolve does the part that suits kernels: a point (two numeric columns, or expressions) against a
constant geometry.

```groovy
Query.parquet('places').filter(Spatial.within('x', 'y', 'POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 4 2, 4 4, 2 4, 2 2))'))
Query.parquet('places').filter(Spatial.dwithin('x', 'y', 5, 5, 3))
```

```sql
SELECT id FROM places WHERE ST_Contains(ST_GeomFromText('POLYGON (...)'), ST_Point(x, y))
```

* **Shapes** (`Shape`): POINT, POLYGON (with holes), MULTIPOLYGON, and CQL's ENVELOPE, read from WKT
  by a small reader of Xolve's own (JTS is only a test dependency), or `ST_MakeEnvelope`.
* **Predicates** (`SpatialRelate`): all seven, and DISJOINT, for `op(point, shape)` or, with
  CONTAINS and WITHIN swapped, `op(shape, point)`. Against polygons: intersects is "not exterior",
  within "interior", touches "boundary"; contains and equals hold only for a shape that is the same
  point; overlaps and crosses never hold for a point.
* **Point location** follows JTS's `RayCrossingCounter`, rule for rule:
  * an edge wholly to the left of the point is skipped;
  * the point equal to an edge's end point is on the boundary, as is a point on a horizontal edge;
  * otherwise a crossing is counted by which side of the edge the point is on, and the point is on
    the boundary if it is on the edge's line;
  * a hole's boundary is the polygon's boundary, and its inside the polygon's outside.

  The generated kernel runs a bounding-box test, then one loop of fixed length per ring over the
  shape's edges. The edges are a `DoubleArray` sent to the device once, like a join table, and the
  shape's WKT is part of the kernel's class name. `Shape.locate` computes the same on the host,
  for `RowEvaluator`.
* **Distances** are built from existing expressions, so kernels need nothing new:
  * `Spatial.distance` (planar: `sqrt(dx² + dy²)`, where JTS uses `Math.hypot`, which can differ
    in the last bit);
  * `Spatial.dwithin` (inclusive);
  * `Spatial.distanceSphere` (Sedona's haversine, mean earth radius 6,371,008 m, written with
    `asin` where Sedona uses `atan2`).
* **SQL** (§5h): Calcite's spatial operator table is on, and `RexToXolve` translates `ST_Contains`,
  `ST_Within`, `ST_Intersects`, `ST_Touches`, `ST_Overlaps`, `ST_Crosses`, `ST_Equals`,
  `ST_Disjoint`, `ST_DWithin`, `ST_Distance`, `ST_X` and `ST_Y` when one side is
  `ST_Point(x, y)` of columns and the other a constant. Anything else is refused with the reason.

Coordinates are DOUBLE, so on Apple's GPU (no fp64) these kernels run on the CPU, as the SQL path
does.

```
FilterProject[filter st_within(point(x, y), POLYGON ((0 0, 10 0, 10 10, 5 6, 0 10, 0 0), (2 2, 4 2, 4...)]
    1 batches   2,212 rows   60.1 ms  peak 16.0 KB  on cpu
  ParquetScan[1 file(s)]   1 batches   4,401 rows   3.1 ms  peak 2.5 MB
```

**Tests.**
* `SpatialTest` checks every predicate, through kernels and through `RowEvaluator`, against JTS
  over more than 100,000 point and shape pairs. The points: a quarter-unit grid (so hundreds of
  points lie exactly on vertices and edges), random points, and points 1e-9 off vertices, with a
  NULL coordinate too. The shapes: a non-convex polygon with a hole, a triangle with slanted
  edges, a multipolygon with a hole, an envelope and a point.
* It also checks the converse form, planar distance (to 1e-12 relative), the haversine (to 1e-6 m),
  `dwithin`, and shapes refused.
* Dropping JTS's horizontal-edge rule from the kernel makes it fail.
* `XolveSqlTest` adds seven spatial queries, compared cell by cell with Calcite's own engine, which
  computes with JTS, and two refusals.

**Wayang's `SpatialFilterOperator` on Xolve.** Wayang's spatial plugin (`wayang-spatial`, used
here without its Spark and Postgres dependencies) runs the operator on Java streams. Its predicate
is `predicate(row's geometry, reference)`, and the row's geometry comes from a key function, a
Java lambda Xolve can't look into. Xolve offers to run the operator when:
* the key is `XolveSpatial.point(columns, 'x', 'y')`, which makes a `WayangGeometry` point on any
  platform (a NULL coordinate is `POINT EMPTY`, for which no predicate holds), or the key descriptor
  carries SQL text, the module's convention (`withSqlImplementation(table, 'ST_Point(x, y)')`);
* and the reference geometry's WKT is one Xolve reads.

The operator then adds `ST_<PREDICATE>(ST_Point("x", "y"), ST_GeomFromText('...'))` to the stage's
SQL, which the SQL front end turns into the kernel above, fused with the rest of the stage. Any
other key, or a line string, stays on Java streams.

Costs matter, because Wayang places by cost. `wayang-spatial` configures none for its Java
operators, so `XolveSpatial.javaPlugin()` registers the Java spatial mappings and a measured
estimate for its filter: a key building its point as WKT, then JTS's test, about 2.7 µs a row
warm, or 7,000 cycles. With an estimate near zero instead, Wayang keeps the filter on Java, so the
estimate is what it weighs. Xolve's Parquet source carries a fixed cost, so small inputs stay on
Java streams, and the test uses 43,000 points.

`SpatialOnWayangTest` plans and runs the same Wayang plan, a Parquet source, a spatial filter and a
sink, for every predicate Wayang has (seven) against four shapes: a polygon with a hole, a
multipolygon with a hole, a triangle and a point. It does so twice, with the Java platform alone
and with Xolve offered:
* the filter is placed on Xolve every time;
* the rows selected are the same as Java's, which are JTS's;
* an opaque lambda key, or a LINESTRING reference, stays on `JavaSpatialFilterOperator`.

**Not done:**
* **Wayang's `SpatialJoinOperator`.**

**Apache Sedona under Spark.** Sedona's `ST_` functions are Catalyst expressions
(`org.apache.spark.sql.sedona_sql.expressions.ST_Contains` and so on). The Spark rule (§5e)
recognises them by class name, so Xolve still has no Sedona dependency, and translates them as the
SQL front end does:
* `ST_Contains`, `ST_Within`, `ST_Intersects`, `ST_Touches`, `ST_Overlaps`, `ST_Crosses`,
  `ST_Equals` and `ST_Disjoint`, a point against a constant geometry, either way round;
* `ST_DWithin` (planar, three arguments), `ST_Distance`, `ST_DistanceSphere`, `ST_X` and `ST_Y`.

The point is `ST_Point(x, y)` or `ST_MakePoint(x, y)` of columns. Spark's optimizer folds a constant
`ST_GeomFromWKT('...')` into a literal of Sedona's `GeometryUDT`, which the rule decodes through
Spark's own `UserDefinedType.deserialize`, reading the geometry's WKT with `toText`.
`ST_PolygonFromEnvelope` and `ST_Point` of constants work too. Anything else keeps Spark's (Sedona's)
operator, with the reason:

```
offload to cpu: filter st_intersects(point(x, y), POLYGON ((2 1, 2 7, 8 7, 8 1, 2 1))) (cost/row 20)
keep Spark's operator: ST_CONTAINS needs ST_Point(x, y) of columns on one side and a constant geometry on the other
keep Spark's operator: geometry: a shape: POINT, POLYGON, MULTIPOLYGON or ENVELOPE, not 'LINESTRING (0 0, 10 10)'
```

A filter that uses `ST_DistanceSphere` stays with Spark, since its `sin`, `cos` and `asin` may
differ on the device and select different rows (§4). A projection of it is offloaded.

**Versions.** Sedona 1.9.1's newest build is for Spark 4.1 (`sedona-spark-shaded-4.1_2.13`), and
Xolve's Spark is 4.3. Spark 4.3's function registry wants fully qualified names
(`system.builtin.st_point`), and Sedona's `SedonaSqlExtensions` registers bare ones, so on Spark 4.3
it fails at startup ("Function identifier must be fully qualified"). `SparkSedonaTest` registers
Sedona's own catalog of functions under qualified names instead, and Sedona then runs on Spark 4.3.
Users need a Sedona release for Spark 4.3, or that registration.

**Tests.** `SparkSedonaTest` runs every query twice, with Sedona alone and offloaded to Xolve, and
compares the rows: doubles within 1e-12 relative, everything else exactly. The points are a
quarter-unit grid, so many lie on vertices and edges, plus 5,000 random points and a NULL. The
queries:
* all eight predicates against a polygon with a hole, a multipolygon with a hole (shape first) and a
  triangle;
* an envelope, a point's equality, DWithin with distance and `ST_X`, and the haversine;
* two that are refused (a point against a point of columns, a LINESTRING).

Every one is the same.

**Not done:**
* **Sedona's spatial joins,** its own optimizer rules, and GeoParquet geometry columns.
* **`ST_DWithin` on a spheroid.**
* **Spatial joins:** points against a broadcast set of polygons, with a grid index.
* **Geometry columns:** polygons per row, WKB or GeoArrow.
* **Pruning by GeoParquet's own bbox columns** (the x and y columns' statistics are used, below).
* **Exactness:** JTS's double-double fallback, for points within rounding error of an edge's line.
* **Touching multipolygons:** a vertex shared by two polygons of one, where JTS's mod-2 boundary rule
  applies.

## 5z. Built: vector search, and Xolve as a Spring AI VectorStore (`xolve-spring-ai/`)

**In the core.** An embedding is a float32 vector. In Parquet it is a `FIXED_LEN_BYTE_ARRAY` of
`dim × 4` bytes with no logical type, so decoding it is a copy. In Xolve it is a device column of
`dim` floats per row: Arrow sees a `FixedSizeList<float>(dim)`, kernels see one `FloatArray`, row r
at `[r·dim, (r+1)·dim)`. `DeviceColumn.supports` stays false for it, so code that handles scalar
columns never takes it for one.

`Vectors.cosine`, `dot` and `euclidean` compute against a constant query in the kernel, in a loop
of fixed length over the dimensions. The query is a `FloatArray` sent once, like a join table, and
its values stay out of the kernel's class name, so a new query reuses the compiled kernel.
`Query.topK(k, column)` keeps the k best rows in a heap, copying a row's values only when it
enters. Scoring is the cost (`dim` multiply-adds a row); choosing the best k is cheap next to it.

```groovy
Query.parquet('docs').filter('category == 2')
     .project(id: 'id', score: Vectors.cosine('emb', query)).topK(10, 'score')
```

```
TopK[10 by score DESC]                                       10 rows
  FilterProject[filter (category == 2), compute [score]]  4,000 rows   on tornado
    ParquetScan[1 file(s)]                                20,000 rows
```

The metrics compute in float. A cosine is emitted in steps, each assigned to a float: a float
division inside a cast left a double in the kernel, which Metal (no fp64) rejected. `VectorTest`
checks the three metrics against the same arithmetic on the host (filtered, top 10), and
`testVectorGpu` runs them on the device: on Metal, on tornado, the same ids.

**As a Spring AI `VectorStore`.** Spring AI's `VectorStore` is how JVM applications do retrieval
for RAG and agents. `XolveVectorStore` (in `xolve-spring-ai`, against Spring AI 2.1) makes that
search a Xolve query:
* **`add`:** documents are embedded with the store's `EmbeddingModel` and written as a Parquet file
  per call. Each row holds an internal row id, the id, text and metadata (as JSON), one column per
  declared filterable field, and the embedding.
* **`similaritySearch`:** Spring AI's portable filter expression (`FilterExpressions`) becomes Xolve
  expressions, fused with the cosine score and the threshold in one kernel, then the top k. Scores
  follow `SimpleVectorStore`'s: cosine similarity, kept if at least the threshold, best first, with
  metadata `distance = 1 - score`.
* **Filterable fields:** declared fields are INT, DOUBLE, BOOLEAN or STRING. A STRING is
  dictionary-coded to an INT, so `==`, `!=`, IN and NIN run in the kernel; ordering strings is
  refused, with the reason, as is a field that was not declared.
* **`delete` (by ids or by filter), and adding an id again:** the old rows are marked deleted in
  `state.json`, and searches leave them out with an anti join against a `JoinTable` of deleted rows.
  So deletes reuse the join machinery and never rewrite files.
* **A missing field never matches a comparison,** as SQL's NULL, and as database-backed stores
  treat it. This is the one difference from `SimpleVectorStore`, whose SpEL orders a missing value
  below every number, so `rating <= 2.0` matches a document without a rating there.
  `aMissingFieldNeverMatchesAComparison` pins it down.

**Tests.** `XolveVectorStoreTest` puts the same 1,500 documents in Xolve's store and in Spring AI's
`SimpleVectorStore`. The embedding model is deterministic and local (words hashed into 48
dimensions), so no service is needed. It runs 5 queries × 8 filters × 2 thresholds, with filters
on strings, ints, doubles and booleans, AND, OR, NOT, IN and NIN, at three points: as added, after
deleting by id and by filter and replacing a document, and with the store reopened from its files.
Each time it compares the ids, best first, the scores (to 1e-5), the text and the metadata: the
same every time. `vectorStoreGpu` runs the 40 searches on the device: the same documents and
scores as on the CPU.

**LangChain4j's `EmbeddingStore`** (`xolve-langchain4j`, against LangChain4j 1.25): the same engine
under LangChain4j's API. The storage and search are the core's `VectorTable`, shared by both
adapters:
* the Parquet files and state;
* the anti join for deletes;
* the fused filter and score, and the top-k;
* typed metadata comparisons (`compare`, `isNull`).

`XolveVectorStore` and `XolveEmbeddingStore` are adapters over it, each translating its own filter
language. `XolveEmbeddingStore` gives:
* **Scores:** LangChain4j's relevance score, `(cosine + 1) / 2`, so `minScore` becomes a cosine
  threshold.
* **Matches:** the stored embedding with each match. Top-k now carries vector columns too, when the
  projection keeps them.
* **Filters:** LangChain4j's semantics. A missing key makes a comparison false, but `isNotEqualTo`
  and `isNotIn` true (as its `InMemoryEmbeddingStore` and `Filter.test` have it), so those translate
  to `key IS NULL OR ...`. `containsString`, and ordering strings, are refused.
* **The rest:** `removeAll()` clears the directory, ids are generated when not given, and segments
  are optional.

`XolveEmbeddingStoreTest` compares with `InMemoryEmbeddingStore` over 1,200 segments. It runs 4
queries × 10 filters × 2 minScores, including a key that two thirds of the segments lack, as added,
after removals by id and by filter, and reopened. It compares ids, relevance scores, text, metadata
and embeddings: the same every time.

**Not done:**
* **Indexes:** ~~the search is exact, every live row scored~~: an IVF index is built (§5zu). HNSW,
  or a coarse quantised pass in the kernel, are still to come.
* **Storage:** compaction of files and deleted rows.
* **Concurrency:** one writer per directory (a store reads the state when opened).
* **Upsert:** pre-embedded documents (Spring AI's `EmbeddedDocument`).
* **Engines:** ~~`COSINE_SIMILARITY`-style functions in Calcite~~ (built: §5zt) ~~and the Spark
  rule~~ (built: Spark 4.3's own `vector_cosine_similarity` and friends, §5zv).
* **jitLLM:** ~~embeddings computed in the query~~ (built: `Query.embed`, §5zo).

## 5za. Built: semantic filters (a model's yes/no per row)

```groovy
Query.parquet('reviews').filter('stars <= 3')
     .semanticFilter(column: 'text', model: new SpringAiSemanticModel(chatModel), batch: 8,
                     'Is this review complaining about delivery or shipping?')
```

A semantic filter keeps the rows a model answers yes for: in the style of Databricks' `ai_query`,
Snowflake Cortex and BigQuery's AI functions, and of Wayang 1.2's semantic platform, but run as a
step of a Xolve query, after the cheap work.
* **The SPI** (core, `xolve.ai.SemanticModel`): a question and a batch of texts in, a
  probability of yes per text out. The core depends on no model library. `SpringAiSemanticModel`
  (xolve-spring-ai) puts any Spring AI `ChatModel` behind it. It sends a batch in one call, as
  numbered texts, asking for a JSON array of true and false. If the reply doesn't parse to one
  answer per text, it asks about each text on its own. A chat model gives no probability, so yes is
  1 and no is 0.
* **Cheap first.** The planner moves filters ahead of the semantic step even when the query lists
  them after it, so the fused filter (and any top-k before it) decides what the model sees.
* **`SemanticFilterOperator`:**
  * asks about each distinct text once per query, with a cache;
  * sends `batch` texts per call;
  * skips NULL texts, which are never kept;
  * keeps a row if its probability is at least `threshold` (default 0.5);
  * leaves the columns as they are, setting a selection of its own.
* **A budget of model calls** (`maxCalls`, default 100): past it the query stops with
  `SemanticBudgetExceeded`, before the call that would exceed it, as the memory budget refuses
  (§5x). The profile line says what reached the model:

```
SemanticFilter[qwen3:8b: 'Is this review complaining about deli...' on text >= 0.5]   5 rows   24292.2 ms
    10 judged in 2 call(s), 0 from the cache, 5 kept
  FilterProject[filter (stars <= 3)]      10 rows   on cpu
    ParquetScan[1 file(s)]                12 rows
```

That is `gradle :xolve-spring-ai:semanticDemo -Pargs="model=qwen3:8b"`. Through Spring AI's
Ollama `ChatModel`, a local model, no keys, it agrees with the hand labels on all 10 reviews the
star filter kept. Nearly all of the 25 s is the model.

**Tests.**
* `SemanticFilterTest` uses a scripted model that records its calls. It checks that only the rows
  the cheap filter keeps are asked about, even with the filter listed after the semantic step and
  with that filter running below it in a kernel. Each distinct text is asked about once, in batches
  of the size given, and the rows kept are the reference's. The threshold decides the maybes, and a
  budget of 3 calls stops the query after exactly 3.
* `SpringAiSemanticModelTest` checks the adapter with a scripted Spring AI `ChatModel`: batches in
  one call each, a garbled reply falling back to one question per text, and reply parsing.

**LangChain4j** (`xolve-langchain4j`): `LangChain4jSemanticModels.of(chatModel)` puts a LangChain4j
`ChatModel` behind the same SPI. Both chat adapters share the core's `ChatJudge`: the batch prompt,
the reply's parsing and the one-text fallback. `LangChain4jSemanticModels.of(decisionModel)` uses
a `DecisionModel` (TypeSafe's System One API, served locally by Ollama for models such as `tev1`).
It asks one yes/no question per text and gets a calibrated probability, which the filter's
threshold then decides on. A refusal is no answer. A decision model is asked once per text, so a
"call" in the budget is a batch of `batch` texts.

`gradle :xolve-langchain4j:decisionDemo -Pargs="model=tev1"`, on the same reviews: all 10 agree with
the labels, in 6 s against 25 s for `qwen3:8b` as a chat model.

A decision model classifies too (`semanticClassify`, below), by a choice question: a probability per label, and what each label means if the query says. And
`LangChain4jSemanticModels.embedder(embeddingModel)` puts any LangChain4j `EmbeddingModel` behind `Query.embed`, with `queryEmbedder` for what is searched for, as a model made for search puts the two
differently. LangChain4j takes no blank text: one has no answer, and no vector, and the query goes on.

**jinfer, in the query's own JVM with no GPU** ([qxotic](https://github.com/qxoticai/qxotic), Apache-2.0, pure Java with an optional native library, by way of its LangChain4j
provider): nothing here is written for it. `gradle :xolve-langchain4j:jinferDemo -Pargs="decide=d1-2B-Q8_0.gguf embed=Qwen3-Embedding-0.6B-Q8_0.gguf"` filters, labels and searches the same reviews, on JDK 25, which jinfer
needs (the module stays on 21). On an M4 Pro, beside the other ways to ask, the 12 reviews each time, after a first run:

| | jinfer, native CPU kernels | jinfer, Vector API only | jitLLM on the GPU | Ollama, through LangChain4j |
|---|---|---|---|---|
| model | d1-2B, Q8 | d1-2B, Q8 | Qwen3 8B | tev1 |
| yes or no | 12 right, 1.1 s | 12 right, 5.6 s | 12 right, 5.1 s | 12 right, 1.1 s |
| one of four topics | 12 right, 1.2 s | 12 right, 5.9 s | 9 right, 12 told what each means, 5.2 s | 12 right |
| embedding 300 texts, Qwen3-Embedding 0.6B | 58 a second | 11 a second | 28 a second | |

The models differ, so only the last row compares the engines, and there the vectors are the same. Told what each label means, d1 gets 11 topics: it gives "Fast delivery, lovely product!" to taste, at 0.34.
jinfer's Metal kernels, which it uses by default, are slower here (2.2 s for the yes or no, 49 texts a second), as the texts are short, so the demo leaves them off. It has none for
NVIDIA, where jitLLM is the one to use. It ran beside Xolve's own kernels on the same GPU without a wrong answer from either (about 400 queries in each of three runs). d1's licence is
its maker's own, not an open one; jinfer runs others.

**jitLLM, in the query's own JVM** (`xolve-jitllm`): `JitLlmJudge` runs a GGUF model through
jitLLM's `DecisionSession`, which scores instead of generating:
* each row's text is a branch of one score call, behind a shared prefix (the instructions and the
  question), prefilled once;
* for each branch, the logits of the first answer token are read for the ways of writing Yes and No.
  The candidates are each spelling's first token, kept only if it decodes to the start of the answer,
  so a bare-space token is dropped;
* P(yes) is their softmax, yes candidates summed against no ones: a real probability for the
  threshold, with no text generated and no service.

A batch is one call, so throughput comes from batching, not from parallel calls: one in-process
GPU is better fed by one session than contended by several. Parallel calls are for the remote
adapters. `JitLlmJudgeTest` checks the logic without a model, with a scripted scorer: the answer
tokens, the probability, one scored call per batch, the shared system message.

`gradle :xolve-jitllm:judgeDemo -PjvmFlags="-Duse.tornadovm=true -Dtornado.device.memory=12GB"
-Pargs="gguf=... name=mistral:7b"` points it at Ollama's own blob for `mistral:7b`, which is a GGUF
file. On the Metal GPU:
* **Probabilities:** P(yes) is 1.000 for the four clear delivery complaints and at most 0.038 for the
  others. The one hedged review ("Shipping was slow, otherwise a good product") gets 0.417.
* **Timing:** 12 reviews in one batch take 13 s cold (the GPU kernels being compiled), then the query
  takes 4.8 s.
* **Agreement:** 9 of 10 with the labels at threshold 0.5, and 10 of 10 at 0.4.

What it needs:
* `-Duse.tornadovm=true`: without it jitLLM runs on the CPU, through the Vector API, far too slowly
  for a 7B model.
* A context of 1,024 tokens (`ModelOptions.contextLength`), so the KV cache fits.
* More TornadoVM device memory: the default ran out of device memory building the plan.

Ollama's `tinyllama` doesn't load: jitLLM's Llama tokenizer expects Llama 3's 128K vocabulary, and
TinyLlama has Llama 2's 32K.

**Not done:**
* ~~a probability column as well as the filter~~, ~~model calls in parallel (for the remote
  adapters)~~ and ~~SQL's `AI_FILTER`-style function in Calcite~~: built in §5zr;
* the same functions through the Spark rule;
* jitLLM's batched decode for the judge's branches.

**Classification: a label per row** (`semanticClassify`). The same step's other half: instead of
keeping rows, it adds a column with one label from a fixed list.

```groovy
Query.parquet('reviews').filter('stars <= 3')
     .semanticClassify(column: 'text', output: 'topic', confidence: 'p',
                       labels: ['delivery', 'quality', 'price', 'other'], model: judge,
                       'What is this review mainly about?')
     .filter('p >= 0.6')
     .aggregate(['topic'], count())
```

* **The SPI** (`SemanticClassifier`): a question, the labels and a batch of texts in; per text, a
  probability per label, or no answer. `ChatJudge` implements it, so Spring AI's and LangChain4j's
  chat models classify with no adapter change; LangChain4j's decision models do too, with a probability for each label. `ChatJudge` asks for a JSON array of labels, one per text, and
  asks each text on its own if the reply isn't exactly that. A reply that names no label, or more
  than one, is no answer; labels match case-insensitively, as whole words.
* **jitLLM in-process** (`JitLlmJudge`): the labels are lettered options, and each text's
  probabilities are the softmax of the first answer token's logits for the letters A to Z, so a real
  probability per label from one scored call per batch, and no text generated. Up to 26 labels; a
  letter that isn't a token of its own is refused with the reason. Two things a real model showed
  (the scripted tests couldn't): numbers don't work, since Mistral's tokenizer splits " 1" into a
  bare space and the digit, so the first answer token is the space; and the options must be in the
  user message, since Mistral's chat format has no system role, and options put there gave
  near-random answers. Instructions, options and then the text are one user message, so the shared
  prefix is still computed once per batch.
* **`SemanticClassifyOperator`** labels each selected row with its most probable label, and NULL
  where the model gave no answer among the labels, or none as probable as `minProbability`: never a
  label the model didn't give. The optional `confidence` column holds that label's probability, as a
  device column, so a later filter on it runs in a kernel. The cache, `batch` and `maxCalls` are
  the filter's, and so is the planner's rule: filters move ahead of the step unless they read its
  output, so `filter('p >= 0.6')` stays after it.

`SemanticClassifyTest` checks the labels, the NULLs and the confidences against a keyword
classifier, what reached the model (each distinct text once, after the cheap filter), the budget,
the label checks, and `ChatJudge`'s parsing; `JitLlmJudgeTest` checks the option tokens, the
softmax and the prompt against a scripted scorer.

With real models, 12 reviews against hand labels (delivery, taste, price, quality; one review fits
two), `gradle :xolve-spring-ai:classifyDemo -Pargs="model=qwen3:8b"` and
`gradle :xolve-jitllm:judgeDemo -Pargs="gguf=... classify"`:

| path | model | labels only | with descriptions |
|---|---|---|---|
| Spring AI chat, a generated JSON array (the model may think first) | qwen3:8b (Ollama) | 12 of 12, 21.7 s | 12 of 12, 56.5 s |
| jitLLM, the first answer token scored, one batch | Qwen3 8B | 9 of 12, 5.4 s | **12 of 12, 5.5 s** |
| jitLLM, the same | Mistral 7B | 8 of 12, 5.1 s | 9 of 12, 5.2 s |

**Label descriptions** (`labels: [delivery: 'getting the order: late, lost, sent to the wrong
place, or not arrived', taste: 'the flavour', ...]`) say what a label means: a map of label to
description instead of a list. The prompt lists each label with its meaning (`A. delivery: getting
the order...` for jitLLM; a "What the labels mean" list for chat models), and the column still
holds the label. A model scored on its first answer has no room to work out what "quality" covers,
so that path gains most: Qwen3 8B in-process matches the thinking chat model, at a quarter of the
time, with a probability (its one answer below 0.99 was the ambiguous "Fast delivery, lovely
product!", 0.75). The descriptions were written knowing the 12 reviews, so take the agreement as a
check of the mechanism, not a benchmark.

Scoring reads exactly what the model would answer first: asked the same lettered prompt through
Ollama with thinking off, Qwen3 gives the same letters, misses included ("Smells odd and the colour
is wrong" is delivery). What it adds is the probability: Mistral was 0.99 to 1.00 where right, and
0.58 on "Arrived on time but the lid was cracked", which `minProbability` would leave NULL. A model
that thinks before it answers does better on the hard cases, at four times the time and with no
probability; scoring is the fast, calibrated path for many rows.

## 5zb. Built: expressions as Groovy closures (`xolve-groovy/`)

`filter { price > 20 && qty != null }` and `project(revenue: { price * qty })`, beside the string
form. At run time a closure is compiled code Xolve can't read, and it needs the expression: to prune
columns and row groups, fuse it into a kernel and translate it for other engines. Groovy's operators
can't build it either: `>` goes through `compareTo` and `!=` through `equals`, both returning
booleans, and `&&` can't be overloaded, so a delegate that turns names into columns collapses the
predicate to one `true` or `false`. So the source is kept at compile time, as
[groovy-verify](https://github.com/paulk-asert/groovy-verify) keeps its contract closures.

**How.** `XolveClosureTransform`, a global AST transform (on whenever `xolve-groovy` is on the
compile classpath), runs in SEMANTIC_ANALYSIS, after variable scopes are resolved. For each closure
passed to a call named `filter`, or as a value of a call named `project`:
* it checks the body with Xolve's own parser (`ExprParser.fromAst`, which the string form also
  goes through: the string form is parsed by Groovy's parser too), and takes the body's source text;
* the locals the closure captures are passed by value where it is made (`[min: min]`), so
  `filter { price > min }` binds `min` and never reads a column of that name. In a script, a free
  name that is a binding variable when the closure is made is a value too, as Groovy would read it
  (`min = 20`, and every variable of a notebook cell, since the kernel keeps them in the binding);
  the rest are columns. Only numbers can be bound, as the expression language has no string
  literals, so a binding variable that isn't a number under a column's name is an error, not a
  silent swap;
* where the receiver chain starts at `Query`, the call is plainly Xolve's: a body Xolve can't run is
  a compile error with the reason at its column, and the closure is replaced by its expression
  (`ClosureSource.expr(text, bound, where)`), since it would never run. That is what lets
  `@CompileStatic` code compile, whose type checker would read the columns as undeclared variables;
* elsewhere (`def run(q) { q.filter { ... } }`), the receiver's type isn't known at that phase, so
  the closure is labelled and returned unchanged (`ClosureSource.tag`, kept weakly per closure).
  `stream.filter { it > 2 }` behaves as before, and if the closure reaches Xolve, `Query` reads its
  label: the expression, or the reason it isn't one, with its file and line.

**Limits.** A closure made apart from the call (`def c = { price > 1 }; q.filter(c)`) has no source:
Xolve says to compile with `xolve-groovy` or use a string. A script's binding variable shadows a
column of the same name, as it would in Groovy. An IDE
checks the syntax but not the column names, which a typed row (`@DelegatesTo`) or a schema-fed
type-checking extension could add. Statically compiled calls outside a `Query...` chain still
need the string form.

Tested (`ClosureExprTest`): EXAMPLES' first query and four more filters give the same expressions
and rows both ways; captured locals and a script's binding variables bind by value at creation; a
captured string compared with a column is a string predicate (§5zm), and one used elsewhere, or a string binding variable under a column's name, is refused with its place; four kinds of bad body are compile errors in a chain and run-time errors outside one;
`@CompileStatic` chains compile; other `filter` calls are unchanged.

## 5zc. Built: Apache Paimon tables (`xolve-paimon/`)

Paimon 2.1.1, read as §5m reads Iceberg. Paimon picks the snapshot and plans the splits a scan
needs, pruning by partition, bucket and file statistics; Xolve scans the Parquet files of those
splits and runs the query on them, fused, on the GPU or the CPU.

* `XolvePaimon.load(catalog, database, table)` (or `new XolvePaimon(table)`): `plan(filter,
  snapshotId)` returns the files, `query(filter, snapshotId)` a Xolve `Query` over them with the
  filter applied, and `sqlTable()` a table for the Calcite front end (§5h), its row type from
  Paimon's schema. The bundle (`paimon-bundle`) shades its own Parquet, so it doesn't clash with
  Xolve's.
* **The filter is translated for pruning only,** by the same conservative rules as for Iceberg,
  into a Paimon `Predicate`: whatever isn't translated prunes nothing, and Xolve still applies the
  whole filter to every row.
* **A split is read only when Paimon says its files can be read as they are**
  (`DataSplit.convertToRawFiles()`): every split of an append table, and a primary-key bucket that
  is one sorted run, as after a full compaction. A primary-key table's data files carry Paimon's
  `_KEY_`, `_SEQUENCE_NUMBER` and `_VALUE_KIND` columns too; the scan reads only the columns a query
  names.
* **Refused, with the reason, rather than read wrongly:** a split that needs a merge on read (a
  bucket with more than one sorted run: the message suggests a full compaction, or the table's
  read-optimized view `t$ro`), and files that aren't Parquet or are read
  in part.
* **Columns are found by field id**, as for Iceberg (§5m): renames, reordering, columns dropped and
  added, INT widened to BIGINT and FLOAT to DOUBLE. Paimon allows other type changes too (FLOAT to
  STRING, or to a shorter VARCHAR, which cuts old values short); files written before one of those are
  refused. Paimon's writer gives its columns ids; a file without them is read by name if it was written with the current schema, else refused.
* **Deletion vectors** are applied as for Iceberg (§5m): Paimon's library reads each file's (32- or 64-bit),
  and the scan leaves those rows out. A primary-key table with `deletion-vectors.enabled` can then be
  read without a full compaction, as Paimon reads it.
* **The read-optimized view** (`t$ro`) reads only the compacted files, so a primary-key table that
  has had updates since its last full compaction can still be read, as of that compaction.
* **Time travel**: `plan(null, snapshotId)` reads an older snapshot.

`XolvePaimonTest` checks Xolve against Paimon's own reader, on tables written by Paimon's own writer
into a filesystem catalog (`PaimonSales`): partition pruning (2 of 16 files for `region == 3 &&
price > 20`), SQL with `IN` (4 of 16), time travel, a primary-key table refused before its full
compaction and read after it (one file per bucket, with the updates applied), the read-optimized
view after later updates, every cell of a table with deletion vectors (both kinds, and at each snapshot), and every cell after a series of schema
changes.

`./gradlew :xolve-paimon:paimonDemo -Pargs="rows=2000000"` (an append table partitioned by region,
4M rows in 16 data files; Paimon's reader given the same predicate, then Groovy for the arithmetic):

| query | files read | Xolve | Paimon reader + Groovy |
|---|---|---|---|
| GROUP BY region over all partitions | 16 of 16 | 59 ms | 374 ms |
| the same over `region IN (2, 5)` | 4 of 16 | **21 ms** | 138 ms |

Same groups and exact counts; sums agree within 1e-6.

**Not done:** splits that need a merge on read, ORC files, and the device (roadmap items 9 and 12).

## 5zd. Built: start-up, with a Leyden AOT cache and an on-disk kernel cache

A short-lived Xolve process (a CLI, a scheduled task, a function) spends most of its time before its
first answer. Project Leyden's AOT cache (JDK 25, [JEP 483](https://openjdk.org/jeps/483) and its
successors) keeps classes loaded and linked, with method profiles, from a training run; Xolve needs
no change to use it, and TornadoVM supports it. `StartupBench` times one process: start-up (process
start to `main`), the first query (which generates its kernel and compiles it with Groovy, counted
by `KernelCompiler.compileNanos`) and the same query again; 1M rows in 4 files, the demo's
filter, computed column and GROUP BY, as one fused kernel.

```
./gradlew startupLib                                  # the jars (the cache takes no class directories)
java -XX:AOTCacheOutput=build/startup.aot --add-opens=java.base/java.nio=ALL-UNNAMED \
     -Dxolve.kernelCache=build/kernels \
     -cp 'build/startup-lib/*' xolve.StartupBench build/startup-data cpu      # training run
java -XX:AOTCache=build/startup.aot ... (the same)                                       # with the cache
```

For the GPU, add `build/startup-lib-gpu/*` (TornadoVM's jdk22plus runtime and driver) to the class
path, `gpu` as the backend, and `-Dxolve.minGpuCost=0` (this kernel is cheap enough that Xolve
would otherwise keep it on the CPU). JDK 25, an Apple M4 Pro, best of three after the first runs
(Metal caches its compiled shaders):

| per process | CPU, no cache | CPU, AOT cache | GPU (Metal), no cache | GPU, AOT cache |
|---|---|---|---|---|
| start-up, to `main` | ~170 ms | ~135 ms | ~175 ms | ~125 ms |
| first query | ~1,010 ms | ~520 ms | ~950 ms | ~480 ms |
| of which Groovy compiling the kernel | ~410 ms | ~245 ms | ~395 ms | ~230 ms |
| the same query again | ~26 ms | ~35 ms | ~24–37 ms | ~31–62 ms |
| **whole process** | **~1.27 s** | **~0.73 s** | **~1.24 s** | **~0.69 s** |

The cache takes about 43% off a one-query process: start-up, and the compilers (Groovy's, and on
the GPU TornadoVM's) running from loaded, linked classes. The kernel classes themselves are made
while the query runs, so the cache can't keep them: Groovy compiling the kernel is still a third of
the first query. The repeat query is a little slower with the cache, consistently but by 10 ms or
so. The cache (58 MB here) is tied to the jars and the JVM it was trained with.

**The on-disk kernel cache** (`-Dxolve.kernelCache=dir`) keeps what the AOT cache can't: a kernel's
compiled classes. Its bytecode depends only on its source, the Groovy version and the `@GpuKernel`
transform, so those are the key (SHA-256), and a later process loads the classes instead of
compiling them. An entry is a directory of the class files and the source, written to a temporary
directory and renamed into place, so another process sees all of it or none. It is read only if its
source is exactly the kernel's, and a damaged entry is compiled again and replaced. TornadoVM reads
the loaded kernel's bytecode as before, through `KernelClassLoader`. `KernelCacheTest` checks the
round trip, a damaged entry and an entry whose source differs.

**In memory**, a process keeps the 1,000 kernels it used last (`-Dxolve.maxKernels`), at about 30 KB each, so a SQL
service whose queries all differ doesn't grow without end. A kernel that is let go is loaded from disk or compiled again if a query wants it.

| per process | neither | kernel cache | AOT cache | both |
|---|---|---|---|---|
| CPU: the kernel | ~410 ms compiled | 3–6 ms loaded | ~245 ms compiled | 3–6 ms loaded |
| CPU: first query | ~1,010 ms | ~600 ms | ~520 ms | ~275 ms |
| CPU: **whole process** | **~1.27 s** | **~0.89 s** | **~0.73 s** | **~0.47 s** |
| GPU (Metal): first query | ~950 ms | ~575 ms | ~480 ms | ~255 ms |
| GPU: **whole process** | **~1.24 s** | **~0.89 s** | **~0.69 s** | **~0.46 s** |

With both, a one-query process takes about 63% less than with neither. The kernel cache alone
leaves the rest of class loading (Arrow, Parquet, Groovy's runtime), which is what the AOT cache
removes; on the GPU, the first query still includes TornadoVM compiling the kernel for the device.
Train the AOT cache with the kernel cache already filled, so that it records the process as it will
run (without Groovy's compiler).

**A native image of the data path.** `NativeProbe` scans Parquet into Arrow and TornadoVM's arrays
and runs the host-side hash aggregate, generating no kernel (an image can't define classes at run
time: roadmap item 30). Built with GraalVM CE for JDK 25, after a tracing run for the metadata:

```
./gradlew startupLib
java -agentlib:native-image-agent=config-output-dir=build/native-meta --add-opens=java.base/java.nio=ALL-UNNAMED \
     -cp 'build/startup-lib/*' xolve.NativeProbe build/startup-data
native-image -cp <the jars in build/startup-lib> -H:ConfigurationFileDirectories=build/native-meta,<proxy hints> \
     --enable-native-access=ALL-UNNAMED -o build/xolve-probe xolve.NativeProbe
```

The proxy hints are `java.util.function` interfaces (and `Comparator`, `Runnable`, `Callable`) as
`"proxy"` entries: in an image Groovy coerces a closure to a functional interface through a dynamic
proxy, a path the JVM never takes, so the tracing run can't record it. Retrace after any change:
a reflective call the trace didn't see fails at run time. Arrow, parquet-java with Hadoop,
TornadoVM's arrays and Groovy's runtime all work in the image, with the JVM's answers exactly; the
executable is 56 MB and builds in about 40 s. 1M rows, 4 files, one process:

| | JVM (JDK 25) | native image |
|---|---|---|
| Parquet scan | ~140 ms | ~130 ms |
| hash aggregate | ~43 ms | ~45 ms |
| **whole process** | **~0.6 s** | **~0.21 s** |

Before the cast fix (§4) the native scan took 2.6 s.

## 5ze. Built: approximate aggregates with Apache DataSketches

```groovy
Query.parquet('events').aggregate(['region'], approxCountDistinct('user'), approxQuantile('amount', 0.5),
                                              approxQuantile('amount', 0.99, 'p99'), hllSketch('user'))
```

Approximation only when asked for by name: `approxCountDistinct` (HLL, BIGINT; about 1.6% relative
error at Spark's default `lgK` of 12), `approxQuantile` (KLL with k = 200, DOUBLE; about 1.65% rank
error) and `hllSketch` (the HLL sketch itself, binary, in the updatable form Spark's
`hll_sketch_agg` returns). Exact aggregates are never swapped for these. datasketches-java 6.2.0,
the version Spark 4.3 pins, so modules that share a class path with Spark agree.

* **In `HashAggregate`, never fused:** each group keeps a sketch (HLL_8, Spark's type) beside its
  sums and counts, in typed arrays, so the per-row loops have no cast (§4). The planner plans a
  query with a sketch aggregate unfused, on the host.
* **Values go in as Spark feeds them:** INT and BIGINT as longs, strings as their UTF-8 bytes with
  empty strings skipped. FLOAT and DOUBLE go in as doubles, which Spark's sketch functions don't
  take. NULLs are skipped; a group with no values estimates 0 distinct and a NULL quantile.
* **Interoperable, tested:** over the same Parquet, written by Spark in 3 partitions, Xolve's
  sketches have exactly the registers of Spark's `hll_sketch_agg` for INT, BIGINT and string
  columns in every group: their composite estimates are equal alone and in a union either way
  round. Spark's `hll_sketch_estimate` reads Xolve's bytes and returns Xolve's estimates. Plain
  estimates can differ slightly: one sketch built in a single pass uses HLL's order-dependent HIP
  estimator, while Spark merges its partitions' sketches, which can't. Both are within the error.
  Druid uses the same library and format, and merges these sketches (§5zze); Pinot reads none of DataSketches' HLL (§5zf).

`SketchAggTest` checks each estimate against a sketch built directly over the same values (equal),
and against the exact answers (within 3%), quantile ranks, serialising and merging, the empty and
NULL cases, and that sketches stay unfused; `SparkSketchTest` (xolve-spark) checks the registers
against Spark's.

## 5zf. Built: Apache Pinot as the serving layer (`xolve-pinot/`)

Pinot calls itself a database "for user-facing and agent-facing real-time analytics", and names
fraud detection decision engines as a use case, with fraud features computed elsewhere and
consumed by models. Xolve is that elsewhere: it scans the transactions, runs the fraud model fused
into the kernel (§5o), and aggregates per region and hour into rows that add up (counts, sums) and
sketches that merge. Pinot ingests the rows and serves any range of hours and regions in
milliseconds, merging the sketches at query time, to dashboards or to LLM agents writing SQL.

* **The sketches are the kinds Pinot reads from BYTES columns:** `cpcSketch` (DataSketches CPC, for
  `DISTINCTCOUNTCPCSKETCH`) and `kllSketch` (KLL, for `PERCENTILEKLL`), beside §5ze's. Pinot reads no
  DataSketches HLL: its HLL functions use stream-lib's format.
* **`PinotFraudJob`** writes the hourly rows as one Parquet file (192 rows for 8 regions; the writer
  now writes binary columns as plain BINARY, Pinot's BYTES). `PinotRest` creates the schema and table
  and ingests the file through the controller's `ingestFromFile`, then queries the broker: the JDK's
  HTTP client, no Pinot jars.
* **`PinotFraudTest`** runs against a QuickStart on localhost (and is skipped without one): Pinot's
  per-region sums equal Xolve's by-region query; its CPC distinct counts equal the same sketches
  merged by DataSketches (Pinot runs datasketches-java 9.1.0 and reads sketches written by 6.2.0)
  and are within 3% of the exact count; its p99 scores are within KLL's rank error of the exact ones.

```
docker run -d --name xolve-pinot -p 127.0.0.1:9000:9000 -p 127.0.0.1:8000:8000 apachepinot/pinot:1.6.0 QuickStart -type EMPTY
gradle :xolve-pinot:test :xolve-pinot:pinotDemo
```

`pinotDemo`, 1M transactions on the CPU: Xolve scores and aggregates them into 192 hourly rows with
sketches (1.3 MB of Parquet) in 1.65 s; Pinot ingests them in 0.5 s, then answers "by region, every
hour" in 13 ms and "by region, the night" in 7 ms, merging 24 and 6 hourly sketches per region. The
night stands out: p99 fraud scores of 0.55 to 0.71 against 0.25 to 0.44 over the whole day.

![Pinot's query console: the night's fraud risk by region, merged from the hourly sketches, in 26 ms](docs/img/pinot-query-console.png)

**A dashboard over Pinot** (Superset 6.1.0 in Docker, `PinotSupersetDemo` defining it through
Superset's REST API, `./gradlew :xolve-pinot:pinotSupersetDemo`): a database through Pinot's
SQLAlchemy driver (`pinotdb`) on Pinot's multi-stage engine (`use_multistage_engine=true`, which
takes the subquery a Superset virtual dataset makes), a dataset naming the regions, metrics that
are sums and sketch merges (`PERCENTILEKLL`, `DISTINCTCOUNTCPCSKETCH`), and four charts. Superset gets
its table from Pinot in 87 ms and the p99 score by hour in 66 ms; the table's sums match Xolve over
the transactions within 2e-7, and its CPC distinct counts are within 3%. KLL merges are randomised,
so Pinot's percentiles vary a little from query to query, within the sketch's error.
`xolve-pinot/python/superset_screenshot.py` takes the picture (Playwright on the installed Chrome).

![Superset over Pinot: expected frauds by region, the p99 fraud score by hour (the night peak), the amount at risk, and a table by region with merged percentiles and distinct counts](docs/img/pinot-superset-dashboard.png)

Setup, with Superset as in §5s:

```
docker network create xolve-net && docker network connect xolve-net xolve-pinot && docker network connect xolve-net xolve-superset
docker exec -u root xolve-superset sh -c 'uv pip install --python /app/.venv/bin/python pinotdb' && docker restart xolve-superset
./gradlew :xolve-pinot:pinotSupersetDemo -Pargs="user=<user> password=<password> data=$PWD/xolve-pinot/build/pinot-demo/tx-250000"
```

## 5zg. Built: Spark's partial aggregate inside Xolve's node

§5f found where Xolve's time under Spark goes: Xolve's parts are each fast, but every result row
then becomes a Spark row above Xolve's node, and for a GROUP BY Spark's own partial aggregate reads
all of them. Gluten's answer is to keep the operators above columnar too. Xolve now does the first
of those: the partial aggregate (the `HashAggregateExec` below the shuffle) is done inside Xolve's
node, so one row per group per task crosses into Spark rather than every row.

```sql
SELECT category, SUM(score) AS total, COUNT(*) AS n
FROM (SELECT category, <a 12-term float polynomial> AS score FROM sales
      WHERE qty * price > 100 OR qty IS NULL)
GROUP BY category
```

**How.** The rule (`XolveOverrides`) looks at each partial aggregate first. Spark evaluates an
aggregate's inputs (`SUM(price * qty)`) and computed keys inside the `HashAggregateExec` itself,
so they go into a Project over its child, which becomes one Xolve node as in §5e/§5f, the kernel
computing them with the rest. `XolvePartialAggExec` then replaces the aggregate whole, with its
output. Spark's aggregate expressions aren't rewritten: a rewritten function would get new buffer
ids that the final aggregate doesn't know. `SparkPartialAgg` reads the kernel's results in place,
with no compaction and no output batches:
* the filter's selection a byte of its bitmap at a time;
* values from the Arrow buffers on raw memory, each used column staged once per batch;
* group ids from open-addressing tables, with no boxing (a string key of up to 8 bytes is hashed
  and compared as one word);
* as the scan, a string key's groups by code rather than by its bytes. Parquet writers
  dictionary-encode low-cardinality strings, so each row of a column chunk is already an id into the
  chunk's dictionary. Xolve's scan maps each chunk's dictionary to scan-wide codes once
  (`StringCodes`: work per dictionary entry, not per row) and hands each batch's codes over with
  its strings. A page written without the dictionary (after it overflows) is coded a row at a
  time. Finding a row's group is then an array lookup. This is what Velox's dictionary vectors and
  cuDF's dictionary columns do.

**Spark's results to the bit.** Each buffer is what Spark's own update expressions compute:
* SUM of FLOAT or DOUBLE is `coalesce(sum, 0.0) + CAST(x AS DOUBLE)`, NULL until a value arrives;
* AVG is a DOUBLE sum (adding 0.0 for a NULL, as Spark does) and a BIGINT count;
* SUM of INT or BIGINT fails on overflow in ANSI mode and wraps outside it;
* MIN and MAX order NaN greatest and keep the first of equal values (0.0 and -0.0 too);
* COUNT(*) and COUNT(columns).

Values are added in row order, in double, so each group's partial sum is the one Spark's operator
would have produced from the same rows. The planner refuses, with the reason, anything else:
* floating-point keys, which need Spark's NaN and -0.0 normalization;
* DISTINCT and FILTER clauses;
* other functions (STDDEV, say);
* a buffer laid out differently from what it expects.

`SparkPartialAggTest` runs each query three ways over Spark's scan and as the scan:
Xolve's partial aggregate, Spark's over the same Xolve node, and Spark alone. Its data has NULL
keys, empty strings and strings longer than 8 bytes, NaN and -0.0, global aggregates, and a filter
that leaves no rows. Xolve's results equal Spark's over the same input, to the bit, every time;
over Spark's scan they are Spark alone's too.

As the scan, one caveat that predates this: Xolve's scan has a partition per file in path order,
while Spark orders files by size and packs small ones together. The final aggregate can then merge
the same partial sums in another order, and a DOUBLE result can differ from Spark alone's in its
last bits. The benchmark's files are the same size, so it doesn't show; splitting and ordering
files as Spark does is roadmap item 13. In the same way MIN and MAX can give 0.0 for Spark's -0.0, or the
reverse: the two are equal, and the first one merged is kept.

**Random queries.** `SparkRandomQueriesTest` draws filters, projections and GROUP BYs over a table of awkward
values (NaN, -0.0, the ends of INTEGER and BIGINT, changes of clock, NULLs), in several time zones, with ANSI mode
on and off, over both scans, and asks each of Spark with Xolve and without: the same rows to the last bit, or an
error from both. [Hegel](https://hegel.dev) draws the queries and cuts one that fails down to a few words. CI asks
150, always the same ones, of Spark 4.3 and of 4.2 (xolve-gluten); `./gradlew :xolve-spark:sparkRandom -Pargs="cases=5000 seed=7 backend=gpu"` asks others.
Its first 7,500 on the CPU agreed, MIN's zeros apart. On this Mac's GPU it found that tiny FLOATs are taken for 0
([§4](#4-platform-notes)); with those seen to, 4,500 agreed. Joins, ORDER BY ... LIMIT
and strings computed from strings aren't drawn yet.

**Results.** Spark's comparison (`./gradlew :xolve-spark:sparkDemo`), 10M rows, `local[2]`, best of
5, rows identical to Spark alone's:

| query | Spark alone | Xolve over Spark's scan | Xolve as the scan |
|---|---|---|---|
| float polynomial summed per category (Metal GPU) | 282 ms | 226 ms | **132 ms (2.1×)** |
| double haversine averaged per region (Xolve CPU) | 186 ms | **119 ms (1.6×)** | **119 ms (1.6×)** |

(Best of 10.) For the first, the string key's codes took the aggregate from about 110 ms to about
40 ms, summed over the two tasks.

On an Intel GPU (Windows, OpenCL, fp64), both queries again gave rows identical to Spark alone's.
There the polynomial's kernel ran on the GPU and the haversine on Xolve's CPU backend. In one run
(best of 3) on a machine with light background load, Xolve was faster than Spark alone in both:
300 ms as the scan against 424 ms, and 280 ms over Spark's scan against 391 ms. In that session
the same Spark plan varied by about 140 ms from run to run, so these numbers are indicative only.

Before this, the GPU query took 369 ms as the scan, against Spark alone's 279 ms (that run). Of that
time, Xolve's scan took 128 ms and its kernels 88 ms (summed over the two tasks); building the
filtered output took 101 ms, and then 9.2M rows went through Spark's partial aggregate. The partial
aggregate in Xolve now takes about 40 ms over the same rows, so the scan (about 120 ms) is the
largest part left. The scan still decodes the key's strings, though the aggregate reads only their
codes; skipping them is next.

**Where it runs.** The partial aggregate is on the host, in double, whichever backend ran the
kernel; that's what makes it exact on Metal, which has no fp64. A device-side aggregate can't give
Spark's DOUBLE sums to the bit even with fp64: a parallel reduction adds in another order. COUNT,
MIN, MAX and integer sums don't depend on the order, so those would stay exact, and DOUBLE sums would
need opting in. Next:
* skipping the key's strings in the scan when only their codes are read;
* the aggregate on the device over the codes (small-range INT keys, which §5d's fused aggregate
  already handles), on an Intel GPU and then NVIDIA;
* GPU hash aggregation for keys without a dictionary (roadmap item 1).

## 5zh. Built: Apache Kyuubi in front of Spark with Xolve

Apache Kyuubi is a multi-tenant gateway: BI tools and notebooks connect over JDBC, ODBC or REST, and
Kyuubi starts Spark (or Flink, Trino, Hive, a JDBC database) engines for them, shared per user,
group or server. A Kyuubi Spark engine is an ordinary Spark application, so Xolve goes in with
configuration alone, as Gluten does in Kyuubi's own deployment guide. Nothing in Kyuubi changes:

```properties
spark.sql.extensions=xolve.spark.XolveSparkExtensions
spark.jars=<xolve-spark.jar, xolve.jar, Groovy, TornadoVM>
spark.driver.extraJavaOptions=<the opens and --enable-preview of §5e>
```

`./gradlew :xolve-spark:kyuubiDemo` downloads Kyuubi 1.13.0 and Spark 4.3.0 (binary releases,
checked against their SHA-512 files), starts a Kyuubi server on localhost with an embedded
ZooKeeper, and connects over Kyuubi's JDBC driver. The first statement makes Kyuubi spark-submit a
Spark engine (Kyuubi 1.13 ships its engine for Scala 2.13, so Spark 4.3 works). Over that one
session, each aggregate query of §5zg runs with `SET spark.xolve.enabled=false` and then `true`; the
rows are compared and the best times printed, and Xolve's decisions are read from the engine's log.

| 10M rows, `local[2]`, Apple M-series, best of 3, over Kyuubi's JDBC | Spark alone | with Xolve |
|---|---|---|
| float polynomial summed per category (Metal GPU) | 331–452 ms | **248–266 ms** |
| double haversine averaged per region (Xolve CPU) | 226–237 ms | **133–156 ms** |

(The ranges are over three runs of the demo.) In both, the rows were identical to Spark alone's, the
partial aggregate ran inside Xolve's node, and Xolve scanned the Parquet files itself. The GPU query's
kernel ran on Metal: a TornadoVM fallback writes an `[xolve]` line that the demo would show, and
there was none.

What it showed:
* **EXPLAIN doesn't show Xolve under adaptive execution.** Spark applies columnar rules per query
  stage as the query runs, so `EXPLAIN` over JDBC prints the plan before Xolve's rule runs on it. The
  demo reads Xolve's decisions from the engine's log, which works because client, server and engine
  share a machine. Kyuubi's plan-only modes, or Xolve's decision reported through a Spark metric,
  would serve on a cluster.
* **Kyuubi numbers each new engine's log upwards** (`kyuubi-spark-sql-engine.log.0`, `.log.1`,
  ...), so the newest log is the last one written, not `.log.0`.
* **Spark's own jars must win.** Xolve's runtime class path shares Arrow, Netty, Jackson and Scala
  with Spark. The demo passes only the jars Spark doesn't have, by artifact name, through
  `spark.jars`; Spark's class loader then finds the extension, Groovy and TornadoVM.
* **The engine is a separate JVM with its own lifetime.** Stopping the server leaves the Spark
  engine running until its idle timeout, so the demo stops it too, by its command line. It can
  take a while to exit after SIGTERM, so it is killed after a grace period.
* **A shared engine means a shared device.** At the USER share level every session of a user runs
  in one engine JVM, and on a GPU machine that is one device for all of them. Xolve has no device
  scheduling across concurrent queries yet (roadmap item 8 covers memory; the device is the same
  question).

Kyuubi 1.13.0 also ships a Data Agent engine: a LangChain4j ReAct agent that sends its SQL back
through Kyuubi, configured with an OpenAI-compatible endpoint. jitLLM in process, behind such an
endpoint or a provider, would keep that loop inside the JVM (roadmap item 34).

**Xolve as a Kyuubi engine of its own, beside Apache Doris.** Kyuubi's JDBC engine fronts databases
through dialects it finds with ServiceLoader (Doris, MySQL, PostgreSQL, ClickHouse...). `xolve-kyuubi`
adds one for Xolve: `XolveDialect` and `XolveConnectionProvider` (Java, for the JDBC engine's Scala
2.12), reaching Xolve's Arrow Flight SQL service (§5s) through Arrow's Flight SQL JDBC driver, so
Xolve's own SQL runs behind Kyuubi with no Spark at all. A session picks it with
`kyuubi.engine.type=JDBC` and `kyuubi.engine.jdbc.type=xolve`.

`./gradlew :xolve-kyuubi:kyuubiJdbcDemo` runs one Kyuubi server in front of two JDBC engines, Xolve and
Doris (`apache/doris:all-in-one-4.1.5` in Docker, its ports on localhost only). Xolve writes 1M sales
rows to Parquet, keeping the expected sums as it goes; Xolve's Flight SQL service serves the file,
and Doris stream-loads the same file (in 0.5 s). The same GROUP BY then runs on both through Kyuubi's
JDBC:

| 1M rows, Apple M-series, best of 3, through Kyuubi | answer | time |
|---|---|---|
| Kyuubi's JDBC engine, `xolve` (Arrow Flight SQL to Xolve) | as expected | 48 ms |
| Kyuubi's JDBC engine, `doris` (MySQL protocol to Doris) | as expected | 36 ms |

Counts are exact on both; the sums, of FLOAT columns, agree with the expected (double) sums to float
precision (1e-5 relative). A single small query, so the times are mostly the path through Kyuubi.

What it took:
* **`SELECT 1`.** Kyuubi's JDBC engine runs an initialization query when it starts, `SELECT 1` by
  default, the health check JDBC pools and BI tools send too. Xolve's SQL front end refused it (a
  SELECT without FROM is Calcite's `LogicalValues`), and the engine then stopped itself, quietly: it
  finished the session already open, so the first query worked and the second was rejected. Xolve's
  SQL now runs constant rows (`SELECT 1`, `VALUES (...)`: INTEGER, floating-point, DECIMAL as DOUBLE
  and character literals).
* **`kyuubi.engine.jdbc.driver.class` must be set**, even though the connection provider names its
  driver.
* **Settings as connection properties.** Arrow's driver needs `useEncryption=false`, and a JDBC URL
  with `?` and `=` inside a Kyuubi JDBC URL is ambiguous, so the demo passes every session setting as
  a `hiveconf:` connection property, and the driver's options through
  `kyuubi.engine.jdbc.connection.properties`.
* **An engine per subdomain.** At the USER share level the two JDBC engines would be one; each session
  names its own `kyuubi.engine.share.level.subdomain` (with the run's time, so an engine of an earlier
  run, still stopping, is never reused).

**A shared engine, a shared device.** At Kyuubi's USER and GROUP share levels many sessions run in one
engine JVM, and on a GPU machine they share one device; so does a Spark executor's tasks, or a Flight
SQL service's clients. `DeviceGate` (core) now shares it: at most `xolve.gpu.slots` batches (default 2)
run on the device at a time, and when all are taken a batch runs on the CPU backend
(`xolve.gpu.whenBusy=cpu`, the default) or waits (`wait`). The CPU runs the same generated kernel, and with strict
floating point its results are the device's, so a query can mix the two batch by batch; a kernel's
`ranOn` says `cpu (device busy)` when it did. `./gradlew deviceShareDemo` runs a heavy float GROUP BY
from 4 sessions at once, 3 times each, over 4M rows, Apple M-series (Metal), every answer the CPU's:

| setting | 12 queries | device batches | waited | to the CPU |
|---|---|---|---|---|
| the CPU only | 391 ms | – | – | – |
| 1 slot, wait | 868 ms | 744 | 740 (2,056 ms) | 0 |
| 2 slots, wait | 579 ms | 744 | 731 (743 ms) | 0 |
| 1 slot, the CPU when busy | **307 ms** | 146 | 0 | 598 |

The CPU when busy is fastest here, the device and the cores working at once, so it is the default;
`wait` is there for a large discrete GPU that is worth waiting for. `DeviceGateTest` checks the gate
without a GPU: never more batches on the device than slots, and the busy ones on the CPU when asked.

**Not done yet** (roadmap item 34): jitLLM for the Data Agent engine, because jitLLM's OpenAI-compatible
server (`OpenAIServer`, `/v1/chat/completions`) doesn't return tool calls, which the agent's ReAct
loop needs (jitLLM's own API has them, `ChatContent.ToolCall`); and the demos on a cluster.

## 5zi. Built: Apache Fluss log tables (xolve-fluss)

Apache Fluss is Flink's streaming storage. A log table's records sit in its tablet servers as Arrow
record batches (the ARROW log format, the default), and Fluss 1.0's log scanner can hand them over
as batches of plain Arrow vectors: `LogScannerImpl.pollRecordBatch`, marked internal and kept off the
public API for now, decodes each batch with plain Arrow's `MessageSerializer` (Fluss leaves Arrow
to its user as a "provided" dependency, so these are Xolve's own Arrow classes, not a shaded
copy). So no row is decoded between Fluss and Xolve's kernels:

```groovy
def sales = new XolveFluss(connection, TablePath.of('shop', 'sales'))
sales.query().filter('price > 20 && qty != null').aggregate(['region'], count(), sum('price')).execute()
```

**How.** A query reads a bounded snapshot. `FlussScan` lists each bucket's earliest and latest
offsets when the query starts, subscribes every non-empty bucket from the beginning, and polls
until each is read up to its latest offset, trimming the batch that crosses it. Records appended
while it runs are left for the next query. Fluss's batches can be small (below), so their rows are
gathered into Xolve batches of up to 64K rows: numeric values a buffer range at a time into
Xolve's device columns, strings and null bits
value by value. A TIMESTAMP's number of digits decides the unit Fluss keeps it in, from seconds to nanoseconds, and Xolve makes
them microseconds. Columns of types Xolve doesn't take (anything but INT, BIGINT, FLOAT, DOUBLE, STRING, DATE and
TIMESTAMP) are left out, and named. Refused, with the reason:
* primary-key tables: their log is a changelog (CDC), and their state lives in RocksDB, not Arrow;
* a log format other than ARROW;
* partitioned tables (not yet).

Fluss's Arrow batch scan has no projection: it reads every column.

**Checked.** `XolveFlussTest` (5 tests) runs Fluss's own in-process cluster (ZooKeeper, a
coordinator and a tablet server, from `fluss-server`'s test jar), so no Docker is needed. 50,000
rows with NULLs and strings come back value for value as Fluss's row scanner returns them, in one
Xolve batch and in 1,000-row batches (Fluss's batches split across them). A GROUP BY agrees with the
row scanner. A scan reads the snapshot at its start (rows appended after it are not read; the next
query reads them). Primary-key and INDEXED-format tables are refused, and an empty table has no rows.

**Results.** `./gradlew :xolve-fluss:flussDemo`: 1M rows appended to a 4-bucket log table, then a
GROUP BY (count, two sums, a filter) two ways, Xolve over Fluss's Arrow batches and a JVM loop over
Fluss's row scanner, which is what a JVM consumer of Fluss writes today. Apple M-series, Xolve's CPU
backend, best of 5, the same answers both ways:

| how the table was written | Fluss batches | Xolve | row loop |
|---|---|---|---|
| Fluss's writer, defaults (5 runs of the demo) | 101,873, about 9 rows each | 713–747 ms | **575–615 ms** |
| dynamic batch sizing off (completed runs only, see below) | 145–371, 1,400–2,700 rows each | **124–149 ms** | 263–288 ms |

The batch size decides it. Fluss's writer sizes batches dynamically, starting small and growing with
throughput, and against an in-process cluster it sent about 9 rows a batch. Xolve then spends most
of its time polling (567 ms of about 720 for 100,000 fetched batches), and the row loop wins.
Gathering them into 16 Xolve batches already took Xolve from 2,173 ms to about 720 ms. With
`client.writer.dynamic-batch-size.enabled=false`, batches held thousands of rows and Xolve took
about half the row loop's time.

**An open issue.** With dynamic batch sizing off, most runs stalled: some buckets stopped being
served at around offset 215,000–270,000 of about 280,000, and no records came for 30 s. Fluss's own
row scanner stalled the same way, with no Xolve code involved. Raising
`client.scanner.log.fetch.max-bytes-for-bucket` to 4 MB didn't help, and 512 KB writer batches
stalled more often. With Fluss's default writer, 5 runs of 5 completed. So the demo uses the defaults,
and the stall is to be reproduced against a real Fluss cluster, outside the test harness, and taken
to the Fluss community.

## 5zj. Built: Apache Celeborn as Spark's shuffle, under Xolve

Apache Celeborn is a remote shuffle service: Spark's (and Flink's) shuffle data go to Celeborn
workers rather than each executor's local disks. It is data in motion between stages, and Xolve's
fusion stops at the shuffle: the partial aggregate of §5zg is the last thing Xolve does before it,
and it hands Spark ordinary rows. So Celeborn should carry them with configuration alone, and it
does. Nothing of Xolve's changes:

```properties
spark.shuffle.manager=<Celeborn's shuffle manager>
spark.serializer=org.apache.spark.serializer.KryoSerializer
spark.celeborn.master.endpoints=localhost:9097
spark.celeborn.client.spark.shuffle.writer=hash
spark.shuffle.service.enabled=false
spark.sql.adaptive.localShuffleReader.enabled=false
```

`./gradlew :xolve-spark:celebornDemo` downloads Celeborn 0.7.0 (its binary release, checked against
its SHA-512 file), starts a master and a worker on localhost, and runs §5zg's aggregate queries in
a Spark session with Spark's own shuffle and then in one with Celeborn's, each with Xolve off and on.
It stops the worker and master at the end.

**A shim for Spark 4.3.** Spark 4.3 splits shuffle managers into blocking ones (materialized
shuffles, the classic kind) and pipelined ones, and requires `spark.shuffle.manager` to be a
`BlockingShuffleManager`. Celeborn 0.7's manager was written against Spark 4.0's `ShuffleManager`,
which had the one method the new interface adds (`shuffleBlockResolver`), so Spark refuses it. The
demo's `CelebornShuffleManager` extends Celeborn's manager and declares the interface, changing
nothing else; it is for the demo only, until Celeborn supports Spark 4.3 itself.

| 10M rows, `local[2]`, Apple M-series, best of 3 | Spark alone | with Xolve |
|---|---|---|
| float polynomial per category, Spark's shuffle | 262–311 ms | **147–216 ms** |
| float polynomial per category, Celeborn's shuffle | 317–345 ms | 364–379 ms |
| double haversine per region, Spark's shuffle | 198–208 ms | **115–134 ms** |
| double haversine per region, Celeborn's shuffle | 256–317 ms | 330–345 ms |

(The ranges are over three runs of the demo.) In every case the rows were identical all four ways,
and Celeborn's worker held the shuffle data (8,424 bytes: both partial aggregates leave a few rows
per task to shuffle).

**An open question.** With Celeborn's shuffle, Xolve lost its gain: it was 28–74 ms slower than
Spark alone, run after run. It isn't the order of the sessions (Celeborn's first gave the same),
nor the order of the runs within the Celeborn session (Xolve on first gave the same, so it isn't the
shuffles a session keeps registered, CELEBORN-2465), nor the Kryo serializer Celeborn's settings
bring (Kryo with Spark's shuffle left Xolve fast). It is
in the map stage, where Xolve's partial aggregate feeds Celeborn's writer: with Xolve's partial
aggregate off (`spark.xolve.partialAgg=false`), Celeborn added about the same 50–80 ms to every
combination, and with it on, Xolve's map tasks took over 100 ms longer under Celeborn than under
Spark's shuffle, for 8 output rows. The cause is still to be found (`stages=true` prints each last
run's stage times). The data at stake is small here, since a partial aggregate shrinks the shuffle;
what Celeborn is for, large shuffles, comes with Xolve's columnar shuffle (roadmap items 15, 35).

## 5zk. Built: GINQ over Xolve results, and GINQ's SQL backend over Xolve

GINQ is Groovy's built-in query language (`GQ { from ... where ... select ... }`). There are two
ways to use it with Xolve: over the rows Xolve returns, which works in Groovy 6 today, and as SQL
that Xolve itself runs, through GEP-26's SQL backend (a preview of Groovy 7).

**Over a result** (`GinqExample`, `./gradlew :xolve-groovy:ginqDemo`). Xolve runs the heavy part
(a filter, a projection and a GROUP BY over 4M rows, fused into one kernel, giving 8 rows). GINQ then
joins those 8 rows with an in-memory table, filters, orders and keeps three. Nothing moves from GINQ
to Xolve: GINQ only sees the answer, so this suits small answers. `GinqOverResultsTest` checks it
against plain Groovy over the same rows.

**As SQL.** GEP-26 (`groovy-ginq-sql`, [apache/groovy#2658](https://github.com/apache/groovy/pull/2658))
translates a GINQ query to SQL as it compiles:
`GQL(provider: 'native-sql', dataSource: sql) { from s in 'sales' ... }`. A construct it can't
translate is a compile error. Captured variables become `?` parameters, and `groovy.sql.Sql` runs
the statement. The native provider writes ANSI SQL. The `jooq-sql` provider renders through jOOQ, at
compile time only, for a named dialect. Xolve needed two changes for this:

* **Parameters in Flight SQL** (`XolveFlightSqlServer`). Prepared statements took no parameters
  before (§5s). Now:
  * **Typing:** Calcite's validator infers each `?`'s type from where it's used
    (`XolveSql.parameterTypes`). The prepared statement reports those types as its parameter
    schema, which JDBC drivers need in order to bind values.
  * **Planning:** the result schema comes from planning the statement with a placeholder of each
    type.
  * **Binding:** the values arrive over DoPut as an Arrow batch. They're bound into the SQL as
    literals (`XolveSql.bind`): numbers as written, strings quoted, with any quote doubled. A `?`
    inside a string, a quoted name or a comment isn't a parameter. NaN, infinities and other types
    are refused.
  * **Handles:** the new handle carries both the SQL as prepared and the SQL as bound (Flight SQL's
    stateless form), so the statement can be bound again with new values. `XolveFlightSqlTest`
    binds one JDBC prepared statement twice, through Arrow's Flight SQL JDBC driver.
  * **Why literals:** binding values as literals means the plan is the one the same SQL would get
    written by hand, so file pruning and kernel constants work as they always do.
* **Null-safe equality.** GINQ's `==` is Groovy's null-safe equality, so the provider writes
  `s.region IS NOT DISTINCT FROM ?`.
  * Calcite expands that into `= ... OR (... IS NULL AND ... IS NULL)`. With a bound value the
    second half can never be true, but it reached Xolve's kernels as an extra `IS NULL` test.
  * Calcite's `FILTER_REDUCE_EXPRESSIONS` now simplifies filter conditions. It's applied to filters
    only: projections, whose values must match bit for bit, aren't constant-folded.
  * **Not every condition may be simplified.** Calcite's simplifier takes NULL for false where a filter would, and can do so inside an
    `IS NOT FALSE` or an `IS NOT TRUE`, where the two differ: `(NOT (k IS NULL OR k < 5)) IS NOT FALSE` becomes `(k >= 5) IS NOT FALSE`, which a NULL `k` passes.
    It writes those itself for a CASE inside a condition, so a query needn't have one. `XolveSql.conditionsToKeep` looks for both, and such a
    query is planned with its conditions as they were written. The others, with AND, OR, NOT and comparisons alone, are simplified as before:
    in 8,000 random ones, each as a filter and as a projection, no answer changed. jitSQL uses the same simplifier, so `xolve-jitsql` leaves those queries to Xolve.
    When this can go is in [what Xolve is waiting for](NOTES.md#waiting-on-other-projects).
  * The tests of every module that uses Xolve's SQL pass with it (74 tests in ten modules).

**The demo** (`xolve-ginq`, `GinqSqlDemo`, `./gradlew :xolve-ginq:ginqSqlDemo`):
* **Engines:** the same four GINQ queries on Xolve (its Flight SQL service, through Arrow's Flight
  SQL JDBC driver) and on Apache Doris 4.1.5 (Docker, ports on localhost, the same Parquet files
  stream-loaded).
* **Providers:** the native provider for Xolve, whose Calcite reads `FETCH FIRST ? ROWS ONLY`. For
  Doris, jOOQ's MySQL dialect (`LIMIT ?`, `<=>`), since the native provider has a single, ANSI
  dialect for now.
* **Two Groovy versions:** the client runs on Groovy 7.0.0-SNAPSHOT, while Xolve's server runs in
  its own JVM on Xolve's Groovy 6, so the two never share a classpath. The demo starts and stops
  the server itself.
* **In the build only when the snapshot is there:** the module is included only when
  `groovy-ginq-sql` 7.0.0-SNAPSHOT is in `~/.m2`, so CI doesn't build it.
* **Output:** each query prints the SQL each engine received, with its parameters.

| query (4M rows, M-series Mac, best of 3, indicative) | Xolve | Doris | answers |
|---|---|---|---|
| revenue per category, `price > ?`, GROUP BY, ORDER BY | 198 ms | 46 ms | the same |
| orders per region, `price < ?`, GROUP BY, HAVING `COUNT(*) > ?` | 79 ms | 60 ms | the same |
| the five dearest orders in a region: `==`, ORDER BY, LIMIT `?` | 946 ms | 27 ms | the same |
| orders per region, `category == ?` (a string predicate) | refused; 121 ms since §5zm | 18 ms | the same since §5zm |

Doris is faster on every query, as expected:
* It holds the rows in its own storage, while Xolve reads the Parquet files for every query.
* Xolve sorts on the host: the top five reads all of the region's rows, about 500,000, and sorts
  them there.
* The refusal was a documented limit (strings or dictionaries in kernels, item 5 of the roadmap).
  Its reason now says so ("Xolve's kernels compute and compare numbers; strings pass through"),
  where before it named the placeholder literal. Since §5zm the query runs on Xolve (121 ms), with
  Doris's answer.

What the demo shows is GINQ written once and translated twice: Xolve takes the ANSI form as a
plain Calcite client would, and gives the same answers as Doris.

**Not done:** Spark through Kyuubi as a third engine. Kyuubi's Hive JDBC driver binds parameters on
the client, and Spark SQL reads MySQL's `<=>` and `LIMIT`, so jOOQ's MySQL dialect might serve it.
Mixed mode (GINQ over a database result and a collection together) isn't in GEP-26's reference
implementation yet.

## 5zl. Built: Apache Kafka, through Iceberg

Xolve is a batch engine. Kafka holds a stream, as records in a log, usually Avro. Xolve's gain
comes from fused kernels over Arrow columns, so the question is where the records become columns.
There are three places, best first:
1. **Through the lake.** A Kafka Connect sink writes the topic to Iceberg, and Xolve queries the
   table (built here).
2. **Inside a stream engine.** Flink or Spark own the consumer, the offsets and the windows, and
   Xolve runs inside their batches (§5b, §5e).
3. **A bounded Kafka read in Xolve itself** (roadmap item 38).

**The demo** (`xolve-kafka`, `KafkaIcebergDemo`, `./gradlew :xolve-kafka:kafkaIcebergDemo`).
Everything is Apache:
* **Kafka:** `apache/kafka-native` 4.4.0 in Docker, as one KRaft node with its port on localhost.
* **Kafka Connect** 4.3.2 runs standalone, in a JVM of its own, so the sink's classpath stays apart from
  Xolve's. It is the newest that Iceberg 1.12's sink, built against 3.9, runs on
  ([4.4 isn't](NOTES.md#waiting-on-other-projects)).
* **The sink:** Apache Iceberg's own (`IcebergSinkConnector`, 1.12.0), with:
  * a Hadoop catalog;
  * an auto-created table, partitioned by region;
  * a commit every 5 seconds, coordinated over a control topic.
* **Avro:** the sales rows are produced as Avro binary records. They reach Connect through
  `AvroBinaryConverter`, a small converter with the schema agreed up front (as a schema registry
  would supply it), where Avro in Kafka usually means a registry's converter.
* **Xolve:** after each wave it loads the table with `XolveIceberg` (§5m), unchanged, and checks two
  queries against the rows as they were produced: a GROUP BY, and one region alone, which shows the
  partition pruning.

| 1M rows a wave, M-series Mac (indicative) | wave 1 | wave 2 |
|---|---|---|
| produced to Kafka (one thread, Avro encoding included) | 8.6 s | 8.1 s |
| committed by the sink, from the first record | 20.1 s | 17.2 s |
| data files and snapshots in the table | 32 files, 2 snapshots | 72 files, 5 snapshots |
| Xolve's GROUP BY over the latest snapshot (best of 3) | 105 ms | 108 ms |
| `region = 3`: files read | 4 of 32 | 9 of 72 |

**What it shows.**
* **Commits make files.** Each commit adds a file for each Kafka partition and region that a task
  saw, so the table's layout depends on when commits fall.
  * In an earlier run the first wave landed in 16 files and the query took 46 ms; here 32 files took
    105 ms.
  * Freshness costs file count, which is the usual trade-off of streaming into a table. Iceberg's
    compaction (rewriting data files, which isn't run here) is the remedy.
* **The answers match the produced rows, though the low digits vary between runs.** The revenue
  sums agree within 1e-5. They differ between runs in about the seventh significant digit, because
  SUM over a FLOAT column depends on the order of the rows, and the sink lays the rows out
  differently each time.

The Kafka and Avro side takes no Xolve code: it's configuration plus one converter for the demo.
Xolve works on the Parquet files the sink writes. A query sees what has been committed, up to one
commit interval behind the topic.

## 5zm. Built: string predicates and DATE columns

Before this, a filter on a string column was the most common refusal. It appeared in the Beam
tables (§5i), in the GINQ demo (§5zk), in Superset's filters (§5s) and in Ossie's metrics (item 24),
and each refusal sent the whole query back to the engine.

**Strings stay off the device.** Kernels read numbers only, so a string predicate is evaluated on
the host and its answer handed to the kernel as a number:
* **The IR node.** `StrPred` is a string column against constants: `=`, `<>`, `<`, `<=`, `>`, `>=`,
  `IN`, `LIKE`, `IS NULL` and `IS NOT NULL`.
* **The host step.** At build time the planner gives each predicate a hidden INT column (`#str0`,
  `#str1`...), and a `StringPredicateOperator` fills it on the host with 1, 0 or NULL. The kernel
  sees `#str0 == 1`.
* **What follows from that:**
  * a string predicate combines with the rest of the filter or a CASE in one kernel: AND, OR, NOT, `IS [NOT] TRUE` and `IS [NOT] FALSE`
    and three-valued logic, on the CPU or the GPU;
  * the hidden columns are the planner's own and never reach the output.
* **Once per distinct string.** Where the scan gives scan-wide string codes (`StringCodes`: each
  Parquet dictionary page mapped once), the predicate is tested once per distinct string, and each
  row looks up its code's answer. Elsewhere (ORC, another engine's batches, rows after a join)
  strings are tested row by row, on the bytes, without decoding.
* **The order of strings.** Comparisons use UTF-8 bytes, unsigned, which is code point order:
  Spark's order and the order of Parquet's statistics. `LIKE` takes `%` and `_`, and a backslash
  escapes (SQL's `ESCAPE` is translated to it).
* **Pruning.** Row groups are pruned by string min and max: `=`, `IN`, `<>`, the ranges, and
  `LIKE` by its literal prefix. Over seven files, one per category, `category = 'music'` reads one
  file and `LIKE 'ga%'` reads two.

**Where the predicates come from:**
* **The DSL:** `category == 'books'`, `category in ['books', 'toys']`, `category.startsWith('ga')`
  (also `endsWith`, `contains`, `like('g_r%')`), `review == null`. A closure's captured `String`
  locals work too. A string anywhere else (in arithmetic, say) is refused, with its place.
* **SQL, through Calcite:** string comparisons with literals, `IN` (Calcite's SEARCH, expanded into
  ORs and merged back into one IN), `LIKE` with or without `ESCAPE`, and `IS [NOT] NULL`. A CHAR
  literal's trailing spaces are dropped (SQL's PAD SPACE). Functions of strings (below). Still refused, with
  the reason: two string columns compared with each other, and functions of strings not listed below (`INITCAP`...).
* **The other front ends** reach Xolve through this SQL path, so they gain it unchanged: Flight
  SQL, Superset, GINQ's SQL backend, Beam and Wayang, and the Kyuubi JDBC engine. GINQ's
  `category == 'garden'` (§5zk) runs in 121 ms and gives Doris's counts.
* **Spark** has its own path, because `SparkTranslator` builds its own kernel inputs:
  * **Translation:** string columns against literals (comparisons, `IN` and `InSet`, `LIKE` with
    its escape character, `startswith`, `endswith`, `contains`, `IS [NOT] NULL`) become host
    predicates, each an INT input of the kernel.
  * **Filling the inputs:** the executor fills them each batch with `HostStringTest`, the helper
    `StringPredicateOperator` also uses. Over Spark's scan, it reads Spark's vectors row by row;
    as the scan, Xolve's scan gives the columns' codes.
  * **Explained:** the decision names the predicates as Spark wrote them, `(cat == 'books')`.
  * **Tested:** `SparkIntegrationTest` (eight string filters: non-ASCII values, `%` in a value,
    NULLs, an 11-value IN that Spark makes an InSet, CASE) and `SparkPartialAggTest` (string
    filters before Xolve's partial aggregate) give Spark alone's rows, over Spark's scan and as the
    scan.
  * **Measured:** `sparkDemo` on 10M rows, best of 3, with the polynomial on the Metal GPU. A
    string filter before the polynomial aggregate per category gives identical rows. The times:
    Spark alone 261 ms, Xolve over Spark's scan 372 ms, Xolve as the scan 176 ms. As the scan, the
    strings are tested once per distinct value. Over Spark's scan, each row's string is read from
    Spark's vector, which costs more than Spark saves; dictionary-aware reading of Spark's vectors
    is a follow-up.

**DATE** is a 32-bit day count since 1970-01-01, the layout of Parquet's DATE and of Arrow's
`DateDayVector`:
* **On the device** it's an INT column (`DeviceColumn.isDate32`), so comparisons and `BETWEEN`
  need no new kernels, and the INT pruning applies.
* **Out of the query** it keeps its type: a pass-through column, a GROUP BY key and a result row
  are dates, and results give `java.time.LocalDate`.
* **Literals:** SQL's `DATE '2026-02-01'`, the DSL's `date('2026-02-01')`, and a closure's
  `LocalDate` locals.
* **Parts of dates, and dates worked out** (`DateFn`): year, quarter, month, day, day of the year, ISO
  weekday, ISO week and the year that week belongs to; the first day of the year, quarter, month or week; days and months added; and the boundaries
  between two dates. In SQL they are `EXTRACT`, `YEAR(d)` and its like, and `FLOOR(d TO MONTH)`, plus
  `XOLVE_DATE_TRUNC`, `XOLVE_DATEADD` and `XOLVE_DATEDIFF`, named so because engines disagree on what the plain
  names mean. In the DSL: `year(day) == 2024`, `trunc(day, 'month')`.
* **Weeks.** The SQL standard has no week. `EXTRACT(WEEK ...)` is ISO 8601's, as Calcite, PostgreSQL, DuckDB and
  Spark have it, and goes with `EXTRACT(ISOYEAR ...)`, not `YEAR`: 1 January 2027 is in week 53 of 2026, so a
  GROUP BY year and week would file it at the end of 2027. `FLOOR(d TO WEEK)` is refused: Calcite's own runtime
  gives the Sunday, where Xolve gave the Monday; `XOLVE_DATE_TRUNC('week', d)` says which.
* **`CURRENT_DATE`** in SQL is today in the session's time zone, as the standard has it:
  `XolveSql.timeZone('Australia/Brisbane')`, or the JVM's zone. It is read once for a statement and becomes a
  literal before planning, so it prunes row groups (§5w) as a date written out would.
  `XolveSql.statement { }` makes several queries one statement, and `clock(...)` fixes the time, for tests and for
  reports as of another day.
* **How:** whole-number arithmetic on the day count, in the kernel. Groovy's `/` isn't a device's integer
  division, so each is done in float and then put right in ints, which makes the result exact however a
  GPU rounds. `DateFnTest` checks all 22 functions against `java.time` for every day from year 1 to year 9999, and
  `testGpu` does the same on Metal. Over 4M rows on the CPU, `WHERE YEAR(d) = 2022` took 38 ms, a comparison with
  a date 24 ms, and a GROUP BY month 102 ms against 93 by the date itself.
* **Pruning by a function of a date** (`Ranges`): files keep a column's smallest and largest value, not those of its year, so
  `YEAR(d) = 2022` is pruned as `d >= 2022-01-01 AND d < 2023-01-01`. That holds for any function that never goes
  down as the date goes up: the year and ISO year, truncation, the date of a timestamp, an interval added, units since a fixed date. Each
  reaches a value at one point, which a binary search finds, so there is no rule per function. It skips row groups
  in Parquet, stripes in ORC (dates), and files and partitions in Iceberg and Paimon. The month or the hour repeats, so
  neither prunes. The filter itself still runs as written. `RangesTest` compares 22 functions with six operators
  on every day of two years and 2,000 timestamps. On 400,000 rows in date order, a year read 2 of 7 row groups and a month 1.

**TIMESTAMP** (without a time zone) is a 64-bit count of microseconds since 1970-01-01, Arrow's
`TimeStampMicroVector`; results give `java.time.LocalDateTime`:
* **On the device** it's an int64 column. All the arithmetic is made of one new operation, `FloorDiv`: a
  64-bit number divided by a constant and rounded down. The hour is one such division less 24 of another,
  the day is a third, and from the day on it's `DateFn`'s functions (`TimeFn` puts them together).
  Dividing is done in float and put right in 64-bit integers, as for dates, so it needs no double and is exact on
  Metal too.
* **Files:** Parquet's milliseconds are multiplied up. Nanoseconds (pandas writes them) are read if they
  are whole microseconds; one that isn't stops the query, rather than being cut short. The statistics of all three prune
  row groups. A UTC-adjusted column is a TIMESTAMP WITH TIME ZONE (below).
* **SQL:** literals, comparisons (with a DATE too, or a string constant), `EXTRACT` with `HOUR`, `MINUTE` and
  `SECOND` (whole, as Calcite types it), `FLOOR(ts TO HOUR)`, `CAST` to and from DATE, `ts - INTERVAL '7' DAY` (a constant
  interval, for a DATE too), the `XOLVE_` functions with hours, minutes and seconds, GROUP BY, MIN, MAX and COUNT, and
  ORDER BY ... LIMIT. `CURRENT_TIMESTAMP` and `LOCALTIMESTAMP` are the session's local time, once a statement, to
  the microsecond. Constant arithmetic is done before the scan, so `ts > CURRENT_TIMESTAMP - INTERVAL '1' DAY`
  prunes.
* **Refused, with the reason:** what Calcite would cut short without saying: an interval finer than a millisecond, a literal finer than a
  microsecond, a CAST that drops digits. Also an interval as a value (`XOLVE_DATEDIFF` counts instead), and
  joins on a timestamp.
* **The DSL:** `ts >= timestamp('2026-01-31 10:30:00')`, `hour(ts) == 9`, `trunc(ts, 'hour')`, and a closure's `LocalDateTime`
  locals. A timestamp in ordinary arithmetic, or compared with a number, is an error.
* **Tables:** Iceberg's `timestamp` (with partitions by day pruned) and Paimon's up to `TIMESTAMP(6)`.
* **Exact at the ends.** A double can't tell neighbouring microseconds apart after the year 2255, and tables do hold
  9999-12-31. MIN, MAX and top-k compare the 64-bit values.

Two things that failed with a DATE work now as well: ORDER BY one column with a LIMIT, carrying a DATE, and a join
that brings in a DATE from its build side.

Over 4M rows on the CPU, best of 12: a range of timestamps 30 ms, `EXTRACT(HOUR FROM ts) BETWEEN 9 AND 17` 32 ms
(12 ms for a filter on a float), a GROUP BY hour 124 ms, the latest ten rows 97 ms. That last one took 638 ms at
first: in rows that are already in time order, each one enters the heap.

**TIMESTAMP WITH TIME ZONE** is a moment, as Spark's TIMESTAMP, PostgreSQL's `timestamptz` and Iceberg's are: the same count of microseconds,
from 1970 at UTC. It doesn't keep the zone it was written in. What date and time it is goes by the session's zone (`XolveSql.timeZone(...)`, or the JVM's), and results are `OffsetDateTime`s there.
* **INT96.** Spark still writes its timestamps as this unless told otherwise (`spark.sql.parquet.outputTimestampType`, in 4.3 too), so a reader of the
  standard type alone would miss most of Spark's files. It is read as fast as the rest, but files have no statistics for it, so no row groups are skipped: `TIMESTAMP_MICROS` is worth setting.
* **A zone's clock** is two sorted lists (`ZoneTable`): the moments it changed, and how far it was from UTC after each, by `java.time`'s rules up to the year 9999. A kernel finds its place
  in one step for the years 1900 to 2100, from an index of stretches of 25 days, and by a binary search for the rest, so `EXTRACT(HOUR FROM ts)` is exact on Metal too. Zones that never
  change, UTC among them, are a constant.
* **Comparing** with a TIMESTAMP, a DATE or a string takes that as the session's clock shows it, so a constant is one number, and the filter prunes as any
  other. `TIMESTAMP '2026-01-31 10:30:00+02:00'` is a moment whatever the session, and so is one that ends in `Europe/Paris`.
* **Where a clock changes**, a time it skips is moved on by as much, and one it shows twice is the first, as in Spark and `java.time`. An hour truncated in the second 01:30
  is the second 01:00. A day starts when its midnight first shows, so in Havana, whose clock goes back at 1:00 to a second midnight, a day is still one group
  (Spark makes two of it: §5zzc).
* **`+ INTERVAL '1' DAY`** keeps the time of day, so that day may have 23 hours or 25; `INTERVAL '24' HOUR` has 24. PostgreSQL draws the same line; Spark takes 24 hours for a day as well.
* **`CAST(ts AS DATE) = DATE '2025-11-02'`** still skips row groups: such a filter is worked out as a range of moments, or as two where the clock went back over its end.
  `FLOOR(ts TO DAY) = ...` isn't.
* **`CURRENT_TIMESTAMP`** is still typed TIMESTAMP, but compared with a moment it is when the statement began, in the hour a clock shows twice too.
* **The DSL** has no session, so it compares moments (`ts >= instant('2026-01-31T10:30:00Z')`), groups, sorts and writes them, and refuses `hour(ts)`.
* **Spark's older files.** Before 3.0 Spark wrote dates in the calendar that was Julian until 1582, and its files say so. A DATE before 15 October 1582, or a moment before 1900, in one of
  those is refused, as it would be another one today. Until this, such a DATE was read wrong.

Calcite folds a constant that names a region (`'2026-01-31 10:30:00 Europe/Paris'`) to its time at UTC, and can merge that into one range with a TIMESTAMP, which is the
session's, as if they were alike. So Xolve turns every such constant into an explicit moment before any of Calcite's rules run.

Iceberg's `timestamptz` and Paimon's `TIMESTAMP WITH LOCAL TIME ZONE` (up to 6 digits) are read and pruned; ORC's `TIMESTAMP_INSTANT` and Fluss's aren't yet. Flight sends Arrow's timestamp at UTC.
`ZonedTimestampTest` compares the clocks of all the zones `java.time` knows, and 14 functions in 11 zones around each change (`testZonesGpu`: on the device).
`ZonedTimestampSqlTest` does 50 expressions and filters in sessions of five zones.

Over 4M rows on the CPU, best of 10 (ms):

| | a range | hours 9 to 17 | by hour, a sum | by day |
|---|---|---|---|---|
| TIMESTAMP | 22 | 27 | 87 | 60 |
| WITH TIME ZONE, in UTC | 15 | 20 | 75 | 50 |
| WITH TIME ZONE, in New York | 16 | 20 | 96 | 78 |
| the same, as INT96 | 27 | 32 | 62 | 47 |

**Constants in any script.** Calcite takes strings to be ISO-8859-1, and refused `WHERE name = '日本'`. Its setting for
that belongs to the whole JVM, so Xolve leaves it alone, and its planner (`Utf8Planner`) has a type factory that says UTF-8.

**Functions of strings** (`LOWER`, `UPPER`, `SUBSTRING`, `TRIM` and `CHAR_LENGTH`; `Query.lower(output, input)` and so on) add a column on the host (`StringFunctionOperator`), and what follows
treats it as any other: filters, GROUP BY, joins, output. A length is an INT, which the kernels compute with. Where the scan has the strings' codes, each distinct one
is converted once: about 40 ms more over 4M rows. The case rules are Java's for no particular locale, as Calcite has
them, so `LOWER('İ')` is two characters and `UPPER('ß')` is `SS`. `SUBSTRING`'s positions, and the one character `TRIM` takes off, are
constants; a position before 1 counts as the SQL standard has it. Characters are code points: an emoji is one, where
Calcite's own runtime counts two and can cut it in half. SQL has `LENGTH`, `LEFT`, `LTRIM` and `RTRIM` too, and the
functions nest (`UPPER(SUBSTRING(TRIM(s) FROM 1 FOR 1))`). After a GROUP BY they are worked out for each group: `SELECT UPPER(s), COUNT(*) ... GROUP BY s`.

**More of them** work the same way, their other arguments constants:
* `REPLACE(s, 'a', 'b')` goes from left to right, and leaves the string alone if there is nothing to look for. `RIGHT(s, 3)` is the last characters.
* `SPLIT_PART(s, '-', 2)` counts from 1, or back from the end below 0, as PostgreSQL does, and is an empty string where there aren't so many parts. Part 0 is refused.
* `POSITION('a' IN s)`, or `STRPOS(s, 'a')`, is an INT: 0 where it isn't found, and 1 for an empty string.
* `STARTS_WITH(s, 'a')` and `ENDS_WITH(s, 'a')` (also without the `_`) are `LIKE` with the wildcards escaped, so they cost and prune as it does.
* `s ILIKE 'ab%'` is `LIKE` over a column in which characters that differ only in case are one. Each is folded by itself, so `_` is still one
  character: `ß` doesn't match `SS`, but a Greek final sigma matches a sigma.

`StringFunctionsTest` compares them with the same on lists of characters, over 3,000 strings with accents, emoji, wildcards and backslashes. It found two
faults in `LIKE`: a pattern ending in spaces lost them, so `LIKE '% '` matched every string, and an emoji in a pattern didn't match itself.

**Regular expressions.** `REGEXP_LIKE(s, '^ab+')` isn't in the SQL standard, but its `LIKE_REGEX` is the same test, so Xolve gives it that meaning: XQuery's
regular expressions, TRUE if any part of the string matches. (Oracle, MySQL, PostgreSQL and Spark look for a part too; Snowflake wants all of the
string, and here `^` and `$` say that.) It is tested once for each distinct string, as `LIKE` is.

Java does the matching, but doesn't read every pattern as XQuery does, so `RegularExpression` parses the pattern and writes it out for Java:
* `$` is the end of the string only, where Java's also matches before a last newline; `.` leaves out newlines and carriage returns, and no other line separators; `\d` is a digit of any script;
* the flag `i` ignores case by XQuery's rule, so `[A-Z]` matches the Kelvin sign, as the specification's example says; `s` lets `.` match newlines;
* refused: what XQuery doesn't have (lookaheads, `\b`, `\x41`, possessive quantifiers), and what could be read in two ways. `\w` is the likeliest to
  be met: XQuery's leaves out the underscore, and most engines' doesn't, so `[A-Za-z0-9_]` has to say which. Also not done: back-references, Unicode blocks and one class taken from another.

A repeated group, `(a|b)*`, goes a level deeper in Java's matcher for each repeat, and over a string of some thousands of characters can run out of stack: the query then stops with an error.
`RegularExpressionTest` has XQuery's own examples, and 50,000 random pairs of a pattern and a string where the two languages agree.

**Strings joined** (`a || ' ' || b`, `CONCAT(a, ' ', b)`; `Query.concat('ab', ' ', 'a', 'b')`) are one column too (`ConcatOperator`), NULL where any part is.
Engines agree on that for `||` but not for `CONCAT`: PostgreSQL, DuckDB and SQL Server leave a NULL out, while MySQL, BigQuery, Snowflake and Spark
give NULL, as Xolve does. `CAST(s AS VARCHAR(2))` cuts the string, as a `SUBSTRING`. A CAST to CHAR, which pads, is refused.

**ROUND** (`ROUND(x, 2)`, or `ROUND(x, -3)` to thousands) takes a half away from zero, and goes by the value as stored: the DOUBLE written 2.675 is a
little less, and rounds to 2.67. x times 100 is itself rounded, and can land on a half that x isn't at, so `Rounding` works out
that product's error too, with a fused multiply-add. The answer is the one decimal arithmetic gives (`RoundTest`: 300,000 values and places, a
good part of them on a half or next to one). It needs doubles, so a kernel with a ROUND in it runs on the CPU. After a GROUP BY functions are computed in double,
as the aggregates are: `ROUND(SUM(x), 2)` keeps the cents of a large total.

**Whole-number arithmetic** (`id - 100`, `qty * 12`, `EXTRACT(YEAR FROM d) * 100 + EXTRACT(MONTH FROM d)`) is exact, in 64-bit integers, in the kernels and after a GROUP BY.
* **Overflow.** 64 bits wrap round without a word, so a query is shown to fit before it runs (`WholeNumbers`): by its columns' types, which is
  enough for any two INTEGERs, or by the largest values in the files' statistics. One that still might not fit is refused. A result
  too large for the INTEGER it is typed as is an error, as elsewhere; `CAST(v AS BIGINT) * 2` has room.
* **Division** of integers is an integer, as in the SQL standard and PostgreSQL. By a 0 among the rows it gives NULL, as `MOD` does: the standard has an error, but
  a kernel works out every row before the filter is applied, so `WHERE z <> 0 AND 10 / z > 3` would stop for rows it leaves out. A constant 0 is refused.
* **BIGINT columns** can be read by kernels: filters on them run on the CPU or the GPU, and skip row groups and files. `MIN` and `MAX` of one are exact, past 2^53 too.
  In the DSL a BIGINT is compared with whole numbers only, and computing with one is refused, since its arithmetic is in FLOAT.

`BigintTest` and `XolveSqlTest` check this against Java's `BigDecimal`, `long` and Calcite, and `testBigintGpu` on the device.

**Decimal constants with whole numbers** (`cents * 0.01`, `id * 1.5`, `qty * 0.1 > 2.55`) are exact too, where binary floating point has no 0.01
(`Decimals`). Inside an expression a decimal is a 64-bit whole number and a scale known before the query runs, so `cents * 0.01` is the column itself,
read with two places, and costs nothing until it is written out.
* **Sums** are of those whole numbers: `SUM(cents * 0.01)` adds cents, and divides once. Adding a thousand 0.1s gives 100, not 99.9999999999986.
* **Comparisons** move the constant to the column's scale, not the column to the constant's: `cents * 0.01 < 2.555` is `cents <= 255`, which
  can't overflow, and skips files and row groups by their statistics.
* **`+`, `-`, `*`, `MOD`, `ROUND`, `TRUNC`, `FLOOR`, `CEIL`, `ABS`, `SIGN` and `CASE`** are exact, with the overflow rule above: up to 18 digits, shown to
  fit or refused. `ROUND(1.255, 2)` is 1.26, as a decimal, while a DOUBLE column's 1.255 is a little less, and rounds to 1.25.
* **A quotient** (`cents / 100.0`) isn't a decimal in general, so it is the nearest DOUBLE. Dividing by a 0 gives NULL, as for whole numbers.
* **`CAST(x AS DECIMAL(10, 2))`** rounds a half away from zero. A value with too many digits for the type gives NULL: the standard has an error, but a kernel
  can't stop for one row.
* **The result column** is typed DECIMAL but holds the nearest DOUBLE, as before. It has the 15 digits a DOUBLE has; a larger decimal is rounded to it.

`DecimalsTest` checks 42 expressions and 21 filters over 5,000 rows against `BigDecimal`, and `:xolve-sql:testDecimalsGpu` runs them with the device:
filters and whole-number results there, and what needs a DOUBLE on the CPU if the device has no fp64. On the way, a `COUNT` or a BIGINT's `MAX` in a
grouped subquery can now be computed with when that subquery is the side of a join built into a table; before, the query failed.

**DECIMAL columns** of Parquet files, and of Iceberg and Paimon tables, join in: `SUM(price * (1 - discount))` is exact. The scan reads
a column as its whole units in 64 bits (`DecimalUnits`), and SQL keeps the scale beside it, as it does for a constant's.
* **However the file keeps them:** in an INT32 or INT64, or as big-endian bytes, as pandas writes them. Files of one table may differ
  in that, but not in the decimal places: 12.5 is 1250 at one scale and 12500 at the next, so such a table is refused, as is a later file with more digits than the first.
* **More than 18 digits.** A `DECIMAL(38, 2)` column is read too, as its values nearly always fit 64 bits. One that doesn't stops the query and is
  named in the error. More than 18 decimal places aren't read: the table leaves the column out.
* **Overflow** is ruled out as for whole numbers, from the digits of the types and, if those allow too much, from the files' statistics. Bytes of varying length
  have no statistics that can be trusted (a writer may cut them short), so arithmetic on a long one of those may be refused.
* **Sums** are kept in 128 bits, BIGINTs' too, where they were added in a double and lost digits past 2^53. The total is then the nearest DOUBLE, or the one
  next to it when it has more than 2^53 units.
* **Joins** carry the units, so a price from the side built into a table is multiplied exactly; that table's own values say how large they get. After a
  GROUP BY an aggregate is a DOUBLE. DECIMAL join keys are refused.
* **Filters** skip row groups by the units' minimum and maximum, and Iceberg's and Paimon's files by theirs. `ORDER BY price DESC LIMIT 10` keeps ten rows as it reads.

The Groovy DSL computes in floating point and has nowhere to keep a scale, so it refuses a DECIMAL column, and so does the Wayang bridge.

`DecimalColumnsSqlTest` checks 28 expressions and 15 filters over 30,000 rows and eight columns, in each way Parquet stores them, against `BigDecimal`, on the CPU and (with
`testDecimalsGpu`) on the device, along with totals past 64 bits, joins and each refusal.

`./gradlew :xolve-sql:decimalColumnsBench` (4M rows, CPU backend, Apple M4 Pro, best of 7 in one run, ms; `disc` is a DECIMAL(4,2)):

| | DECIMAL(12,2) | DOUBLE | REAL |
|---|---|---|---|
| `SUM(price * (1 - disc))` | 49 | 37 | 28 |
| two sums, 8 groups | 41 | 47 | 34 |
| a sum, 500,000 groups | 123 | 127 | 137 |
| a sum of 3% of the rows | 33 | 36 | 23 |
| `ORDER BY price DESC LIMIT 10` | 30 | 35 | 31 |

The first total is 189,975,165,499.5038. DECIMAL gives that, DOUBLE is out by 0.007 and REAL by 6,956. REAL is quicker because its sums fuse into
the kernel (§5d). The measurement also showed two slow paths in the hash aggregate, for a SUM of DOUBLEs and for a total with no GROUP BY: the DOUBLE column's
first two rows were 308 and 413 ms before they were mended.

**The hash aggregate's groups** (`GroupKeys`) make no object per row. A key is a 64-bit word per column and a bit for NULL: a number is its value or its bits,
a string of up to 7 bytes is those bytes, and a longer one is its place among the column's distinct strings. Then each aggregate has a loop of its own over the batch, and several run side by side. Each takes its rows in
order, so a DOUBLE sum is the same to the last bit as one thread's. On TPC-H's lineitem at scale 1 (6M rows, CPU backend, M4 Pro), the aggregate alone, next to one that makes
a `String` for each key and a list for each row:

| | an object per row | `GroupKeys` |
|---|---|---|
| q1: two string keys, eight aggregates, 4 groups | 635 ms | 99 ms |
| `SUM(l_quantity)` by `l_orderkey`, 1.5M groups | 907 ms | 128 ms |

The groups themselves are found on several threads. Each takes a stretch of the batch and looks its rows up among the groups there are,
which is a read only; then one thread adds the keys that weren't found, in the rows' order, so groups come out in the order of their first rows, as before. It helps most
where a batch brings few new groups. Where nearly every row is a new one it gains nothing, and loses nothing either:

| the aggregate alone, ms | one thread | now |
|---|---|---|
| q1 | 94 | 40 |
| `SUM(l_quantity)` by `l_partkey, l_suppkey`, 800,000 groups | 390 | 145 |
| `COUNT(*)` by `o_clerk, o_orderpriority`, strings of 15 and 5 to 15 bytes, 5,000 groups | 94 | 18 |
| `SUM(l_quantity)` by `l_orderkey`, 1.5M groups, the file in their order | 118 | 125 |

The results come out a column at a time. BOOLEAN keys work too, and a type that can't be a key is refused by name. `GroupKeysTest` compares every type of
key, alone and together, with a plain map of rows.

**After the aggregate** (`GroupRows`), a HAVING and the projections around it are worked out from the result's columns, on several threads, and only as far as a
group needs: one the HAVING leaves out never becomes a row. With TPC-H's 1.5M orders and a HAVING that keeps
57 of them, the whole query takes 250 ms, against 2,040 with a Java map for each group. They are not kernels: the values come from the same row evaluator as before (`GroupRowsTest` runs each query both ways),
and a query of a few groups has nothing to compile.

**An ORDER BY with a LIMIT** (`GroupRows` too) holds only the rows that can still be among the first: each thread works out a row's sort keys, and the
rest of it only if it beats the last of the rows held. That goes for a query with no GROUP BY too, where the sort has
several keys or an OFFSET (one numeric key is the query's own top-k, §5zt). A LIMIT on its own stops reading when it has its rows. What follows the sort still takes rows, of which there are few by then. TPC-H at scale 1,
whole queries, ms:

| | before | now |
|---|---|---|
| `SUM(l_quantity)` by `l_orderkey`, the 10 largest of 1.5M | 1,650 | 240 |
| `SUM(l_quantity)` by `l_partkey, l_suppkey`, the 10 largest of 800,000 | 1,940 | 250 |
| lineitem, 10 rows by `l_quantity DESC, l_extendedprice DESC` | 10,900 | 135 |
| `SUM(o_totalprice)` by `o_custkey`, all 100,000 in order | 240 | 70 |
| lineitem, `LIMIT 10` | 350 | 10 |

Rows with equal keys stay in the order they came, by a number each row has. `Arrays.parallelSort` would be expected to keep them so, and says it does, but it doesn't for
large arrays (tried on JDK 17 to 27-ea): where the right of two runs to merge is the longer, the run on the left has its equal rows put after the right's.

**Whole queries** on TPC-H's tables at scale 1 (CPU backend, M4 Pro, ms: before the work on groups, joins (§5h) and what follows the aggregate; with one thread finding the groups; and now):

| | before | one thread | now |
|---|---|---|---|
| q1 | 810 | 205 | 170 |
| q3 | 1,630 | 280 | 255 |
| q6 | 110 | 67 | 70 |
| q12 | 290 | 210 | 200 |
| `SUM(l_quantity)` by `l_orderkey`, HAVING over 300 | 2,860 | 250 | 240 |

**Casts** (`CastsTest`, against `BigDecimal` and `java.time`):
* **To INTEGER, BIGINT, SMALLINT and TINYINT**, the nearest whole number, with a half going away from zero. The standard leaves rounding or cutting to
  the engine: PostgreSQL, MySQL and Snowflake round, while Spark and SQL Server cut. `TRUNC` first cuts whichever it is. A value the type doesn't hold, NaN
  included, is NULL, as for DECIMAL.
* **To VARCHAR**, from whole numbers, decimals and DATEs, on the host (`NumberTextOperator`; `Query.text`). A decimal has the places of its type: `CAST(cents * 0.01 AS VARCHAR)`
  is `12.50`. One too long for a `VARCHAR(n)` is NULL, since cut short it would be another number.
* **Refused:** a REAL or DOUBLE as a string, which engines write differently (`CAST(CAST(x AS DECIMAL(10, 2)) AS VARCHAR)` says how), a TIMESTAMP
  as one, for the zeros after its seconds, a BOOLEAN as one, and strings as numbers.

**More functions of numbers.** `TRUNC(x, d)` cuts towards zero, but goes by the number as it is written, not as stored: 0.29 is stored as a little
less, and cut to 0.28 it would lose a cent, and another each time. `MOD` takes any numbers, and has the sign of the first. `GREATEST` and `LEAST`
are NULL if an argument is, as SQL:2023 has them (PostgreSQL and DuckDB leave NULLs out), and take dates, timestamps and, in a filter, strings too. `XOLVE_LOG(base, x)` gives a whole
power's logarithm exactly; it has its own name since engines disagree on which argument is the base. `LOG10`, `ATAN2`, `RADIANS`, `DEGREES` and `PI` are the
standard's. `ABS`, `SIGN`, `FLOOR`, `MOD` and the like take whole numbers too, and are exact. `TRUNC`, `MOD`, `LOG10`, `XOLVE_LOG` and `ATAN2`
run on the CPU, as ROUND does (`HostMath`).

**Tested:**
* `StringsAndDatesTest`: 19 DSL filters against plain Groovy over the same seeded rows, with
  string, NULL and numeric mixes; grouping and CASE; pruning; code point order; DATE filters,
  keys and results.
* `TimestampTest`: 25 functions against `java.time`, at the edges of every unit and from year 5 to 9998, on the CPU
  and on Metal (`testTimesGpu`); the three units by both decoders; pruning, joins, top-k and writing.
  `TimestampSqlTest`: 27 queries against Calcite's own execution, and microseconds, which Calcite's
  runtime doesn't have, against `java.time`.
* `XolveSqlTest`: 13 new SQL queries (strings, IN, LIKE and NOT LIKE, NULLs, CASE, HAVING on a
  string key, DATE ranges and keys) against Calcite's own execution.
* `OrcSqlTest`: a string filter over ORC (row by row), against Calcite.
* The tests that pinned the old refusals now pin what is still refused.

**Measured** (4M rows, M-series Mac, indicative):
* **Two predicates by code.** `category IN ('books', 'toys') AND review IS NULL AND price > 20`
  with a GROUP BY: the two string predicates take about 52 ms of host time (8M lookups by code,
  none row by row), and the query 189 ms in all.
* **Not yet fused with the aggregate.** A string-filtered GROUP BY runs as a filter kernel then
  the hash aggregate, so it doesn't yet fuse into one kernel with the aggregate (§5d).
* **Beam, Direct runner, best of 2:**

| a string filter plus GROUP BY | before | now |
|---|---|---|
| Beam SQL alone | 31,481 ms | 29,257 ms |
| Beam SQL + Xolve table | 13,199 ms (`<>` stayed in Beam) | 8,324 ms (`<>` pushed into Xolve) |
| `XolveRead` | refused | **205 ms** |
| Xolve SQL directly | | 395 ms |

The answers agree with Beam's own (within 2e-6). Xolve SQL directly is slower than `XolveRead`
here: its GROUP BY on a string key hashed every row on one thread when this was measured (it uses several now, above), while `XolveRead` runs a
partial aggregate per file in parallel.

## 5zn. Built: Xolve as an MCP server for agents (`xolve-mcp`)

**Why.** An agent that asks for numbers needs them right, not plausible. Xolve already answers
exactly as the SQL is typed, or refuses with the reason. A Model Context Protocol server makes
that available to any MCP client (Claude Code, Claude Desktop, IDE assistants, agent frameworks).
It is the third of Xolve's roles in the AI stack ([PITCH](PITCH.md#xolve-in-the-ai-stack)).

**What it offers.** `XolveMcpServer` uses the MCP Java SDK 2.2.1 over stdio, as clients launch
servers. It has three read-only tools, annotated read-only, idempotent and closed-world:
* `list_tables`: each table's columns with SQL types and nullability, its row count and its files;
* `explain`: Calcite's plan, the plan Xolve runs, and where each part of it runs and why (§5h);
* `query`: SQL in, rows out. A `limit` (default 100, capped by the server's `maxRows`) bounds what
  reaches the agent's context, and the server says when rows were held back ("aggregate in SQL").
  The result also carries the column names, the row count, the time, the backend and Xolve's plan.

**Refusals and errors.**
* **The agent can read why.** A query Xolve can't run exactly is a tool error that starts
  "Xolve can't run this:" and gives the reason, for example `INITCAP (OTHER_FUNCTION) has no Xolve
  kernel equivalent`. Parse and validation errors are tool errors too, with Calcite's message.
* **Instructions.** The server's instructions tell the agent to rephrase within what Xolve
  accepts, or say so, and never to present a refused query's numbers.
* **Values JSON can carry.** Results are structured content as well as a text table. Dates are ISO
  strings, and NaN and infinities are strings.

**Running it.**
* **The launcher.** `./gradlew :xolve-mcp:installDist` builds `xolve-mcp/build/install/xolve-mcp/bin/xolve-mcp`,
  which takes `name=path` tables plus `backend=` and `maxRows=`.
* **The JDK.** The launcher runs on the Java 21 toolchain (`XOLVE_JAVA_HOME` overrides it), because
  TornadoVM's API jar is built with Java 21's preview features. On a newer default JDK the first
  query failed with an `UnsupportedClassVersionError`. That is an `Error`, not an `Exception`, so it
  escaped the tool handler and the SDK sent no reply at all, and the client waited until it timed
  out. Handlers now catch `Throwable`, so any failure reaches the agent as a tool error.
* **stdout.** stdout is the protocol's, so the server sends everything else to stderr: it
  redirects `System.out`, and `slf4j-nop` silences the logs.

**Tested.** `XolveMcpServerTest` launches the server as an MCP client does, through the SDK's
stdio client, and checks:
* the tools and their annotations;
* the table listing, including a DATE column;
* that a string-filtered GROUP BY gives the rows Xolve gives directly, with dates as ISO strings;
* the limits and the note that rows were held back;
* that refusals (from `query` and from `explain`) and unknown columns are tool errors with the reason, and that
  the server keeps serving after them.

**What an agent sees** (`./gradlew :xolve-mcp:mcpDemo`, over the 4M-row sales files):
* the table listing;
* a GROUP BY with a string filter, `ORDER BY` and `LIMIT`: 1.1 s as the first query of a fresh
  JVM, and 273 ms for the next one;
* the refusal of `INITCAP(category) = 'Books'` with its reason.

**Next.**
* the Streamable HTTP transport, bound to localhost, for agents that don't launch processes;
* ~~Apache Ossie metrics as tools~~: `list_metrics` and `query_metrics`, with a model (§5zzb);
* ~~LLM functions in SQL (roadmap item 22), so an agent can ask for a judgment as part of a query~~:
  `AI_FILTER` and `AI_CLASSIFY` (§5zr). With models registered on the server's `XolveSql`, its
  instructions tell the agent how to use them.

## 5zo. Built: an agent loop beside Apache Doris (`xolve-agent`)

This shows Xolve's AI roles ([PITCH](PITCH.md#xolve-in-the-ai-stack)) in one loop, with each system
doing what it's for. Doris stores, indexes and serves. Xolve computes, exactly. A local model reasons
and calls tools. Everything runs on one laptop.

**1. Xolve embeds where it scans.**
* **The embed step.** `Query.embed(output, input, TextEmbedder)` is a new step: a string column's
  embeddings go into a vector column, the type Xolve's similarity kernels read. Only the selected
  rows are embedded, and NULL texts give NULL.
* **The SPI and the model.** `TextEmbedder` is a small SPI in core. `JitLlmEmbedder` implements it
  with jitLLM's `EmbeddingSession` over Qwen3-Embedding-0.6B (a 640 MB GGUF, 1024 dimensions), on
  the GPU. Its vectors are L2-normalized, because Doris has no cosine metric, and inner product on
  unit vectors is cosine.
* **Throughput.** It embedded 1,500 reviews in 54 s (about 28 a second) on jitLLM's JIT kernels.
  jitLLM suggests MLX for more speed on Apple GPUs. `EmbedTest` checks the step, and checks that a
  similarity kernel reads the vectors in the same query.

**2. Doris stores and serves them.**
* **The index.** The reviews and their vectors are stream-loaded (JSON arrays) into a Doris 4.1.5
  table with an HNSW index (`USING ANN`, `inner_product`, `dim` 1024) and an inverted index on the
  category, which takes 0.6 s.
* **The search.** `search_reviews` embeds the question with Qwen3-Embedding's query instruction
  and asks Doris for `ORDER BY inner_product_approximate(embedding, [...]) DESC LIMIT 50`. It then
  groups identical texts, reporting how many of the 50 say each, in which regions and with what
  stars.

**3. The agent calls both.**
* **The model.** It is qwen3:8b, read from Ollama's model store and run through jitLLM on the GPU,
  using jitLLM's own tool calling (`GenerationRequest.tools`, `ChatContent.ToolCall` and
  `ToolResult`), with thinking off.
* **Its tools:**
  * `search_reviews`, which is Doris's vector search;
  * `list_tables` and `query`, which go to Xolve's MCP server (§5zn), launched over stdio as any
    MCP client launches it, over the 4M-row sales files and the reviews file.

**4. Its trace goes back to Doris.**
* **What's logged.** Every model turn (its time and tokens) and every tool call (its time, success
  and arguments) goes into a Doris table with a VARIANT column for the details.
* **The report.** At the end, Doris reports on the agent's work: calls, errors, time and tokens per
  tool, and the SQL it sent, read out of the VARIANT column by path (`detail['args']['sql']`).

**A run** (`./gradlew :xolve-agent:agentDemo -Pargs="chat=<qwen3:8b GGUF> embed=<Qwen3-Embedding GGUF>"`):
* *"Which region had the most revenue from books, and what do customers complain about in books
  reviews?"*
  * The agent sent `SELECT region, SUM(price * qty) ... WHERE category = 'books' GROUP BY region
    ORDER BY revenue DESC LIMIT 1` to Xolve: region 3, 68,495,093.89.
  * It searched Doris for books complaints. The grouped results put damaged deliveries (region 5
    appears in all three of their groups, where the data concentrates them), shipping delays and small print side by side.
  * Its answer: region 3, and damaged deliveries, shipping delays and print size.
* *"Is there a region where complaints about garden products stand out? Back it up with numbers
  from the reviews table."*
  * The agent sent `SELECT region, COUNT(*) ... FROM reviews WHERE category = 'garden' AND stars <= 2
    GROUP BY region ORDER BY complaint_count DESC LIMIT 1` to Xolve: region 3, 23.
  * The search found leaking hoses, which are concentrated in region 3.
* **Checked independently.** pyarrow over the same files gives 23 for region 3 (the next highest has
  7), and books revenue of 68,495,096 for region 3 against 68,419,360 for region 7. The 2.1 apart from
  Xolve's figure is the order of a float32 sum.
* **The trace.** Five model turns at about 7.8 s each (4,332 tokens in, 262 out), two Xolve queries
  (790 ms on average, the first cold) and two searches (208 ms).

**What the runs taught** (each fix is in the demo):
* **Search results aren't counts.** In the first version, the agent answered "back it up with
  numbers" by counting its search results. The prompt now says every number comes from SQL, and the
  search tool's description says it returns a sample, not a count.
* **Duplicates crowd out a pattern.** Eight copies of "Shipping took two weeks" crowded out the
  damaged-in-delivery reviews, so identical texts are now grouped, with counts and regions.
* **Give a small model the schema.** In one run the agent skipped `list_tables` and invented a
  `products` table. It read Calcite's "Object 'products' not found", retried the same query, and gave
  up without an answer. Doris's report on the trace showed it as 2 errors in 3 queries. The schema
  from `list_tables` now goes in the system prompt.
* **A step mustn't close the caller's model.** `EmbedOperator` closed the embedder when its query
  ended, and the agent then couldn't embed its questions. The model is now the caller's to close.

**Not yet:**
* Doris's hybrid search (BM25 with vectors, fused by reciprocal rank) as a second search tool;
* the agent's questions as a fixed evaluation set, scored over repeated runs, since an 8B model's
  tool use varies from run to run;
* faster embedding (MLX, or batching across rows on the device).

## 5zp. Measured: Spark 4.3's small-data work ("Project Feather") with Xolve

**What it is.** Spark's SPIP "Faster queries in local laptop mode" (SPARK-56978; the community calls
it Project Feather) cuts Spark's fixed overhead on small data. It isn't a new engine. Spark 4.3.0
ships two opt-in parts:
* `ArrowCachedBatchSerializer` (`spark.sql.cache.serializer`): `df.cache()` keeps Arrow record batches,
  read back as Arrow-backed columnar batches;
* shuffle-free single-task execution (`spark.sql.optimizer.singleTaskExecution.enabled`).

Both are in the Spark 4.3.0 jars Xolve builds against. A third part, local repartition (an
in-process channel in place of shuffle files on one executor), is on master for 4.4.

**The experiment** (`FeatherExperiment`,
`./gradlew :xolve-spark:featherExperiment -Pargs="rows=N cache=arrow|default"`):
* **The setup.** A cached DataFrame, with Spark's default cache or its Arrow cache, with and without
  single-task execution, Spark alone against Spark with Xolve (Metal GPU, best of 5).
* **What it records:** which column vectors Xolve receives, and what Xolve decided.

**What it found:**
* **The default cache keeps Xolve out.** Over Spark's default cache, no filter or projection reaches
  Xolve's rule ("keep Spark's partial aggregate: Xolve doesn't run its input"). Over the Arrow cache,
  Xolve's rule engages, and the cached columns arrive as `ArrowColumnVector`s.
* **A bug, now fixed.** Xolve over the Arrow cache first failed on every offloaded query with
  "Value at index is null". The input staging read floats through Spark's `getFloats`, which for an
  `ArrowColumnVector` reads value by value, and Arrow's getter throws on a NULL where Spark's
  on-heap vectors give 0. Now an Arrow-backed column is staged buffer to buffer (its data and its
  validity bitmap, two memory copies), and an Arrow string column's bytes are tested in place
  rather than through a `UTF8String` per row. `SparkArrowCacheTest` checks this, with NULLs, with
  and without single-task execution, against Spark alone.
* **Speed, after the fix** (identical rows everywhere):

| cached rows | query | Spark alone | Spark with Xolve |
|---|---|---|---|
| 1M | polynomial aggregate per category | 79–99 ms | 82–97 ms |
| 1M | the same after a string filter | 69–73 ms | 77–88 ms |
| 10M | polynomial aggregate per category | 394–419 ms | 343–419 ms |
| 10M | the same after a string filter | 342–367 ms | 372–396 ms (442–460 before strings were read in place) |
| 1M, 10M | a cheap filter and projection | | Xolve declines it (cost/row below the floor) |

**What it means:**
* **No speed-up yet.** Spark's own code over its cached columns is fast. What remains for Xolve is
  the copy into device buffers, the
  kernel, and the strings tested row by row (the Arrow cache keeps no dictionary to test by code).
  Over Parquet files, where Xolve is the scan, the same string-filtered aggregate takes 176 ms
  against Spark's 261 (§5zm).
* **Single-task execution doesn't change Xolve's part.** Xolve still runs the partial aggregate and
  Spark the final one, so Xolve doesn't yet take the whole aggregate when there's no exchange.

**Next** (roadmap item 13):
* a fixed cost per query in Xolve's offload decision, so small cached queries stay with Spark;
* the whole aggregate in Xolve when Spark plans a single task;
* dictionary-encoded strings in Spark's Arrow cache, if it keeps them, tested by code;
* TornadoVM's `wrap` over Spark's own Arrow buffers, so they needn't be copied.

Feather's other lesson is Xolve's own Arrow table cache, so that repeated queries over the same
tables (agents, dashboards) skip decoding Parquet.

## 5zq. Built: a table cache for repeated queries

Agents (through the MCP server, §5zn) and dashboards (Superset, §5s) ask question after question of
the same tables, and each query reads and decodes the same Parquet pages again. This is the idea
behind Spark 4.3's Arrow cache (§5zp), applied to Xolve's own scan.

**What it keeps.**
* **The unit:** `TableCache` holds decoded column chunks, one column of one row group of one file.
* **The key:** the file's path, size and last-modified time, plus the row group and the column. A
  rewritten file misses, and LRU eviction removes its old chunks in time.
* **Footers** are kept too, since a query reads them several times (the schema, pruning, key ranges).
* **Opt-in, with a budget:** `TableCache.enable('2g')`, `-Dxolve.cache=2g`, or `cache=2g` on the MCP
  and Flight SQL servers. The least recently used chunks go first.

**How the scan uses it.**
* **Whole row groups only.** `ParquetScan` serves a row group from the cache only when every column
  the query reads is there; then the file isn't opened at all.
* **Otherwise it decodes as usual,** captures what it decoded as it goes, and keeps the row group
  when it's complete. A later query with the same columns is then served from memory.
* **Copies, not aliases.** Cached values are copied into the scan's own batch buffers, which the
  kernels and GPU transfers already use, so nothing downstream changes. A batch can span row
  groups, so the buffers can't simply point into the cache.
* **Strings** keep their bytes, offsets and validity. A per-chunk dictionary is built the first time
  a query wants the column's codes, so string predicates (§5zm) and GROUP BYs still work by code.
* **Pruning** is unchanged: row groups are still ruled out by statistics before the cache is asked.

**Tested.** `TableCacheTest` checks that queries give the same rows without the cache, cold and
warm. It covers:
* INT, FLOAT and nullable FLOAT, DATE, BIGINT, strings with NULLs, and a float-vector column;
* batches that cross row groups;
* string predicates and GROUP BYs by code;
* column sets that only partly overlap (the row group is read from the file, and the cache fills in);
* pruning;
* a rewritten file;
* a batch that starts with decoded rows ending in NULL strings and goes on with a cached row group;
* a 300 KB budget that keeps evicting.

**Measured** (`./gradlew cacheBench`; 4M rows, 4 files, CPU backend, best of 5):

| query | no cache | cold (decode and keep) | warm |
|---|---|---|---|
| GROUP BY region, fused | 50 ms | 92 ms | 29 ms (1.7×) |
| a string filter, GROUP BY category | 166 ms | 228 ms | 120 ms (1.4×) |
| rows out: a filter and a projection | 76 ms | 232 ms | 39 ms (1.9×) |

The cache then held 146 MB for 24 chunks (12M decoded values served 60M times).

**What it means:**
* **The query decides the gain.** It's largest where the scan is most of the query. The string
  GROUP BY gains least, because its time goes to hashing string keys, not to the scan.
* **Cold costs extra.** The first query pays for capturing: the values are copied once more, and
  strings are copied in spans.
* **Two bugs on the way,** both now covered by the tests:
  * Arrow fills in a NULL string's offsets only when a later row is set, so a capture must take its
    byte span from the first to the last non-NULL row;
  * setting cached strings one row at a time cost about as much as decoding them, so strings are
    now copied in bulk: the bytes in one copy, the offsets shifted.

**Not yet:**
* chunks kept off-heap or on the device, so repeated GPU queries skip the transfer too (roadmap
  item 2's plan caching);
* serving a row group when only some of its columns are cached (only the missing columns read);
* sharing the cache between processes;
* the cache's own memory in the per-query budget (§5x): it has its own budget, on the heap.

## 5zr. Built: `AI_FILTER` and `AI_CLASSIFY` in SQL, with parallel model calls

The semantic steps of §5za were reachable only from the `Query` API. Now SQL can reach them too, and
so can an agent through the MCP server's `query` tool (§5zn).

```sql
SELECT id, stars, text FROM reviews
WHERE stars <= 3 AND AI_FILTER(text, 'Is this review complaining about delivery or shipping?')

SELECT AI_CLASSIFY(text, ARRAY['delivery', 'taste', 'price', 'quality'], 'What is this review mainly about?') AS topic,
       COUNT(*) AS n
FROM reviews GROUP BY AI_CLASSIFY(text, ARRAY['delivery', 'taste', 'price', 'quality'], 'What is this review mainly about?')
```

**The functions** (`AiFunctions`, in Calcite's operator table beside the standard and spatial ones):
* **`AI_FILTER(text, question [, model])`** is BOOLEAN: true if the model answers yes. It becomes a
  semantic filter step.
* **`AI_CLASSIFY(text, ARRAY['label', ...] [, question [, model]])`** is VARCHAR: one of the labels,
  or NULL. It becomes a classify step, and its label a new column, which the rest of the query reads
  like any string column. It works in SELECT, in WHERE (`AI_CLASSIFY(...) = 'taste'`, a string
  predicate on the label) and in GROUP BY.
* **What they take:** the text is a string column; the question, labels and model name are literals,
  so batching and the per-query cache work as in §5za.

**Models and options:**
* **Models** are registered on the `XolveSql` session: `sql.model('qwen', new SpringAiSemanticModel(chat))`.
  The first is the default; a call can name another. A `ChatJudge` is both kinds (yes/no and labels).
* **Options for every step:** `sql.ai(threshold: 0.6, batch: 8, maxCalls: 50, parallel: 4)`, as
  for `Query.semanticFilter`.

**The cheap conditions decide what the model sees.**
* **Splitting WHERE.** `XolveSql` splits the WHERE clause into its AND terms. The terms with no AI
  function become the fused filter, and prune files as before. Each `AI_FILTER` term becomes a
  semantic step after them. Terms that read an `AI_CLASSIFY` label become a filter after the
  classify step.
* **Refused shapes.** `AI_FILTER` under OR or NOT, or in SELECT, is refused with the reason: there
  the cheap conditions can't limit what the model is asked, and it isn't clear what a "couldn't
  judge" answer should mean. Also refused, with the reason:
  * either function after a GROUP BY, or on a join's build side;
  * a text that isn't a column;
  * an unknown model, or one of the wrong kind;
  * fewer than two distinct labels.
* **Nondeterministic** to Calcite, so it never tries to fold a call over constants (it couldn't run
  one).

**A probability column for the filter.** `semanticFilter(..., probability: 'p')` adds each row's
probability of yes as a FLOAT column, as classification's `confidence:` does. The planner keeps a
filter that reads it after the model, and moves the others ahead as before.

**Parallel calls.**
* **The `parallel` option** sends several batches at once (`ModelCalls`, on virtual threads). It
  defaults to 1: calling a model from several threads is opt-in, since a `ChatModel` of the user's
  own may not be thread-safe (the first version defaulted to the model's limit, and a test's
  scripted chat model, recording prompts in a plain list, lost one).
* **The model's limit:** `ParallelCalls.maxParallel` says how many calls a model takes at once.
  `ChatJudge` (so Spring AI's and LangChain4j's chat models) and LangChain4j's decision model take 4;
  `JitLlmJudge` takes 1, since one in-process GPU is fed better by one batched session.
* **The budget stays exact.** A round of calls starts only as many as the budget has left, and the
  query stops before the call that would exceed it, as before.
* **Answers keep their order,** whatever order the calls finish in.
* **A failed call** fails the step, after the round's other calls have finished.

**Run** (`gradle :xolve-spring-ai:sqlAiDemo -Pargs="model=qwen3:8b parallel=4"`: Spring AI's Ollama
`ChatModel`, local, batches of 3, on this laptop; without `parallel=4`, one call at a time):

| query | one call at a time | up to 4 at once |
|---|---|---|
| `AI_FILTER`, 10 reviews after `stars <= 3`, 4 calls | 28.9 s | 24.0 s |
| `AI_CLASSIFY` in a GROUP BY, 12 reviews, 4 calls | 89.5 s | 86.7 s |

What the run shows:
* **The answers** were the same both ways. The filter agreed with the hand labels on all 10 reviews
  the star filter kept, as the `Query` API's demo does.
* **The GROUP BY** asked the model once per review, not twice: Calcite plans one projection for the
  label that both SELECT and GROUP BY use.
* **Parallel calls barely help a local model.** A local Ollama serving one model on one GPU mostly
  handles requests one after another. They are for remote services, where each request waits on
  the network and the provider's queue.

**Tested.**
* **`AiFunctionsTest`** (xolve-sql) checks each query's rows against the same keyword models
  applied by hand. It covers:
  * that the model is asked only about the texts the cheap conditions keep, each once;
  * the profile's order;
  * `AI_CLASSIFY` in SELECT, GROUP BY and WHERE;
  * a named model;
  * options reaching the steps, the budget included;
  * every refusal and its reason.
* **`SemanticFilterTest`** covers:
  * parallel calls giving the same rows, with at most `parallel` in flight;
  * the cap at the model's `maxParallel`;
  * an exact budget with calls in flight;
  * the probability column, and a filter on it staying after the model.

**Not yet:**
* the Spark rule;
* one budget shared by every AI function in a query;
* `AI_FILTER`'s probability in SQL;
* the value-producing functions (extraction into typed columns, then summaries), as roadmap item 22
  orders them.

## 5zs. Spike: a Xolve query as an Apache Hop transform (`xolve-hop`)

Apache Hop (2.20.0, an ASF top-level project) designs pipelines and workflows visually and runs
them on its own local engine, or on Spark, Flink and Dataflow through Beam. Its local engine passes
rows (`Object[]`) from transform to transform, one at a time, as Beam's direct runner and Flink's
row operators do. A chain of Parquet input, filter rows and group by is exactly the shape Xolve
fuses. The spike asks whether Xolve fits as a Hop plugin, and what it gains.

**What's built:**
* **`XolveQuery`,** a transform plugin (`@Transform(id = 'XolveQuery')`, under Input). It is a
  source: SQL over named tables (Parquet or ORC paths), planned by Calcite and run by Xolve through
  `XolveSql`. Its rows go out in Hop's types: INTEGER as Long, REAL and DOUBLE as Double, DECIMAL
  as BigDecimal, DATE as Date. Its metadata (`sql`, `backend`, `tables`) is `@HopMetadataProperty`
  fields, so Hop saves and loads it in `.hpl` XML with no code of ours.
* **Hop variables** (`${...}`) work in the SQL and in the table paths.
* **Refusals:** a query Xolve can't run fails the transform with Xolve's reason in the pipeline log.
* **Discovery:** Hop finds plugins through each jar's Jandex index (`META-INF/jandex.idx`). The build
  writes one for `xolve-hop`'s classes, so `HopEnvironment.init()` registers the transform as it
  does Hop's own, with no registration code.

**Tested** (`XolveHopTest`, Hop's local engine in process):
* **The same GROUP BY built twice:** from Hop's own transforms (a data grid of file names, Parquet
  input, filter rows, memory group by) and as one `XolveQuery`. They give the same groups, counts
  and maxima. The sums of float prices agree within 10⁻⁶ relative, since they are added in
  different orders and precisions.
* **Rows feeding Hop:** Xolve's rows feed Hop's own transforms (a filter after the GROUP BY).
* **XML:** the pipeline saves as `.hpl`, loads, and runs.
* **Variables** in the SQL and paths.
* **The refusal** of `INITCAP(category)`, with the reason.

**Measured** (`gradle :xolve-hop:hopDemo`; 4M rows in 4 files, CPU backend, Apple M4 Pro, 5 runs):

| pipeline | first run | best | median |
|---|---|---|---|
| Hop's transforms: Parquet input → filter rows → memory group by | 1,580 ms | 1,285 ms | 1,329 ms |
| one `XolveQuery` transform | 1,604 ms | 85 ms | 94 ms |

What the numbers mean:
* **About 15× faster, warm.** Hop's engine is quick for a row engine, at about 3M rows a second
  through three transforms. Xolve's fused scan and GROUP BY skip the per-row work entirely.
* **The first run costs the same both ways.** Xolve's first run pays for starting Calcite and for
  the JIT. A Hop server running pipeline after pipeline in one JVM gets the warm numbers.

**What the spike found:**
* **Hop's libraries are `provided`.** Hop's jars declare them that way, because its distribution
  brings them, so a build outside Hop names `hop-core` itself. Versions line up: Hop 2.20 uses
  Parquet 1.18, Hadoop 3.5 and Arrow 20, as Xolve does, and Calcite 1.41, a release behind Xolve's 1.42.
* **A Groovy plugin works,** with one catch: `BaseTransform`'s `log` field isn't reachable from a
  Groovy subclass (`isDetailed()` and `logDetailed()` are). `@CompileStatic` catches that at
  compile time.
* **The JVM flags go into Hop's launcher.** Xolve's `--enable-preview` and opens (for Arrow and
  TornadoVM) go in `HOP_OPTIONS`, for `hop-run` and Hop GUI alike.
* **Hidden files in table directories.** The demo's data on an exFAT volume turned up macOS
  AppleDouble files (`._part-00000.parquet`), which Xolve read as Parquet and failed on. Xolve now
  skips names starting with `.` or `_` in a table's directory (`XolvePaths.dataFiles`), as Hadoop
  and Spark do (`DataFilesTest`).

**Not done:**
* **A dialog for Hop GUI** (SWT): without one, the transform can't be edited in the GUI. The
  metadata is already the GUI's model.
* **The transform as a step in the middle of a pipeline,** taking Hop's rows in (from a
  Kafka or database input, say). It would need rows into Arrow batches, as `XolveFlinkSql` does for
  Flink.
* **The Beam run configurations:** Hop translates each transform for Beam through a handler, and
  `XolveQuery` has none. One could reuse `xolve-beam`'s `XolveRead`.
* **A packaged plugin** (a zip of `xolve-hop` and Xolve's jars for `plugins/transforms/`), tried in
  Hop GUI and `hop-run`.
* **The GPU backend,** through Hop: its launcher would need TornadoVM's runtime and flags.

## 5zt. Built: vector search in Xolve SQL

Vector columns, the similarity kernels and top-k (§5z) were reachable only from the `Query` API
and the vector store adapters. Xolve SQL now reaches them, and so does an agent through the MCP
server's `query` tool.

```sql
SELECT id, category, text, COSINE_SIMILARITY(embedding, EMBED('the item was damaged in delivery')) AS score
FROM reviews WHERE stars <= 2 AND category <> 'garden'
ORDER BY score DESC LIMIT 5
```

**The functions** (`VectorFunctions`, in Calcite's operator table):
* **The vector column:** a Parquet `FIXED_LEN_BYTE_ARRAY` of `dim × 4` bytes with no logical type,
  as Xolve's scan already read it (§5z), is `REAL ARRAY` to SQL. It can be selected (it comes back as
  a list of floats) and tested with `IS [NOT] NULL`. Anything else on it is refused with the reason.
* **The metrics:** `COSINE_SIMILARITY(v, q)`, `COSINE_DISTANCE` (1 − cosine), `INNER_PRODUCT` and
  `L2_DISTANCE`, Doris's and pgvector's names. They are REAL, NULL where the vector is NULL, and
  become `Vectors.cosine`, `dot` and `euclidean` in the fused kernel. One argument is the vector
  column, the other a constant vector, in either order.
* **The constant vector:** `ARRAY[0.1, ...]`, a parameter (`?`, bound to a `float[]` or a list of
  numbers), or `EMBED('text' [, model])`.
* **`EMBED`:** the text is embedded by a registered `TextEmbedder` (`sql.model(name, embedder)`)
  once, while the query is planned, and kept by model and text, so asking again embeds nothing. The
  plan shows `EMBED('...')`, not 1,024 numbers.
* **Query instructions:** a model like Qwen3-Embedding wants an instruction before a query and none
  before documents. That is the registered embedder's business: the demo registers a `TextEmbedder`
  that adds it.

**`ORDER BY ... LIMIT k` is Xolve's top-k.** It applies to a single numeric key over the query's
device part, with no OFFSET. The top-k step keeps the k best rows as batches come, and the host
sort then orders just those, rather than every scored row going to the host to be sorted. It
applies to any such ORDER BY, not only scores. For SQL's exactness, top-k now keeps NULL scores
too: up to k of them, first or last as the ORDER BY says. (DESC puts NULLs first by default; with
NULLS LAST and fewer than k scores, NULLs fill the rest.) Before, the `Query` API's top-k left
them out, and still does unless asked.

**Two fixes on the way:**
* **The scan's batch** was always `batchSize` rows (64K) however few rows it would read. For a
  1,024-dimension vector column that is 268 MB, for 300 reviews. It now takes the smaller of
  `batchSize` and the rows in the selected row groups: 2.1 MB there.
* **That exposed a latent bug.** The fused aggregate (and the GPU backend) sized their work items as
  capacity ÷ rows per item, rounded down. A batch that isn't a multiple of 64 rows lost its last
  rows. Batches had always been multiples of 64K, so it never showed. Both now round up.
  `SmallScanTest` fails without that fix.

**Run with a real model** (`gradle :xolve-agent:sqlSearchDemo -Pargs="embed=Qwen3-Embedding-0.6B-Q8_0.gguf"`):
* **Embedding:** 300 of the agent loop's reviews (§5zo), embedded by `Query.embed` through jitLLM on
  the GPU in 12.2 s, 1,024 dimensions.
* **"A garden hose that leaks"** ranks region 3's leaking-hose reviews first (0.62 to 0.67).
* **"The item was damaged in delivery"**, with `stars <= 2 AND category <> 'garden'` fused into
  the same kernel as the score, finds the three damaged-book reviews (0.57 to 0.75).
* **Counting by meaning:** `COUNT(*) ... WHERE COSINE_SIMILARITY(...) > 0.6 GROUP BY region` is one
  fused aggregate, which finds region 3's five.
* **Timings:** each query took 125 to 185 ms after the first. The first took about 1.1 s, which
  includes embedding its question.

**Tested** (`VectorSqlTest`, a deterministic word-hash embedder, 6,000 rows with NULL vectors):
* **The four metrics** against an ARRAY literal, filtered, through top-k: ids and scores against
  the same arithmetic done row by row.
* **`EMBED`:** embedded once and cached.
* **NULLs:** first under DESC, filling the rest with NULLS LAST, left out with `IS NOT NULL`.
* **Parameters:** a bound vector, the vector selected back, and the parameters' inferred types.
* **Scores elsewhere:** in a filter and a GROUP BY.
* **The refusals and their reasons.**
* **Top-k** for an ordinary ORDER BY.

**Not yet:**
* the similarity functions through the Spark rule (built since: Spark's own, §5zv);
* `EMBED` of a column (`Query.embed` from SQL);
* approximate indexes (roadmap item 21; built since: §5zu).

## 5zu. Built: an IVF vector index (`VectorIndex`)

Exact search scores every row. That is the right default, and in a fused kernel it is quick, but
its cost grows with the table. An index lets a search read a small part of the table.

**The index is the table, clustered.**
* **Clustering:** `VectorIndex.build(source, 'emb', target, lists: 700)` runs k-means on a sample
  of the vectors (spherical, on unit vectors, for cosine and dot product; plain for Euclidean),
  from a seeded random start, 12 iterations.
* **The lists:** every row, all its columns, goes to its nearest centroid's list. Each list is a
  Parquet file of its own (`list-00042.parquet`).
* **The index files:** the centroids go to `_centroids.f32`, and the description (column, metric,
  dimensions, rows per list) to `_index.json`. Both names start with `_`, so a table reading the
  directory skips them (§5zs's `dataFiles`), and the directory is an ordinary table of every row.
* **Exact search still works on it:** it reads every list.
* **NULL vectors** go to list 0, so no row is lost.
* **The Parquet writer** now writes vector columns too: `FIXED_LEN_BYTE_ARRAY` of `dim × 4` bytes,
  as the scan reads them. Before, embeddings could be read and scored but not written by Xolve.

**A search probes the lists nearest the query.**
* **The probe:** `index.query(q, nprobe)` is a `Query` over the files of the `nprobe` lists whose
  centroids are nearest q. The filter, the score and the top-k then run on those rows, exactly as
  over the whole table.
* **What's approximate:** a row in a list not probed is no candidate, so recall is what the probe
  costs. The scores themselves are exact.

**In SQL**, approximation is asked for by name, as the approximate aggregates are (§5ze):
* **The functions:** `COSINE_SIMILARITY_APPROXIMATE(emb, q [, nprobe])`, `COSINE_DISTANCE_`,
  `INNER_PRODUCT_` and `L2_DISTANCE_APPROXIMATE` (Doris's names).
* **Where they work:** as the ORDER BY key of a LIMIT, best first, over a table whose directory
  holds an index on that column, built for that kind of metric. There the query reads only the
  probed lists' files (those its filter would read), and the plan says so: `vector index: probing
  8 of 700 lists (<rows> of 500000 rows), top 10`. `nprobe` defaults to √lists.
* **Refused everywhere else, with the reason:** in WHERE, without a LIMIT, ordered worst first,
  over a table with no index, or with an index on another column or for another metric. The
  function is then neither silently exact nor silently approximate.

**Measured** (`gradle vectorIndexBench`: 500,000 vectors of 128 dimensions, clustered around 200
centres, 700 lists; 20 queries near the centres; Apple M4 Pro):

| | CPU, a query | recall@10 | rows read | tornado (GPU), a query |
|---|---|---|---|---|
| exact, every row scored | 172.1 ms | 1 | 100% | 142.4 ms |
| nprobe 4 | 16.5 ms | 0.995 | 0.7% | 15.0 ms |
| nprobe 8 | 12.0 ms (14×) | 1.000 | 1.3% | 14.8 ms |
| nprobe 32 | 15.9 ms | 1.000 | 4.7% | 23.4 ms |
| nprobe 64 | 22.2 ms | 1.000 | 9.1% | 28.7 ms |

What the numbers mean:
* **A fixed cost dominates.** Below about 32 lists, it hardly matters how many are read: each query
  spends 12 to 16 ms on planning, opening files and starting the kernel.
* **The GPU doesn't help the probe.** Its batches are small, so the device's start-up outweighs the
  little work there is.
* **The data is kinder than real embeddings.** Clean synthetic clusters give near-perfect recall;
  real embeddings overlap more, and want a larger nprobe for the same recall.
* **The build** took 70 s: one CPU pass to sample, k-means on 44,800 vectors, then one pass assigning
  every row to its list (700 dot products each) and writing.

**Tested:**
* **`VectorIndexTest`** (40 lists over 12,000 clustered vectors with NULLs):
  * every row and vector kept, and the index reopens as built;
  * exact search over the index equals exact search over the source;
  * probing 4 lists finds the exact top 10 (recall 1.0, 9% of rows read), filters included;
  * the build's refusals.
* **`VectorSqlTest`:**
  * the approximate top-k probes the index (recall@10 1.0, 4 of 16 lists);
  * its scores are exact;
  * a filter applies within the probed lists;
  * each refusal gives its reason.

**Not yet:**
* the assignment in a kernel, for a faster build;
* indexes that `VectorTable` (the Spring AI and LangChain4j stores) keeps up to date as documents
  come;
* product quantisation, to keep the vectors compressed;
* HNSW, for a lower fixed cost per query, which matters more here than the rows read.

## 5zv. Built: Spark's vector functions under the Spark rule

Spark 4.3 has vector functions of its own: `vector_cosine_similarity`, `vector_inner_product` and
`vector_l2_distance`, over `ARRAY<FLOAT>`. The Spark rule (§5e) now gives them to Xolve's
similarity kernels (§5z), where one side is a column and the other a constant:

```sql
SELECT id, vector_cosine_similarity(emb, array(0.12F, -0.40F, ...)) AS score
FROM docs WHERE category = 2 ORDER BY score DESC LIMIT 10
```

**Spark's answer, bit for bit.** The rule only takes what gives Spark's result (§5e), and Spark
computes these differently from Xolve's float kernels:
* **The arithmetic:** Spark's `VectorFunctionImplUtils` widens each float to double, sums eight
  products left to right and adds them to a running total, then the rest one by one, and rounds
  the result to float. Xolve's kernels sum in float.
* **The NULLs:** a cosine is NULL where either norm is 0 (Xolve's gives NaN), and a NULL element
  makes the result NULL.
* **The errors:** arrays of different lengths raise `VECTOR_DIMENSION_MISMATCH`.

So `VectorSimilarity` has a Spark dialect (`VectorSimilarity.SPARK`), and the kernel generator
emits Spark's loop exactly: the same blocks of eight, the same order of additions, in double. The
query's own sum of squares is computed on the host in Spark's order. On the CPU backend this is
bit-identical to Spark, which `SparkVectorTest` checks on every row.

**Only where Spark computes them that way.** Spark 4.2 summed in float, and its cosine was NULL
below `Float.MIN_NORMAL`; 4.3 moved to double. Rather than trust a version number, the translator
calls the running Spark's own `VectorFunctionImplUtils` once, on 40 pairs of vectors where float
and double sums differ, and compares each result with Xolve's port, bit for bit. Where any differs,
the functions stay with Spark, with the reason. Under Spark 4.2 (`xolve-gluten` runs the same tests
there) that reads `Spark 4.2.0 computes vectorCosineSimilarity differently from Spark 4.3, whose
arithmetic Xolve reproduces (3.3405074E-4 against 3.3405822E-4)`.

**On a GPU:**
* **With fp64,** cosine and inner product are exact as well. A float times a float is exact in
  double, so a device that fuses a multiply and an add gets the same sums.
* **L2 distance's squares are rounded,** so a device that fuses them into the sum could differ in
  the last bit. It counts as drift, like the transcendental functions (§2): with fp64 it needs
  `spark.xolve.allowDrift=true` on the GPU, and stays with Spark in a filter.
* **Without fp64** (Apple GPUs), the node stays with Spark, with the reason. With
  `spark.xolve.allowDrift=true` the similarities are computed in float (`SPARK_FLOAT`, Spark's
  NULLs kept), in a projection only: in a filter they could select different rows, so a filter
  stays with Spark.
* **Not yet run on a device with fp64.** This machine's GPU (Metal) has none, so the exact device
  path is untested; `gradle :xolve-spark:sparkVectorGpu` checks it bit for bit where there is one.

**Rows the kernel can't take go to Spark.** Spark reads the column as `ARRAY<FLOAT>`, a list per
row; the kernel wants `dim` floats per row, as Xolve's vector columns are laid out.
* **Staging:** each array is copied into the kernel's vector layout. A NULL array is NULL.
* **The rest:** an array of another length, or with a NULL element, is NULL to the kernel too. The
  row is then evaluated by Spark itself (`XolveRowEval`: Spark's own predicate and projection,
  made per partition), and its selection bit and computed columns are overwritten.
* **So errors come where Spark raises them.** For a wrong-length row, Spark evaluates the filter
  first. Where the filter drops the row, neither raises an error. Where Spark evaluates the
  similarity, both raise `VECTOR_DIMENSION_MISMATCH`.
* **IS NOT NULL on the column,** which Spark infers next to a similarity, reads the vector's
  validity. A row the kernel couldn't take is decided by Spark anyway.

**What stays with Spark, with the reason:**
* two columns compared with each other;
* `vector_norm` and `vector_normalize`;
* a constant with a NULL element;
* an `ARRAY<FLOAT>` column that only a NULL test reads;
* a filtered node that outputs an array column (compaction doesn't copy arrays yet).

Xolve's own scan doesn't read `ARRAY<FLOAT>`, so these nodes always run over Spark's scan.

**Measured** (`gradle :xolve-spark:sparkVectorBench`: 100,000 vectors of 384 dimensions,
local[2], Apple M4 Pro, best of 5; a second run moved each figure by about 10 ms):

| query | Spark alone | Xolve, CPU (exact) | Xolve, GPU (float, drift allowed) |
|---|---|---|---|
| every score, into the no-op sink | 91 ms | 84 ms (kernel 20 ms) | 99 ms (kernel 37 ms) |
| the best ten | 82 ms | 93 ms (kernel 22 ms) | 94 ms (kernel 36 ms) |

There is no speedup here. Spark's own loop is tight, and most of the time goes to decoding nested
Parquet arrays and staging them. What changes is that a vector similarity no longer keeps a whole
Project or Filter with Spark. It now fuses with the rest of the node's expressions, and with a
partial aggregate over them (§5zg), in Spark's arithmetic.

**Tested:**
* **`SparkVectorTest`:** Spark alone and with Xolve on the CPU, every float compared by its bits:
  * the three functions in a projection, the constant on either side;
  * a filter on the score, arithmetic on it, the best ten, and a partial aggregate;
  * NULL vectors, zero vectors (NULL cosines), and rows with a NULL element (over 200, evaluated
    by Spark);
  * a wrong-length row, filtered out before the similarity (no error) and evaluated (Spark's
    error, from both);
  * the refusals and their reasons;
  * under Spark 4.2 (`xolve-gluten`), every one of them kept by Spark, with the reason.
* **`VectorTest`:** the Spark dialect's kernel against a port of Spark's loop, bit for bit, at 21
  dimensions (two blocks and a tail).
* **`sparkVectorGpu`** on this machine: refused without fp64. With drift allowed, it ran on the
  GPU, within 1e-5 for cosine and 1e-6 of the norms' product for the inner product, and a filter
  was refused.

**Not yet:**
* ~~Spark's `ORDER BY ... LIMIT` as Xolve's top-k~~ (built: §5zw);
* ~~staging straight from Spark's contiguous child vector, rather than array by array~~ (measured,
  and not worth it: see below);
* ~~Spark 4.3's nearest-by join (by similarity or distance), which Spark rewrites into a cross join
  and a top k per left row~~ (built: §5zx).

**Where the time goes** (the best ten of 100,000 embeddings, CPU backend, warm; `sparkVectorBench`
prints it). Summed over the two tasks, a run waits about 85 ms for Spark's Parquet reader, stages for
13 ms and computes for 20 ms, in 82 to 85 ms on the clock. Two ideas were tried and dropped:
* **One copy per batch** instead of one per array saved 1 to 2 ms of the 13, which didn't show in the
  total. Spark's vectors hand out their floats as a new array either way.
* **Xolve's own scan** took 43 ms on two threads for as many vectors stored in its own layout, about
  what Spark's reader takes. So reading `ARRAY<FLOAT>` itself would gain nothing by itself.

A query that scores each row once is therefore bound by reading. What would change that is more
arithmetic per row read, as in the nearest-by join, where every row is scored against every query (§5zx).

## 5zw. Built: Spark's `ORDER BY ... LIMIT k` over Xolve

Spark runs `ORDER BY score DESC LIMIT 10` as one node, `TakeOrderedAndProject`. Over a Xolve node it
turned every row Xolve computed into a row of its own, copied it and compared it, to keep ten.

**Xolve now holds back the rows that can't be in the answer.** `XolveTopKExec` goes between the two
(`SparkTopK`):
* **The bar:** each partition keeps the k best values of the first sort key it has seen. The worst
  of those is the bar, and only rows that reach it go on to Spark.
* **Spark's node stays,** and still does the ordering. A row is held back only where k rows are
  strictly better on the first key, so ties pass, and the other sort keys, the tie itself and
  `OFFSET` (which Spark counts in its k) are decided by Spark as before.
* **Spark's order:** NaN is above everything, -0.0 equals 0.0, and NULLs come first or last as
  asked. Values are compared as a long. NULL shares its long with the most extreme value, which at
  worst makes them a tie.
* **Memory:** k numbers per partition. No row is kept: a batch raises the bar, then its rows that
  reach it pass.

**A score that isn't selected.** For `SELECT id FROM docs ORDER BY vector_cosine_similarity(emb, q)
DESC LIMIT 10`, Spark plans no projection: it evaluates the score inside its own node, where the
rule (§5e) never saw it. The rule now moves such an expression into a projection, which becomes one
Xolve node, and Spark orders by the column. Where Xolve can't run the expression, Spark's plan is
unchanged.

**What stays with Spark, with the reason:** a first sort key that isn't a number, date or timestamp
(a string, say), a LIMIT above 100,000, and output columns that compaction can't copy, such as
arrays. `spark.xolve.topK=false` turns it off.

**Measured** (`gradle :xolve-spark:sparkTopKBench`: local[2], CPU backend, Apple M4 Pro, best of 5
in each of two runs, ms):

| query | Spark alone | Xolve, without it | Xolve, with it | rows to Spark |
|---|---|---|---|---|
| 20M rows, `price * qty`, k = 10 | 309, 315 | 363, 441 | 116, 103 | 208 |
| the same, k = 1000 | 381, 330 | 392, 447 | 117, 115 | 19,648 |
| 20M rows, each better than the last, k = 10 | 706, 628 | 662, 619 | 289, 188 | 3,080 |
| 100K embeddings (384 dimensions), cosine, k = 10 | 91, 97 | 86, 87 | 80, 79 | 56 |

* **With many rows and a cheap score** it is about three times faster than Spark alone. Without it,
  Xolve was slower than Spark on the same query.
* **With embeddings** it makes little difference: most of the time goes to reading the arrays (§5zv).

**Tested** (`SparkTopKTest`, with Xolve as the scan and over Spark's; also on Spark 4.2 in
`xolve-gluten`). Every answer is compared with Spark alone, in order:
* each direction and NULL order, for k from 1 to 1000, over values with NaN, both zeros, infinities,
  NULLs and the extreme integers;
* keys passed through from the table: INT, BIGINT and DATE;
* 12,000 rows tied for first place, and the two zeros tied at the cut-off;
* filters, `OFFSET`, a LIMIT above the number of rows, and rows in the worst order;
* scores that aren't selected, and each refusal.

Dropping ties, ranking NULLs at the wrong end or ranking -0.0 below 0.0 each makes a test fail.
`sparkVectorGpu` checks the best ten with scores computed on the GPU in float.

**Not yet:** the same under a table scan with nothing computed (`ORDER BY price LIMIT 10` alone),
where the Parquet statistics could skip whole row groups once the bar is high enough; and over a
join (§5e).

## 5zx. Built: Spark 4.3's nearest-by join

```sql
SELECT q.id, d.id, d.title
FROM questions q JOIN docs d EXACT NEAREST 10 BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)
```

Spark 4.3 rewrites this into a join of every query with every row, a sort of all the pairs by query, and
`MAX_BY(struct(d.*), score, 10)` per query. Both embeddings travel with each pair, about 3 KB at 384
dimensions, so 100 queries against 100,000 rows put roughly 30 GB through a sort to find 1,000 rows.

**Xolve replaces the join, the sort and the partial aggregate with one node,** `XolveNearestExec`
(`SparkNearest`). Each task reads a row once, scores it against every query, and keeps it only if it is
among some query's best k so far.

* **Spark still finishes the job.** One row per query leaves each task, in the layout of Spark's own
  partial `MAX_BY` buffers (values, scores and a heap of slot numbers). Spark's shuffle, final aggregate
  and everything above are untouched, as with partial aggregates (§5zg).
* **The scores are Spark's, bit for bit:** its double sums in blocks of eight (§5zv), with each vector's
  norm computed once rather than once per pair. A pair that arithmetic doesn't cover (another length, a
  NULL element, an empty vector) is evaluated by Spark's own expression, so its errors are Spark's too.
* **Ties:** Spark doesn't define which of several equal scores it keeps. Neither does Xolve.
* **Few rows are copied.** Batches are read in place, and a row becomes a Spark row once, when a query
  first keeps it, however many queries do.
* **Memory is asked of Spark.** The rows kept count against the task's execution memory. When Spark has
  no more, the rows so far go out as partial results and their scores stay, so a later row must still
  beat them.
* **One partition, no shuffle:** Spark then plans a single complete aggregate. Its final half goes back
  over Xolve's node, whose rows are sorted by query first.
* **Written by hand,** `MAX_BY(d.id, score, 10)` or `MIN_BY` over a cross join gets the same node.

It runs on the CPU whatever `spark.xolve.backend` says. `spark.xolve.nearest=false` turns it off.

**What stays with Spark, with the reason:**
* `LEFT OUTER`, and a join with a condition;
* a ranking other than one of the three vector functions between a column of each side;
* a join where the queries aren't the side Spark broadcasts. Above `spark.sql.autoBroadcastJoinThreshold`
  (10 MB) Spark plans a `CartesianProduct`. It judges a filtered table by the size of its files, so
  queries picked out of a large table count as large: put them in a table of their own;
* Spark 4.2, which has `MAX_BY` with a k but sums its vectors in float.

**Measured** (`gradle :xolve-spark:sparkNearestBench`: the best 10 of 100,000 embeddings of 384
dimensions, local[2], Apple M4 Pro, best of 3 in each of two runs, ms):

| queries | Spark's join | Spark, written by hand | Xolve |
|---|---|---|---|
| 10 | 962, 1,130 | 808, 778 | 184, 166 |
| 100 | 40,910 (see below) | 9,527, 9,404 | 630, 648 |
| 1,000 | not run | not run | 5,404, 5,329 |

* **Written by hand** means scoring inside the join and passing only ids to `MAX_BY`, the best we found
  in plain Spark SQL. With 100 queries Xolve is about 15 times faster than that, and about 60 times
  faster than Spark's own join.
* **The 40,910** is from an earlier session the same day, best of 2, and wasn't repeated: that join
  spills tens of GB (the benchmark's `all` argument runs it).
* **What's left is arithmetic.** The scoring and a top 10 alone, in a plain loop over arrays on two
  threads, took 507 ms for 100 queries, without reading the table.

**Tested** (`SparkNearestTest`, `SparkMemoryTest`): against Spark alone, with adaptive execution on
and off, the same rows in the same order within each query:
* the three metrics, greatest and least, `EXACT` and `APPROX`, the arguments either way round;
* NULL and zero vectors, NULL elements, a NaN, a value of 1e38, and Spark's error for a wrong length;
* every column of both sides, filtered and computed inputs, fewer rows than k, and none;
* 500 rows with five distinct vectors (the same scores, and no row twice);
* one partition, and queries sharing a group;
* a Spark with 19 MB of execution memory, where 36 MB of rows are kept;
* each refusal.

Ranking NaN least, leaving the heap out of order, or leaving the rows unsorted without a shuffle each
makes a test fail.

**Not yet:**
* `LEFT OUTER`, and query tables too large to broadcast;
* any other ranking expression (the nearest time or price, say), where Spark would evaluate the score
  and Xolve would still save the sort;
* the GPU. Exact scores need fp64, which Apple's GPUs lack, so it would be for NVIDIA, or for float
  scores where drift is allowed;
* several queries scored at a time in one loop, which should use the CPU's vector units better.

## 5zy. Built: TPC-H under the Spark rule, and the types it asked for

How much of an ordinary workload does Xolve take? `gradle :xolve-spark:sparkTpch` runs the 22 TPC-H
queries with and without Xolve, compares the answers, and counts the reasons Xolve logs for what it
leaves to Spark. The data comes from Trino's Java port of the generator, with TPC-H's types: BIGINT keys,
DECIMAL(12,2) amounts, DATEs. `types=double` makes the amounts DOUBLE, to see past the decimals. These
are development runs, not TPC-H results.

**The first answer was: almost none of it.** Xolve took part in 4 of the 22 queries. BIGINT keys and DATE
columns blocked nearly every filter, often only for the `IS NOT NULL` that Spark adds to a join key, and
a filter left to Spark keeps the joins and aggregates above it there too.

**Types, under the Spark rule:**
* **DATE** is an INT day count in the kernel, as in Xolve's own queries (§5zm).
* **`IS [NOT] NULL` of a column of any type** stages its validity bits and nothing else.
* **BIGINT comparisons** are done in 64 bits, on the CPU and the GPU. (Groovy keeps a `long` literal in a
  static field, which TornadoVM can't compile, so a constant is put together from two ints.)
* **`IN` over INT, BIGINT and DATE**, up to 16 values.
* **DECIMAL columns are carried** through a filter; computing with them is still Spark's.
* **Strings in Spark's dictionaries** are tested once per distinct string in a batch, not once per row.

**Then the joins.** With the filters taken, Xolve's broadcast join (§5e) ran in more queries, and was 3 to
6 times slower than Spark's: each task built its own table, through a Java map per row. Now:
* one table per executor, shared by its tasks and dropped with Spark's broadcast, built from typed columns;
* whole-number keys are looked up in primitive arrays, with no object per row;
* columns are read from Spark a batch at a time, and build columns are copied in typed loops;
* DATE columns can be carried by either side.

`Query.join` uses the same table, so it gains too.

**Measured** (scale 1, local[4], CPU backend, Apple M4 Pro, best of 5 after a warm-up, all 22 queries,
every answer the same as Spark's):

| amounts | queries Xolve takes part in | Spark alone | with Xolve |
|---|---|---|---|
| DECIMAL | 20 (was 4) | 8,348 ms | 8,450 ms |
| DOUBLE | 21 (was 4) | 6,891 ms | 7,118 ms |

* **This is coverage, not speed.** Xolve is level with Spark overall: up to a third faster on q17, and
  slower by up to 65% on short queries such as q6, q11 and q14. Cheap filters are what Spark's own code
  generation is best at.
* **By default these stay with Spark.** `spark.xolve.backend=gpu` leaves expressions below
  `spark.xolve.minCost` to it, and these are far below. (DECIMAL sums have since become an exception: §5zz.)
* **DECIMAL sums are where the time is.** q1 takes Spark 1,161 ms with DECIMAL amounts and 264 ms with
  DOUBLE.

**Tested:**
* **`SparkTpchTest`:** all 22 queries at scale 0.01, with both kinds of amount.
* **`SparkTypesTest`:** each type in filters and joins, with NULLs, values either side of 2^53, the ends of
  64 bits, decimals of 7, 15 and 38 digits, dictionaries that change between files, and repeated,
  missing and NULL join keys. Breaking each part on purpose makes a test fail.
* **`sparkTypesGpu`:** seven of the filters on this Mac's GPU, with Spark's rows.

**Not yet:**
* ~~DECIMAL arithmetic, comparisons, sums and averages, and joins that carry DECIMAL columns~~ (built: §5zz);
* joins with a condition besides the keys;
* GROUP BY a DOUBLE, `YEAR(date)`, and `SUBSTRING`;
* joins above something Spark kept, whose rows are no longer columnar: the reason given most often now
  (16 queries), though mostly a consequence of the others.

## 5zz. Built: DECIMAL under the Spark rule

Money is DECIMAL in most warehouses, and Spark sums it slowly: TPC-H's q1 takes about four times as long
with DECIMAL amounts as with DOUBLE (§5zy). Xolve now computes with DECIMALs under the Spark rule, to the
last digit, and q1 takes about the same time with either.

**A DECIMAL is a whole number.** The kernel sees the unscaled value as a 64-bit integer and the scale is
known when the kernel is generated, so `price * (1 - discount)` is `price * (100 - discount)`. It is exact,
and it needs no double precision, so it runs on GPUs without fp64 too.

**Overflow is ruled out a batch at a time.** The types can't rule it out: DECIMAL(12,2) times DECIMAL(13,2)
allows 25 digits, and 64 bits hold 18. The values nearly always can. While staging a batch, Xolve notes
the largest magnitude in each column and works out from those how large each step of the expression can get
(`LongBounds`). If everything fits, the kernel runs with no check per row. If it might not, Spark's own
expressions evaluate that batch, as they already do for odd vectors (§5zv).

**SUM, AVG, MIN and MAX** are kept in 128 bits by the partial aggregate (§5zg) and leave it as Spark's own
buffers, for DECIMALs of any precision. Spark's running sum becomes NULL when it passes 38 digits and stays
NULL even if later values would bring it back; so does this one, and the query then gives Spark's NULL or,
in ANSI mode, Spark's error.

**Also:** comparisons, `IN`, `CASE`, casts that widen, GROUP BY a DECIMAL of up to 18 digits, and DECIMAL
columns carried by either side of a broadcast join.

**What stays with Spark, with the reason:** whatever rounds (division, `ROUND`, narrowing casts, products
that lose digits after the point), values computed from a column of more than 18 digits (its plain SUM is
taken), DECIMAL mixed with DOUBLE, and DECIMAL join keys. DECIMAL arithmetic also keeps Spark's scan, since a
batch may have to go back to Spark.

**Measured** (TPC-H at scale 1, DECIMAL amounts, local[4], CPU backend, Apple M4 Pro, best of 5 in each of
two runs, ms; every answer the same as Spark's):

| | Spark alone | with Xolve |
|---|---|---|
| q1 (eight sums and averages over 6M rows) | 1,104, 1,125 | **282, 270** |
| q17 (an average per part, then a join) | 740, 730 | **405, 414** |
| q6 (one sum over 2% of the rows) | 64, 64 | 73, 76 |
| all 22 queries | 8,221, 8,230 | **7,340, 7,280** |

* **The gain is in the sums.** The other queries are level, within about 60 ms either way: their aggregates
  sit above joins whose output is rows, where Xolve's partial aggregate doesn't reach.
* **With DOUBLE amounts** the 22 queries are 6% slower with Xolve in this session (6,503 against 6,865).

**On by default.** The default backend (`gpu`) leaves expressions below `spark.xolve.minCost` to Spark, whose
generated code is faster for cheap ones. DECIMAL sums are the exception, so a partial aggregate with a SUM or
AVG that Spark keeps in more than 18 digits now goes to Xolve's CPU backend when the GPU doesn't want it.
(Spark sums shorter ones as BIGINT, which is fast, so they stay.) The answers are the same either way; only
who computes them changes. `gradle :xolve-spark:sparkDecimalBench` is where the rule comes from (TPC-H's
lineitem, 6M rows, ms, Spark alone / default settings):

| rows kept, groups | 1 sum | 2 sums | 4 sums |
|---|---|---|---|
| all, 7 groups | 193 / 53 | 425 / 73 | 759 / 92 |
| all, 1.5M groups | 507 / 346 | 906 / 569 | 1,517 / 956 |
| 30%, 7 groups | 103 / 52 | 191 / 73 | 282 / 83 |
| 2%, 7 groups | 61 / 51 | 75 / 66 | 92 / 85 |

It was never more than a few ms slower there. TPC-H at scale 1 with default settings took 6,971 and 7,026 ms
against Spark's 8,201 and 8,242: better than `backend=cpu`, as the cheap filters and joins stay with Spark.
The costs are small ones: q6 is about 13 ms slower and q15 about 20 to 30. With DOUBLE amounts nothing is
taken, and the times are level (6,629 against 6,568).

**Memory.** The partial aggregate kept every group on the heap, whatever their number. It now asks Spark for
the memory as the groups grow, and when there is no more it puts them out and starts again, as the nearest-by
join does (§5zx): they are partial results, which the final aggregate merges.

**Tested** (`SparkDecimalTest`), digit for digit against Spark alone:
* arithmetic, comparisons across scales, CASE and casts;
* a column of small values with two of 18 digits: Spark evaluates 2 batches of 20, and the rows and sums that
  mix both kinds are right;
* aggregates by INT, string and DECIMAL keys, over no rows and over nothing but NULLs;
* sums past 38 digits, for good and only for a while, with and without ANSI mode;
* joins, and each refusal;
* the default settings: which sums are taken, and which stay;
* a subquery used twice, computed once, and two that differ by a constant or a function, computed separately;
* 200,000 groups in a Spark with 38 MB of execution memory (`SparkMemoryTest`), put out early many times.

Dropping the overflow test, the carry between the two halves of a sum, the 38-digit limit or the mark for an
empty sum each makes a test fail. `sparkDecimalGpu` checks four queries on this Mac's GPU, which has no fp64.

**Sums straight over a table** (`SELECT k, sum(amount) FROM t GROUP BY k`) have
nothing to compute below the aggregate, so their columns go to it as they are, with no kernel. That is q18's
large aggregate, 6M rows into 1.5M groups: 443 ms on Spark, 287 ms on Xolve.

**Repeated subqueries.** q18 has that aggregate twice, and with it on Xolve the whole query was 14% slower, not
faster. Spark computes a repeated subquery once, having compared the plans, and Xolve's nodes never compared
equal, so any subquery they took part in was computed every time. They now do: a node's translation and its
specs are equal when they do the same work over the same columns. q18 went from 965 and 984 ms on Spark alone,
and 1,106 and 1,128 ms with Xolve before this, to 835 and 842 ms. All 22 queries took 7,023 and 7,006 ms
against Spark's 8,297 and 8,302 in that session.

**Measured, and not worth building: sums above Spark's joins.** 18 of the 22 queries still have a partial
aggregate Xolve refuses, most of them because a Spark join feeds it rows. Few rows get that far: 319,000 at
most (q9), under 160,000 in every other query but q18 and q13, which at about 100 ns of CPU per row and sum
is some 8 ms on four cores. Counting refusals overstated it; counting rows didn't.

**Not yet:**
* division and `ROUND`. (Xolve's own queries and scan have DECIMAL columns now: §5zm.)

## 5zza. Built (a spike): Apache Ignite 2, with Xolve and jitNN on its nodes (xolve-ignite)

Apache Ignite 2 keeps a cache's rows in the memory of a cluster's nodes, split into partitions, and sends
code to the node that holds the data. It once had a machine learning library that worked that way; 2.16 moved
it out of the core, into an extension released once (January 2024). The spike asks two things: whether Ignite
is a place Xolve can read from, and whether jitNN can take the machine learning's place. Yes to both: Ignite
is **storage that also runs the work**, not an engine whose operators Xolve replaces.

```groovy
def sales = new XolveIgnite(ignite, 'sales', 'Sale')                 // a cache of binary objects
sales.aggregate('price > 20', ['region'], [['COUNT_STAR', null, 'n'], ['SUM', 'price', 'total'], ['AVG', 'qty', 'avg']])

new IgniteKMeans(new XolveIgnite(ignite, 'whiskies', 'Whisky'), features, 5).fit(startingCentres)   // xolve-jitnn
```

**Using it.** It's a separate module, and nothing happens unless code calls it: Xolve doesn't choose to run on
Ignite, and Ignite doesn't choose Xolve. The job runs on Ignite's nodes, so each needs the same jars and the
JVM flags in `xolve-ignite/build.gradle`. GROUP BYs run on Xolve's CPU backend; k-means takes the CPU or the GPU.

**How.** Ignite broadcasts a job to the nodes that hold the cache. On each, `IgniteScan` reads the node's
primary partitions into Xolve batches, a share of them on each thread; a Xolve query runs over them; and the
partial aggregates come back to be merged (COUNT, SUM, MIN, MAX and AVG). Only groups cross the network.
Every node says which partitions it read, and the query fails unless each was read exactly once, as happens
if a node joins or leaves meanwhile. That check also caught a mistake in the spike itself.

Ignite stores rows (binary objects), so this is where rows become columns. `IgniteScan` does it two ways:
through Ignite's public `BinaryField`, which boxes every number, or from the objects' bytes, whose layout is
internal to Ignite.

**k-means.** `IgniteKMeans` is Lloyd's algorithm, as jitNN's `KMeans` has it. Each node turns its rows into
one jitNN tensor, once. Then each iteration sends the centres out and brings back each cluster's count and
sums, added in double. The rows stay where they are.

**Checked.** `XolveIgniteTest` (4 tests, three nodes in one JVM, a backup copy of every partition): 20,000
rows with NULLs and strings come back value for value both ways, backups not counted twice; GROUP BYs by
number, by string and over everything agree with the rows; a sum of 0 merged with NULLs stays 0; other types and
functions are refused, with the reason. `IgniteKMeansTest` compares the centres with a
double-precision k-means: the three nodes' are within 1e-5 of it. jitNN's own, over all the rows in one
tensor, are up to 0.003 away, as its float sums tip a few rows that lie between two centres.

**Results.** M4 Pro, three nodes, each its own JVM on this one laptop, so they share its cores and its GPU: these
compare the engines, and say nothing about scaling. `./gradlew :xolve-ignite:igniteDemo`: 3M rows, a GROUP BY
by region, 4 threads a node for H2 and for Xolve, median of 6 runs after the first, the same answers from all:

| | `price > 20` | a filter with a polynomial and a square root |
|---|---|---|
| Ignite SQL, H2 engine (the default in 2.18) | 314 ms | 663 ms |
| Ignite SQL, Calcite engine (the default from 2.19) | 340 ms | 379 ms |
| Xolve, fields through Ignite's API | 159 ms | 181 ms |
| Xolve, fields from the objects' bytes | **157 ms** | **159 ms** |
| Xolve, from the bytes, 1 thread a node | 369 ms | 382 ms |

Turning rows into columns is not what costs. Ignite's own scan, with no object read, takes 92 ms; with three
columns decoded, 101 ms from the bytes and 107 ms through the API; with all six, 107 and 150 ms. So the
public API is nearly as good when a query uses few columns, and Ignite's scan is the floor for both.

`./gradlew :xolve-jitnn:igniteWhiskyDemo`: 3M whisky profiles of 12 flavours, 5 clusters, 100 iterations:

| | rows to tensors | an iteration |
|---|---|---|
| jitNN on 3 nodes, CPU | 213 ms | 169 ms |
| jitNN on 3 nodes, GPU | 273 ms | 64 ms |
| jitNN in one JVM, rows already in memory, CPU | | 211 ms |
| jitNN in one JVM, rows already in memory, GPU | | **23 ms** |
| Ignite ML 1.0 on 3 nodes (10 iterations) | in its iterations | 862 ms |

On one machine with one GPU, one JVM is the right choice if the rows fit: three nodes sharing the GPU took
2.7 times as long. Spreading the work is for rows that don't fit on one machine, or already live in Ignite.
Ignite ML's time includes its own loading, and it can't be given starting centres, so only the time per
iteration compares, roughly. All four jitNN runs ended within 0.001 of the double-precision centres.

**Not done.**
* Types beyond int, long, float, double, String, `java.util.Date` and `java.sql.Timestamp`: other fields are left out, and
  named. The last two are moments; they become TIMESTAMPs in the node's time zone, as in Ignite's own SQL. A DATE of
  Ignite's SQL (`java.sql.Date`) is among those left out: Ignite stores it as an object, without saying of what type.
* Transactions: a partition is scanned as it stands, as Ignite's own scan queries do.
* SQL: Xolve isn't behind Ignite's SQL. Its Calcite engine (the default from 2.19) lets a plugin change its
  planner, but only through internal classes.
* A real cluster. Every run here had all its nodes on one laptop.
* Ignite 3, a different codebase with a different API.

## 5zzb. Built (a spike): Apache Ossie metrics, answered by Xolve (xolve-ossie)

Apache Ossie (incubating, formerly Open Semantic Interchange) is a specification for sharing what a metric means
between BI tools, analytics and AI agents, so each doesn't define "revenue" again. A model, in YAML, has datasets,
their fields and metrics, and how they relate. Its Wide Table Query Interface (Layer 3) asks a question of one by
name, with no SQL:

```groovy
def ossie = new XolveOssie(OssieModel.load(Path.of('retail_model.ossie.yaml')))
        .table('retail.orders', orders).table('retail.customers', customers)      // the models' sources, as Parquet
ossie.query(dimensions: ['customers.region'], metrics: ['orders.total_revenue'], filters: ['orders.amount > 100'])
```

**Why this layer.** Ossie's Layer 2 puts measures into general SQL, with CTEs, correlated subqueries and
many-to-many joins. In a Layer 3 question each dataset that has metrics is left joined to those of the
dimensions and the filter, then grouped: the query Xolve already fuses. The specification also lets
an engine decline a question (`E_UNSUPPORTED_QUERY`), but never "answer the query differently", which is Xolve's own rule.

**How.** Expressions are parsed by Ossie's own ANTLR grammar. The model's names are resolved when it is read. A
query goes through the specification's checks in their order, and the first that fails gives its error code.
What is left becomes Xolve SQL. Only what means the same in both languages is translated:
Ossie's `/` keeps the fraction of integers, so it becomes a division in double, and an unknown function is declined.
A dataset's computed fields are evaluated before the join, so that a row with no match has NULL for them.

**Several datasets.** Revenue and refunds by region are two queries, one over each dataset: joining both to
customers at once would repeat the rows of each for every row of the other. Their groups are matched in memory, NULLs
equal. A group that only one query has keeps its row, with 0 for the other's counts and NULL for its sums. A metric
of both, such as a refund rate, is then evaluated for each group by `RowEvaluator`, as Xolve SQL evaluates what follows a
GROUP BY, with Calcite giving its type.

**FILTER, DISTINCT and percentiles.** Xolve SQL refuses them, and Ossie requires them. `FILTER (WHERE p)` becomes the CASE
that the specification gives as its equal. `COUNT(DISTINCT x)` is a query of its own, grouped by `x` as well, with the
values counted here, 0.0 and -0.0 as one. MEDIAN, `PERCENTILE_CONT` and `PERCENTILE_DISC` are the same query with a count
of each value, read off in order. So they are all exact, and hold every distinct value in memory. `STDDEV` and `VARIANCE` are Xolve SQL's (§5h).

**Dates and case.** `DATE_TRUNC`, `DATEADD`, `DATEDIFF` (boundaries crossed, not whole months elapsed), `EXTRACT`,
Ossie's functions of numbers, `CAST` to numbers and strings, `||`, `LOWER`, `UPPER`, `LENGTH`, `TRIM`, `LTRIM`, `RTRIM`, `LEFT`, `RIGHT`, `SUBSTRING` (from a constant position of 1 or more), `REPLACE`, `SPLIT_PART`, `POSITION`, `CHARINDEX`, `CONTAINS`, `STARTSWITH`, `ENDSWITH`, `ILIKE` and `REGEXP_LIKE` are Xolve's own (§5zm), with Ossie's meaning: its weeks start on a Monday, day 1. Its grammar reads the
`day` of `DATEADD(day, 7, d)` as a column's name, so that is left out when a model's names are resolved.
Timestamps go with them: `HOUR`, `MINUTE` and `SECOND`, hours to seconds in `DATE_TRUNC`, `DATEADD` and `DATEDIFF`, literals, `CAST`,
`TO_TIMESTAMP` of an ISO string, and `CURRENT_TIMESTAMP`. `TIMESTAMP` and `TIMESTAMP_NTZ` are the same, as the standard's `TIMESTAMP` has
no time zone, and a string with a time zone is declined. So is `MILLISECOND`, as Ossie doesn't say whether it counts the seconds too (item 24 of §7).
`CURRENT_DATE` and `CURRENT_TIMESTAMP` are SQL's (§5zm), the session's: Ossie's language builds on the SQL standard, and what its specification leaves out, the
standard says. A question is one statement, so all the SQL queries it takes have the same date and time. `EXTRACT(WEEK ...)` is
declined, though Xolve SQL has it: it isn't one of the standard's fields, and Ossie doesn't say yet how its weeks are
numbered (ISO's way is favoured on its list). `GREATEST` and `LEAST` are NULL if any argument is, as
Ossie and SQL:2023 have it. Ossie doesn't say what `CONCAT` makes of a NULL: here it is NULL, as `||` is.
It doesn't say which regular expressions `REGEXP_LIKE` takes, or whether one has to match the whole string: it is read as the standard's `LIKE_REGEX` (§5zm). Nor which whole
number a `CAST` of 2.5 gives, which the standard leaves to the engine: 3. And it doesn't say which sign `MOD` has.

A relationship's cardinality is only the model's claim. If the customers table has a key twice, a plain join
counts that customer's orders twice. So each joined dataset's keys are checked first, at the cost of a GROUP
BY for each join, and a repeated one is declined.

**The JSON form.** `query` gives columns and rows by position, as SQL would, so two columns can have the same name. `json` gives
the specification's JSON result binding: each column with its expression, and each row a map by name. There a column without an alias has its
whole reference for a name (`orders.total_amount`), and two of the same name are an error.

**Checked.** `WideTableComplianceTest` runs Ossie's own suite, unchanged, at commit `b8c7a8d`
(version 0.3.0.dev0). **Of its 61 cases, 58 pass** and 3 are declined, as the specification lets an engine do: 31 return rows, and 30 are questions that must be
rejected with the right code. The 3 (a29 to a31) have customers with a key twice: an order should count
once for each region its customer's rows are in, and Xolve says why it won't answer.
That is the whole suite for this layer, but not the whole language: any function below is still declined.
The suite's tables have a few rows each, so `XolveOssieTest` (27 tests) compares with plain Groovy over 20,000: a chain
of datasets, a composite key, computed fields, sums past an INTEGER, repeated keys, two datasets with groups the other
lacks, months and weeks, medians of each group. Leaving out any of five of the steps above makes a test fail. That found two wrong
answers in Xolve itself, for large integers (§5d). Ossie's lists of valid and invalid expressions parse as they say.

**For agents.** Started with `model=sales.ossie.yaml`, Xolve's MCP server (§5zn) has two more tools. `list_metrics` gives the
metrics and dimensions with the model's descriptions, synonyms and instructions, the datasets each metric reaches, and
which metrics Xolve can't compute, and why; it leaves out what the model hides. `query_metrics` asks for metrics by name. The
specification leaves the order of rows open, so they come largest first by the first metric, and a limit gives the top
ones. The server's instructions send an agent to the metrics before SQL, and have it say when a number is its own.

`./gradlew :xolve-agent:metricAgentDemo -Pargs="chat=<qwen3:8b GGUF>"` asks a local model five questions over the 4M-row sales
files, with Xolve's SQL tools alone and then with `xolve-ossie/examples/sales.ossie.yaml` too. pyarrow gives
the figures in the last column:

| question | SQL alone | with the model | by the definition |
|---|---|---|---|
| top region's revenue from books | 477,600,606 (left out the books filter) | 63,352,139 | 63,352,143 |
| turnover on garden and music | 1,089,940,711 (before tax is taken off) | 1,008,127,559 | 1,008,127,560 |
| average basket in region 3 | 1,061.39 (the same) | 981.73 | 981.73 |
| median price by region | no answer (refused) | 101.07 for the highest | 101.07 |
| toys sales with no review | 570,547 | 570,547 | 570,547 |

The SQL ran exactly as written each time: only the questions it answered weren't quite those asked. A model isn't
safe with metrics either. In an earlier run it asked for toys sales with `review = 'None'`, was given none, and
reported none; the tool's description now says that a missing value is NULL, and how to ask for one. These are single
runs of one small model on questions that use the example model's synonyms: they show what can happen, not how often.

**Not done.**
* The rest of the expression language that Ossie requires: `TIME` values, window functions, and `CAST` to BOOLEAN, or of strings to numbers.
* Layer 2, ontologies, and metrics over a source that has measures of its own.
* Tests of NULL on a string field of a joined dataset, which Xolve's kernels refuse.
* Sources are matched by name to tables given in code. Ossie has no way to name a Parquet file yet (its issue 104).
* No speed has been measured, and the queries of one question run one after another.

## 5zzc. Built: dates and times under the Spark rule

TIMESTAMP, TIMESTAMP_NTZ and the parts of a DATE were Spark's alone. Now `YEAR` to `SECOND`, `WEEKOFYEAR`, `DAYOFWEEK` and `WEEKDAY`, `DATE_TRUNC` and `TRUNC`,
`DATE_ADD`, `DATEDIFF`, `ADD_MONTHS`, `LAST_DAY`, `ts + INTERVAL` and casts between the three types run in Xolve's kernels, by the session's clock (`ZoneTable`, §5zm). Times can also
be compared, be the key of a partial aggregate, and have a MIN and a MAX.

**Spark's answers, row for row.** `SparkTimeTest` compares 50 expressions and 12 filters in five time zones, over two years of moments, so on both sides of every change of their clocks. It runs against Spark 4.3 and,
for Gluten, 4.2; `sparkTimeGpu` does two zones on the device. Where Spark's rules aren't Xolve SQL's, Spark's are followed:
* **24 hours are a day** in a day-time interval, so `ts + INTERVAL '24' HOUR` keeps the time of day.
* **A day that has two midnights.** `date_trunc('DAY', ts)` goes by the offset the time had, so in Havana on 1 November 2026 it gives two days, both shown as
  `2026-11-01 00:00:00`. In 4.3 `date_trunc('MONTH', ts)` does the same, and that November is two groups; by 4.2's source it is one. Xolve asks the Spark it is in, once.
* **Times past the year 9999**, which Spark allows, are beyond the zone's list: a batch with one is evaluated by Spark, as a DECIMAL's overflow is (§5zz).

Left to Spark, with the reason: `CAST(ts AS DOUBLE)` and the like, `DATE_FORMAT`, parts finer than a second, and a number of days that isn't a constant.

**What it is worth** (`sparkTimeBench`: 20M rows, New York time, local[4], Apple M4 Pro, best of 5, ms):

| | Spark alone | Xolve, `backend=cpu` | Xolve, default |
|---|---|---|---|
| by hour, a sum | 249 | **174** | 246 (kept) |
| by day, a sum | 253 | **153** | 251 (kept) |
| by month, `date_trunc` | 547 | 529 | 577 (kept) |
| office hours on weekdays, a sum | 324 | **174** | 273 (kept) |
| by year and month of a DATE | **149** | 427 | 132 (kept) |
| the hour in a heavy expression (40 terms) | **255** | 439 | 285 (kept) |
| the hour in one five times as heavy | 35,741 | 14,316 | **1,102** |
| a range of times, a sum | 84 | 116 | 98 (kept) |

* **The default takes little of it, on purpose.** At first it took all of it, and most queries were slower. Times are read through Spark's scan, in batches of 4,096 rows, and are no reason to go to a device:
  the rest of the work has to come to ten times `spark.xolve.minCost`. "Kept" columns differ from Spark alone only by noise.
* **The second to last row** is mostly Spark's trouble: an expression that long is probably past what it compiles.
* **Two keys are slow** in Xolve's partial aggregate: each row's are put in a list.

**Queries that end while others run** need TornadoVM 8.3.1: before it, closing one plan on Metal while another ran could take the JVM down. `testSharedGpu` checks it,
with six threads of short queries. Each kernel has its own copy of a zone's list, so tasks don't wait for each other over it.

## 5zzd. Built: exact GROUP BYs by jitSQL (xolve-jitsql)

[jitSQL](https://github.com/beestream-ai/jitSQL) (Apache-2.0, by TornadoVM's lead) is a SQL engine whose operators are generated Java, compiled for the CPU with the Vector API or for a GPU by
TornadoVM. It computes in whole numbers only: integers, decimals, dates and strings, no floating point. On the same files it was several times quicker than Xolve SQL, and
`xolve-jitsql` puts it to work under Xolve SQL:

```groovy
new XolveSql().table('sales', path).aggregates(new JitsqlEngine())
```

**What it is given is a GROUP BY and what is under it**, not the query. `AggregateEngine` is a small interface in `xolve-sql`, which knows nothing of jitSQL: an engine is offered the aggregate, with its scan,
filters, projections and joins, and may refuse it with a reason. The HAVING, the arithmetic over the results and the ORDER BY stay Xolve's, because there the two differ: in jitSQL
a division by 0 is NULL (Xolve follows IEEE), and NULLs sort last whatever the query says. The sums come back exact, an AVG as a SUM and a COUNT, and Xolve rounds and divides them as it does its own. So an answer is
the same to the last bit.

**Xolve plans its own query as well**, and runs it when jitSQL refuses, or fails as it runs. `explain` says which engine does the work, and why not jitSQL if it doesn't.

`Gate` is a list of what may be handed over; all else is Xolve's. It leaves out, among others:
* floating point, an outer join, `STDDEV`, a division inside a SUM, and any table but plain local Parquet files (a table format's deletes are its own scan's business);
* two tables that both have a column of the same name that is read: jitSQL knows columns by name alone. `a.x < b.x` compared a column with itself, and `COUNT(x)` counted NULLs where another table of the
  catalog had an `x`. So it is also given a catalog of just the query's own tables, and of them just the columns that are read.

jitSQL itself refuses a SUM or COUNT beside a MIN or MAX, and `<` on strings. And a query that gave more than 250,000 groups goes to Xolve from then on: jitSQL makes objects of each row of a result.

TPC-H at scale 1, M4 Pro, JDK 25, from SQL text to rows (`./gradlew :xolve-jitsql:jitsqlBench -Pargs="dir=/path/to/tpch"`, median of 9 after 9 to warm up, ms):

| | Xolve SQL | jitSQL, CPU | CPU, columns kept in memory | Metal GPU | GPU, kept on the device |
|---|---|---|---|---|---|
| q1 | 169 | 24 | 11 | 27 | 8 |
| q3 | 211 | 64 | 80 | 82 | 59 |
| q6 | 70 | 13 | 4 | 16 | 4 |
| q12 | 191 | 18 | 6 | 23 | 10 |
| q14 | 159 | 18 | 5 | 20 | 8 |
| `SUM(l_quantity)` by `l_orderkey`, 1.5M groups | 214 | 210, by Xolve | 210 | 209 | 236 |

Three of these read the files for each query, as Xolve does; the two that keep columns don't, so they compare with nothing here but each other. A query's first run takes longer, as jitSQL generates and
compiles its kernels: 0.2 to 0.8 s here, and 2.9 s for q3. They are kept on disk for the next JVM (`~/.cache/jitsql`).

**When the GPU's memory runs out**, the query is Xolve's. `-Dtornado.device.memory=8GB`, as in the timings, gives jitSQL more than TornadoVM's 4 GB; with 1 GB, most of these queries found no room, and
all the answers were right. Room comes back as other work leaves the device, so jitSQL is given the query again, from 10 seconds after it failed. Until TornadoVM 8.3.1 it never was: on Metal, running
such a plan a second time crashed the JVM. The pause is there because jitSQL's streamed run stops at the first batch that fails while another may still be on its way through the GPU, and that
one adds its sums to the totals of whatever run of the query is on by then. None was seen to, in six JVMs that tried again at once, but the answers are promised to the last bit. The pause also means
that a query that never fits costs a failed run now and then, not each time. `./gradlew :xolve-jitsql:jitsqlMemoryGpu` fills the GPU, and empties it, to check all this.

`JitsqlEngineTest` runs each query with jitSQL and without, and wants the same rows: 250 random ones each time (`-Prandom=3000 -Pseed=1` for others). Of 3,000, jitSQL did 2,383 and Xolve the rest, and the answers agreed on every
one that could be compared: Xolve by itself refuses 29, such as products that might pass 64 bits by their types alone. What they found:
* in jitSQL: an inner join whose key repeats on both sides failed the first time, as it should, and the second time left rows out without a word
  (mended there since). So a query that has failed here for any reason but room is never given to it again;
* in Xolve SQL: a condition on one side of a join, used above it, failed (TPC-H's q14), and so did a join with a side that can have no rows. Both are mended.

The module needs JDK 25, and jitSQL in `~/.m2` (its `build.gradle` says how), so it is only built where that is there, and isn't published. jitSQL was made with Calcite 1.36, and runs here with 1.42.

## 5zze. Built: Apache Druid as the serving layer, through Apache Polaris (`xolve-druid`)

The fraud story of §5zf with Druid serving it, and with a catalog in between: Xolve scores a million transactions and
aggregates them per region and hour into rows with DataSketches columns, written as an Iceberg table of Polaris (§5m);
Druid ingests that table through Polaris, and answers any range of hours and regions by merging the sketches.

* **The sketches are the kinds Druid merges:** HLL (`hllSketch`, §5ze: Druid's `HLLSketchMerge` and
  `APPROX_COUNT_DISTINCT_DS_HLL` take its bytes as they are, where Pinot reads no DataSketches HLL) and KLL doubles
  (`kllSketch`: Druid's `KllDoublesSketch`, from its native queries; Druid SQL has no KLL functions). Druid hashes strings
  as UTF-16 unless told otherwise, so its own sketches of the same strings wouldn't merge with these; the ids here are numbers.
* **`DruidFraudJob`** is the query, Druid's ingestion spec and its question. `IcebergCatalog.create` writes the rows into
  Polaris (an Iceberg table can now have binary columns). Druid's Iceberg input source reads the table's metadata through
  Polaris with Iceberg's REST client, and its data files with Druid's own S3 input source; the hour becomes Druid's time,
  and the HLL and KLL columns are merged as they are ingested. `DruidRest` is Druid's HTTP API: no Druid jars.
* **`DruidFraudTest`** (run when Druid, Polaris and their S3 are there): Druid's sums by region are Xolve's, its distinct
  counts are the same HLL sketches merged here with DataSketches, to the last digit, and its p99 scores for the night are within
  KLL's rank error of the exact ones, from every transaction Xolve scored.

`./gradlew :xolve-druid:druidDemo` (1M transactions, CPU, M4 Pro):

| step | time |
|---|---|
| Xolve: score, aggregate into 192 hourly rows with sketches, write them into Polaris | 3.1 s |
| Druid: ingest the table through Polaris | 6.7 s |
| Druid: by region over the day, merging 24 hourly sketches each | 17 ms |
| Druid: by region over the night, merging 6 | 17 ms |

The night stands out as it does in Pinot: p99 fraud scores of 0.49 to 0.67, against 0.25 to 0.41 over the whole day.

**Setting it up** (Druid 39.0.0, which needs Java 25; Polaris and RustFS as for `PolarisTest`, §5m; all on 127.0.0.1):
* Druid's Iceberg extension is a contributed one, not in the release: `java -cp "lib/*" -Ddruid.extensions.directory=extensions
  org.apache.druid.cli.Main tools pull-deps -c org.apache.druid.extensions.contrib:druid-iceberg-extensions:39.0.0`. It has
  Hadoop's S3A but not the AWS SDK's S3 client and transfer manager that S3A needs, so the six `*-2.55.6.jar` files of
  `druid-s3-extensions` it lacks are copied into it (`s3`, `s3-transfer-manager`, `arns`, `aws-query-protocol`,
  `aws-xml-protocol`, `crt-core`).
* `conf/druid/auto/_common`: `druid-s3-extensions` and `druid-iceberg-extensions` in the load list; `druid.host=127.0.0.1`
  and `druid.bindOnHost=true`; `druid.s3.endpoint.url`, `.signingRegion`, `druid.s3.enablePathStyleAccess` and
  `druid.s3.protocol` for the local S3 (Druid's S3 client wants a region when it starts); and a `core-site.xml` that maps
  `s3://` to S3A on the local S3 with its keys, for Iceberg's metadata. ZooKeeper gets `clientPortAddress=127.0.0.1` and
  `admin.enableServer=false` (its admin server would take port 8080).
* Druid can't run from an exFAT volume: its supervisor makes FIFOs, and macOS's `._` files beside each jar stop it loading
  extensions. It is in `build/druid-39.0.0`, started with `bin/start-druid -m 6g`.

```
./gradlew :xolve-druid:test -Dxolve.druid=http://127.0.0.1:8888 -Dxolve.polaris=http://127.0.0.1:18181 -Dxolve.polaris.s3=http://127.0.0.1:19000
./gradlew :xolve-druid:druidDemo -Pargs="druid=http://127.0.0.1:8888 polaris=http://127.0.0.1:18181 s3=http://127.0.0.1:19000"
```

**It found a fault in Xolve's writes.** Iceberg's location provider names an unpartitioned table's files `data//x.parquet`,
with an empty partition directory, and Xolve's object store paths collapse the `//`, so the file went to `data/x.parquet`
while the table's metadata had the other name. Xolve read it back, as it collapses both alike; Druid asked the store for
the name as written and was refused. Unpartitioned tables now take the provider's own form, and `IcebergWriteTest` checks
that each file the metadata names is an object of exactly that name.

**Not done:** Druid reading with the keys Polaris gives each table (it reads with its own here; its Arrow reader goes
through Iceberg's `FileIO`, and could), Druid's own catalog of the table (Druid 39's `CREATE TABLE`), and a dashboard over
Druid, as there is over Pinot.

## 5zzf. Built (a spike): a Groovy dataflow in one process (`xolve-dataflow`)

The in-process half of the orchestration question (§6): named steps that say, by their parameters' names, which others they
take, as Apache Hamilton's functions do; run with Groovy 6's own concurrency; and Xolve's plans passed from step to step,
so that a chain of steps is one fused query.

```groovy
def flow = Dataflow.define {
    sales           { String dir -> Query.parquet(dir) }                   // dir is given to the run
    revenueByRegion { Query sales, double minPrice ->                      // a plan: it goes on in the same kernel
        sales.filter { price > minPrice && qty != null }.project(region: 'region', revenue: 'price * qty * (1 + tax)')
             .aggregate(['region'], sum('revenue', 'revenue'), count(null, 'orders'))
    }
    bigOrders       { Query sales, double minQty -> sales.filter { qty >= minQty && price > 190 }.project(category: 'category', revenue: 'price * qty') }
    revenueShare    { List revenueByRegion -> ... }                        // rows: the plan is run, once
    bigOrdersByCategory(retries: 2) { List bigOrders -> ... }
}
def run = flow.run(['revenueShare', 'bigOrdersByCategory'], dir: 'data/sales', minPrice: 20d, minQty: 15d)
run.revenueShare; run.events; flow.explain('revenueShare'); flow.mermaid('revenueShare')
```

* **Where the ideas come from.** Hamilton: a step's parameters name what it takes, and a run asks for outputs and runs only
  what they need. Gradle's build scripts: the DSL, a call per step with its name and a closure, options in front
  (`bigOrders(retries: 2) { ... }`). Groovy 6's dataflow variables and async tasks: the runner (below). Airflow: retries.
  Apache Burr: a record of each step's start, end, thread and outcome (`run.events`), with the plans' runs among them.
* **A step's parameter types say what it takes of a plan.** `Query` is the plan itself, to go on with: a filter step and the
  aggregate after it run as one query, as if written so. `Result` or `List` is the plan run, once however many steps take
  it (`run.taken` says which it was). Untyped, a step takes what was given. Two steps that go on from one plan each get a
  copy of it (`Query.copy()`, new): the builder methods change a query in place.
* **Runs use Groovy 6.** Each run is an `AsyncScope`, each step an `async` task on a virtual thread with a
  `DataflowVariable` for its value; a step waits on its inputs' variables, so independent branches run side by side
  without the runner ordering anything. A step that fails, after its retries, fails what takes it, with its name.
* **Three ways to write it, one engine:** the DSL; a class whose public methods are the steps (`Dataflow.of(new SalesSteps())`,
  nearest to Hamilton); and plain calls that say what each step takes (`step('big', from: ['sales']) { ... }`).
* **Parameter names have to be in the class files.** Groovy keeps them with its `parameters` option (Gradle:
  `groovyOptions.parameters = true`; `CompilerConfiguration.parameters` for a script), javac with `-parameters`. Without,
  a step is refused with that said, or names its inputs with `from:`. A closure's implicit `it` names nothing.

`DataflowTest` checks the answers against the rows themselves, that a plan passed on is fused (the filter is in the
aggregate's kernel), that a plan two steps want as rows is run once, that two branches overlap in time, that only the
steps an output needs run, retries and failures, the class and plain forms, `explain` and `mermaid`, and the refusals
(an input not given, a cycle, a step with no known names). Dropping the copies, the sharing of a plan's rows, or the
concurrency each makes it fail.

`./gradlew :xolve-dataflow:dataflowDemo` is the dataflow of §5j, which Hamilton runs in Python over Xolve's Flight service:
the same four steps, here in one process. 4M rows, CPU, warm, median of 5:

| | ms |
|---|---|
| the Groovy dataflow: two Xolve plans side by side (101 and 49 ms), then Groovy over their rows | 138 |
| the same written out by hand, one query after the other | 173 |
| for comparison, Hamilton in Python over Flight (§5j, measured earlier, so only roughly comparable) | 157 |

**Not done (it is a spike):** caching a step's value between runs when its inputs haven't changed (as Gradle's up-to-date
checks, or Hamilton's caching); a plan two steps go on from is read twice, where it could be read once into the table
cache (§5zq); timeouts; steps that are themselves Xolve SQL; a step's own backend; and running a dataflow inside an Airflow
or DolphinScheduler task, which §6 has as the way the two layers meet.

## 5zzg. Built: one SQL task for agents on Spring AI, Embabel and Apache Burr (`xolve-agents`)

What Xolve is to an agent framework: the tool it checks its SQL with. Xolve runs a query exactly or refuses it with the
reason, and the reason is what lets an agent write the query another way. Three frameworks are given one task, so that
what differs is how each runs the loop:

| | how the loop runs | where Xolve is |
|---|---|---|
| **Spring AI** 2.1 | the model has one tool, `run_sql`, and Spring AI's tool calling runs the loop: the model decides when to try again | in process |
| **Embabel** 1.5 | typed states: in `Drafting` the model proposes a `Step`; in `Checking` Xolve runs it, with no model, and the result picks the next state (back to `Drafting`, or `Done`). Only `Checking` makes a `Done` with SQL, and only from a query Xolve accepted | in process |
| **Apache Burr** 0.43 (incubating) | a state machine of three actions (`draft`, `check`, `done`), with transitions on the state; Burr's tracker records every step, with the state before and after, for its UI | over Arrow Flight, from Python |

<!-- Drawn from docs/img/sql-agent.json: docs/img/slim-archify.py says how to redraw it -->
<picture>
  <source srcset="docs/img/sql-agent.svg" media="(prefers-color-scheme: light)">
  <img src="docs/img/sql-agent-dark.svg" width="880" alt="One question, one agent, the same for Spring AI, Embabel and Apache Burr. Ask: the bench gives the agent a question and the prompt, and the agent gives the model (qwen3 through Ollama) the question and the trail so far. Try queries, at most 8: the model gives a query to try, the agent sends it to Xolve SQL with run_sql (in process, or over Flight), and Xolve gives back rows, or REFUSED and why; the agent tells the model what Xolve said, and the model writes another query another way, which the agent runs. Answer: the model gives FINAL SQL, or CANNOT and why, and the agent gives the bench the answer and its trail. Score: the bench runs the answer's SQL and the reference in Xolve, and the answer is right if the two sets of rows match.">
</picture>

* **The task.** Eleven questions about the sales table, from "how many orders in each region?" to "how many orders above
  the average price in each region?". Each has a reference answer that Xolve works out itself; one (the median of each
  category) has none, because Xolve can't take a median in one statement, and the right answer is to say so. An agent's final SQL is run and its
  rows compared with the reference's (as many rows, each with the reference's values among its own, counts exactly,
  other numbers to one part in 10^4, in order where the question asks for an order).
* **The same for all three:** the prompt (`sql-agent/prompt.md`, and `steps.md` for the two that take steps), the
  model, what `run_sql` tells the model (the first 20 rows, or `REFUSED by Xolve:` and the reason), a limit of 8 queries,
  and a reminder in place of an answer when a query is sent again. The model is local, through Ollama, at
  temperature 0, with thinking off.
* **Refusals made for agents.** A column compared with a scalar subquery (`price > (SELECT AVG(price) FROM sales)`), which
  Calcite makes a join with the subquery's one row, was refused as "a join without an equality condition", about a join
  the model never wrote, and the model sent the same query again and again. The reason now says what to do: run the
  subquery on its own and put its value in.

`./gradlew :xolve-agents:springAiAgent` (or `embabelAgent`, `burrAgent`; `-Pargs="model=... runs=3 only=q1,q7"`) runs
the eleven, prints each answer and a table, and writes each answer's trail, every query with what Xolve said, to
`build/agents`. Burr's runs are in `build/agents/burr`, which its UI shows
(`burr_path=build/agents/burr build/burr-venv/bin/burr --no-copy-demo_data`). On an M4 Pro, 200,000 orders, 3 runs each:

| qwen3:8b | right | queries run | refused | seconds for the eleven |
|---|---|---|---|---|
| Spring AI | 10 of 11, each run | 14 | 5 | 38–40 |
| Embabel | 10 of 11, each run | 14 | 5 | 53–54 |
| Apache Burr | 9 of 11, each run | 15 | 5 | 53–55 |

* **The refusals the model met it got past:** `COUNT(*) AS count` (a reserved word: the model quoted it),
  `COUNT(*) FILTER (WHERE ...)` (rewritten as a `SUM` of a `CASE`), and `PERCENTILE_CONT` for the median (the model said
  Xolve can't).
* **One miss is the same for all three:** the average-price question. The model says, in its own words, that it
  should run the average first and use its value, and then sends the subquery again. That is the 8B model, not the
  framework. Burr's other miss is the toys share: the model divides one count by another, which in SQL is a whole-number
  division, so every share is 0. Burr asks Ollama in its plain JSON mode with the steps in the message, Embabel with its
  schema in a system message, and at temperature 0 the two take different paths from the first query on.
* **A larger model answers it.** qwen3.6:27b-coding (18 GB), one run each: Spring AI 11 of 11 (21 queries, 6 refused,
  121 s), Embabel 11 of 11 (20, 7, 101 s), Burr 10 of 11 (21, 8, 87 s). All three run the average first and put its value
  in, as the refusal says. Burr's miss is the median, and a near thing: the model found that Xolve can take each category's
  median in a query of its own (`ORDER BY price LIMIT 1 OFFSET n/2`), and ran out of queries at the third category. The task
  asks for one statement, and in one Xolve can't; an agent that runs out of queries is scored wrong, not as saying so.
* **The frameworks differ more in time than in answers.** Spring AI's tool loop needs one model call per query; Embabel and
  Burr take a step to run a query and another to give it as the answer, so more model calls for the same queries. Burr's
  times leave out Python's start (about a second a question).

**Not done:** more questions, and questions that need a join; the other models Ollama has; Embabel's planning across
goals (here it runs states in a loop, which is how it loops); Burr's persistence, to stop and resume a run; and
the agents as MCP clients of Xolve's server (§5zn) instead of calling it directly.

## 5zzh. Built: Parquet by Hardwood, for those who add it (`xolve-hardwood`)

[Hardwood](https://hardwood.dev) (Apache-2.0, 1.1.0) reads and writes Parquet without parquet-java or Hadoop. Nothing in
Xolve depends on the module. **Adding it to the class path is the switch:** `Query.parquet`, SQL's Parquet tables,
`Query.write` and Iceberg's writes (§5m) then go through Hardwood where it does the job, with no change to the code that
uses them, and through Xolve's own scan and parquet-java's writer where it doesn't.

| | |
|---|---|
| the module on the class path | Hardwood reads and writes what it can |
| and `-Dxolve.parquet=xolve` | it is there only for what names it, below |
| `-Dxolve.parquet=hardwood` | as the first, and a failure if the module isn't there |

```groovy
HardwoodFormat.query('/data/sales').filter('price > 20').aggregate(['region'], count())     // one query's files
query.write('/data/out', format: HardwoodFormat.INSTANCE, compression: 'zstd')              // one write
new XolveSql().table('sales', new HardwoodTable(path))                                       // one SQL table
```

* **How it is found:** the core has a `ParquetProvider` (a `ServiceLoader` entry), and `ParquetFormat`, which every
  Parquet table and write goes through, asks it first. A provider answers null for what it doesn't do, each time.
* **`HardwoodScan`** reads with Hardwood's column reader: the columns a query names, of the row groups a partition has,
  as Java arrays a batch at a time, each copied whole into the column's buffer (and the bitmap of what is there, which
  has Arrow's bit order). That is one copy more than Xolve's scan, which decodes pages into the buffers.
  * *Strings* come as ids into their column chunk's dictionary. Each distinct string is taken from Hardwood once a
    dictionary, gets its scan-wide code then (§5zm's codes, so a predicate is tested once a string and a GROUP BY looks
    up an array), and is written into Arrow's offsets and bytes without Arrow's checks a value.
  * *What the footers say* (the row groups a filter rules out, §5w; an INT key's range, for the fused aggregate's dense
    slots, §5d; how large a BIGINT gets) is Xolve's own reading of them, by a `ParquetScan` that is never asked for a
    batch. So a query is planned over Hardwood's scan as it is over Xolve's, and Hardwood is given the row groups left.
* **`HardwoodBatchWriter`** gives Hardwood's column writer each column of a batch as one array, its selected rows, and
  Hardwood cuts pages and row groups and encodes on its own threads. It takes a table format's field ids and required
  columns, rows by index (a table's partitions), and writes to an object store as a stream.
* **Left to Xolve's own:** to read, nested, DECIMAL and vector columns, INT columns of other widths, dates and times in
  files Spark wrote (it may have used its older calendar, which Xolve's scan knows of), files on object stores, tables
  read by field id (Iceberg's and Paimon's), and any scan while the table cache (§5zq) is on; to write, binary, BOOLEAN
  and vector columns and the `dictionary` option.
* **An Iceberg write has Hardwood for a writer's first 8 open files** (`IcebergWrites.PROVIDED`), and parquet-java past
  them: a Hardwood writer holds about 4 MB of buffers from the start (its row group's), where parquet-java's here
  holds 28 KB, and rows for hundreds of partitions have to fit. The usual append, of a day or a few, is all Hardwood's.

`HardwoodTest`: the same rows as Xolve's scan, whole and split by row groups; strings by their codes; row groups pruned;
files that Xolve's scan and parquet-java's own column readers read back the same, in four compressions; who reads and
writes under each setting, in SQL too. `:xolve-iceberg:testHardwood` runs Iceberg's write tests again with Hardwood
writing (S3, Google Cloud Storage and Azure among them), after `test`. `:xolve-hardwood:othersTests` runs the core's and
SQL's 272 tests with the module there: 262 pass, and the other 10 test Xolve's scan by its name or its profile's words
(one needs a native library the task hasn't), so it is run by hand.

`./gradlew :xolve-hardwood:hardwoodBench` (16M rows in 8 files, M4 Pro, CPU, Java 21, best of 5; times by the clock, and
Hardwood works on threads of its own, so the processor time of a run is beside them):

| reading (snappy files) | Xolve's scan | Hardwood | processor time |
|---|---|---|---|
| the scan alone, 4 numeric columns | 102 ms | **21 ms** | 190 against 159 ms |
| the scan alone, all 7 columns (two of strings) | 188 ms | **141 ms** | 522 against 355 ms |
| a filter and GROUP BY over numeric columns | 145 ms | **72 ms** | 342 against 302 ms |
| a count by a string's value | 286 ms | **207 ms** | 302 against 268 ms |
| GROUP BY a string | 339 ms | **258 ms** | 557 against 497 ms |
| 1% of the rows, by their ids (row groups pruned) | 6 ms | 4 ms | 13 against 13 ms |

| writing the 16M rows | parquet-java | Hardwood | processor time | files |
|---|---|---|---|---|
| one writer, snappy | 4,217 ms | **778 ms** | 4.8 against 1.7 s | 156 against 123 MB |
| one writer, zstd | 4,413 ms | **783 ms** | 5.0 against 1.9 s | 122 against 101 MB |
| eight writers, snappy | 748 ms | **228 ms** | 6.0 against 2.4 s | the same |
| eight writers, zstd | 775 ms | **254 ms** | 6.4 against 2.6 s | the same |

Uncompressed and zstd files read in much the same times. Hardwood is ahead in each case measured: writing takes a third
of the time or less for under half the processor time, into smaller files, and reading takes from a fifth of the time
(numbers alone) to three quarters (strings). This is one data set, on one machine.

**Not done:** Hardwood's own page indexes and filters, to skip pages within a row group; nested columns, which Hardwood
reads and Xolve's scan doesn't; DECIMAL and vectors; field ids on reading, so Iceberg's and Paimon's tables; object
stores on reading; the table cache. Hardwood's column reader and writer are marked experimental, and on Java 22 and
later it has a Vector API decoder this wasn't timed with. Its Flink format needs nothing here: a job names it in its
table's options, upstream of Xolve's `Calc` (§5b).

## 6. Orchestration (the Hamilton / Airflow question)

* **Across systems (Airflow).** Use Apache Airflow, or Apache DolphinScheduler (Java, ASF
  top-level project). Neither has to be JVM-native, since they launch jobs and never touch
  batches. But according to an Airflow PMC member, **Airflow 3.4 natively supports Dags and tasks
  written in Java (JVM)**, so the integration gets simpler:
  * a Xolve query can be an ordinary JVM task that calls `Query...execute()` in the worker's JVM,
    with no `spark-submit` or subprocess wrapper. Its result summary (row counts, the profile,
    where each kernel ran) goes into XCom, and the batches stay out of it;
  * Dags can be written in Groovy, the same language as Xolve's query DSL, so a pipeline and its
    queries can live in one code base;
  * the in-process DAG layer below can then sit inside one Airflow task, with Airflow scheduling
    the coarse-grained work across systems and Xolve fusing the fine-grained steps.

  Built: `xolve-airflow/` runs the demo query as a Groovy Dag with three tasks
  (generate the data, run the query, report). Under `airflow standalone` (3.4.0) it parsed and
  ran, with results identical to `runCpu`. What it showed:
  * **JVM flags are per coordinator, not per Dag.** Airflow starts every task's JVM itself, with
    the coordinator's `java_executable` and `jvm_args` from airflow.cfg. Xolve's
    `--enable-preview` and opens go there, and every Dag on that queue shares them, so a
    TornadoVM queue means a coordinator, and worker hosts, set up for it.
  * **Only XCom values pass between tasks.** Tasks get JSON values (strings, numbers, lists,
    maps), not handles, and each runs in its own JVM. Batches can't flow from task to task, so
    the fusion boundary is the task. An Airflow task should be a whole Xolve query (or a whole
    in-process DAG, below), not a single operator.
  * **Every task pays a cold JVM.** The query takes 0.8 s in a task against 55 ms warm. That's
    fine for daily batch work, but it is another reason to keep tasks coarse.
  * **Concurrent runs share external state.** Two runs writing the same data directory at once
    collide, so the Dag allows one active run, and the data is written to a temporary directory
    and renamed into place atomically.

* **Inside a process (Hamilton).** A Groovy dataflow layer is the gap worth filling, and is now a spike (§5zzf): each step
  is a closure or a method whose parameter names declare its inputs; steps pass `Query` plans, so adjacent steps are fused
  into one kernel, and Groovy 6's `groovy.concurrent` runs independent branches. Apache Burr covers agent and LLM state machines (§5zzg), Apache Wayang cross-platform
  placement (Xolve as a Wayang platform: §5g), and Apache Beam portable pipelines.

## 7. Roadmap

What's built is §2 and §5b–§5zzg; this is what comes next, by theme. Each item names the section it
builds on.

**Execution**
1. **GPU hash aggregation** for keys without a small known range (the fused aggregate, §5d, covers
   INT keys of up to 4096 values). jitSQL has one, and does exact GROUP BYs for Xolve SQL (§5zzd). Next there: its results as columns
   (it makes rows), tables that aren't plain Parquet through its `TableSource`, and the HAVING with the aggregate when there are many groups.
2. **Bigger units of GPU work:** per-backend batch sizes (1M rows suits the GPU and heavy CPU
   queries, §5t), several batches per `execute()`, and plan caching across queries (key: kernel
   source and capacity, with pooled batch buffers).
3. **Drivers per split:** whole pipelines in parallel, Velox-style, rather than parallel decoding
   under one pipeline (§5f).
4. **A Vector API CPU backend** for the generated kernels (jitNN's CPU backend is the model).
5. **Types:** string predicates and DATE columns are built (§5zm), and under the Spark rule BIGINT, DATE,
   NULL tests of any type and Spark's string dictionaries (§5zy, with what TPC-H still asks for). Next:
   * DECIMAL is built under the Spark rule (§5zz) and in Xolve SQL (§5zm). Next for it: division and `ROUND` under the
     Spark rule; a DECIMAL result column, where SQL gives the nearest DOUBLE; ORC's and Fluss's; and a fused aggregate (§5d) over 64-bit units;
   * string-filtered GROUP BYs fused with the aggregate (§5d), with the codes' answers on the device;
   * functions of two string columns, and string-to-string comparisons;
   * casts of strings to numbers, and of floating point and timestamps to strings (the others are built, §5zm);
   * TIMESTAMP, with a time zone and without, is built in Xolve's own queries (§5zm). Both, and the parts of dates, are built under
     the Spark rule (§5zzc). Next: ORC's and Fluss's with a time zone; pruning by `FLOOR(ts TO DAY) = ...`; and times through Xolve's own
     scan under Spark, whose larger batches would suit a device;
   * whole-number arithmetic and BIGINT columns are built in Xolve's own queries (§5zm). Next: the Spark rule's, and aggregates of DOUBLE fused into the kernel (§5d; filters and projections in double run on GPUs with fp64).
6. **Drift-aware placement** is built (§4): drift-sensitive functions stay off the GPU unless drift
   is allowed, except in a model's expressions. `EXPLAIN` gives where
   each kernel runs, and why (§5h). Still to do: a way to mark a model that arrives as SQL (a hint or a registered function, so
   the Beam demo needn't allow all drift).

7. **Joins beyond the broadcast hash join** (§5u): Flink's lookup joins and DataFusion's hash joins
   handed over (Spark's `BroadcastHashJoinExec` and Calcite's joins are done, §5e, §5h); for Spark,
   the streamed side's batches passed through when Xolve's scan produced them (they are copied
   today), and the condition besides the keys; building the table on the
   device, expanding one-to-many matches and looking up BIGINT and composite keys there, and
   partitioned hash joins for build sides too big to broadcast.
8. **Memory beyond the per-query budget** (§5x): counting the JVM heap and device memory, spilling
   (aggregation and join state to disk) and arbitration between concurrent queries, as Velox's
   memory pools and arbitration do.

**Data**
9. **Scanning on the device:** decoding pages on the GPU, or the Flink SPI's device-scan hook (§5b).
   On NVIDIA, cuDF through TornadoVM's cuDF tasks is a working route:
   [apache/paimon#11211](https://github.com/apache/paimon/pull/11211) reads, sorts and writes
   Parquet with cuDF around a TornadoVM kernel (Paimon's primary-key compaction: 3.78 s on an RTX
   4090 against 6.58 s for the fastest CPU setup), and the TornadoVM fixes it needed have been in
   since 8.2.0. TornadoVM 8.3.0 added a reader of its own that decodes pages on the device,
   without cuDF, on CUDA and HIP ([#1365](https://github.com/beehive-lab/TornadoVM/pull/1365)): flat INT32,
   INT64, FLOAT and DOUBLE columns, plain or dictionary, with the host decompressing. That is the nearest thing
   to what this item asks for, and worth trying first on an NVIDIA machine; it has no Metal or OpenCL
   version. Xolve's own decoder stays the portable path (Metal, OpenCL); cuDF would be an
   option for CUDA devices, tested on an NVIDIA machine (a Colab T4 with CUDA 13 also works, as for
   [groovy-tornadovm](https://groovy.apache.org/blog/groovy-tornadovm), though its two CPU cores
   make CPU timings meaningless). libcudf writes a zero DOUBLE minimum as `-0.0`, which row-group
   pruning (§5w) must keep treating as equal to `0.0`.
10. **Object stores:** measuring against a real store, fetching column chunks in parallel (§5p),
   and ORC over OpenDAL paths (§5q). Then **Apache Ozone** (2.2), Hadoop's object store, through
   its S3 gateway: path-style S3 with buckets under the `s3v` volume, which `xolve-opendal`'s S3
   provider should read already. The work is `S3Test` run against Ozone's own containers (OM, SCM,
   a datanode and the S3 gateway, heavier than SeaweedFS's one) and a note in §5p, for an all-ASF
   stack of Ozone, Iceberg and Xolve. Not `ofs://`: Ozone's Hadoop file system brings back the
   Hadoop client that Xolve's reads avoid (§5p).
11. **Iceberg, toward v4 column updates** (§5m), in this order:
    1. ~~reading columns by field id (schema evolution, and needed for column files)~~: built (§5m);
    2. ~~v3 deletion vectors~~: built, with v2 position deletes (§5m). The scan drops the rows, rather
       than kernels reading a mask, and v2's equality deletes are found as positions for it. A v4 column update folds
       earlier deletes, those included, into the file's deletion vector;
    3. reading v4 column files. A column file holds every row of its base file, in order, so
       stitching is substituting the column's buffer, with no copy where row groups line up and
       batches cut at both files' boundaries where they don't. Row-group pruning (§5w) must use
       the column file's statistics for an updated field, never the base file's, which are stale;
    4. writing column files: a score or embedding computed in the fused kernel, written as one
       column file per base file (every row, in base-file order, nulls at deleted positions, and
       `_last_updated_sequence_number` for row lineage), once Iceberg's writer API for them lands.
    Format v4 isn't adopted yet; until each step lands, Xolve refuses such tables with the reason.
12. **Apache Paimon tables** (§5zc reads append tables, merge-free primary-key splits and the
    read-optimized view): splits that need a merge on read (deletion vectors are built), then the
    device: cuDF reading and compacting, as item 9 has.
13. **Spark:** the partial aggregate is done inside Xolve's node, on the host in double (§5zg).
    Still to do:
    * the partial aggregate on the device where it has fp64 (an Intel GPU, then NVIDIA). On the
      Intel GPU the host partial aggregate already gives Spark's rows over GPU kernels (§5zg);
    * Xolve's scan partitioned as Spark's is (large files split by row group, files ordered and
      packed by size), so even a final DOUBLE sum is Spark alone's to the bit;
    * TornadoVM's `wrap` for Arrow inputs Xolve didn't allocate, in place of `DeviceColumn.copyOf`.
   * from Spark 4.3's small-data work (§5zp): a fixed cost per query in the offload decision, so small
     cached queries stay with Spark; the whole aggregate in Xolve when Spark plans a single task;
     strings in Spark's Arrow cache tested by code, if it keeps dictionaries. (Xolve's own table cache,
     for repeated queries, is built: §5zq.)
14. **Flink:** a columnar output from the accelerator operator, and CASE in the fork's IR (§5b).
15. **Gluten:** a Xolve batch type with columnar aggregate and shuffle operators, so plans stay
    columnar through Gluten (§5k).
16. **Beam:** real clusters, a `BoundedSource` split by row group, and expressions and aggregates
    pushed through Beam SQL's push-down interface (§5i).
17. **DataFusion:** real partitions once DataFusion Java supports them (§5n), DataFusion in Rust
    consuming the FFM stream directly, and the import direction with dictionary and nested types
    (§5l).
18. **Substrait,** which Velox also consumes, to make the plan format engine-neutral.
19. **Velox as a peer engine,** taking Xolve's batches through the Arrow C Data Interface (§5l), as
    DataFusion does (§5n).
20. **Apache Sedona and Wayang's spatial operators** (§5y has points against constant geometries,
   with JTS's answers, in the DSL, SQL, Wayang's `SpatialFilterOperator` and Sedona's `ST_`
   functions under Spark, and pruning Parquet row groups by bounding box): next, spatial joins (Wayang's
   `SpatialJoinOperator` and Sedona's: points against a broadcast set of polygons) and geometry
   columns (GeoParquet).

**Analytics and AI**
21. **Embeddings:** vector columns, similarity kernels and top-k are built, with a Spring AI
    `VectorStore` and a LangChain4j `EmbeddingStore` (§5z); jitLLM's `EmbeddingSession` computes
    embeddings inside the query (`Query.embed`, §5zo); Xolve SQL searches them with
    `COSINE_SIMILARITY` and `EMBED`, ORDER BY ... LIMIT as Xolve's top-k (§5zt); an IVF index, used
    in SQL by `COSINE_SIMILARITY_APPROXIMATE` (§5zu); Spark 4.3's own vector functions run in Xolve's
    kernels in Spark's arithmetic, bit for bit (§5zv), and its ORDER BY ... LIMIT gets only the rows
    that can be in the answer (§5zw); its nearest-by join scores each row once against every query,
    with no sort of the pairs (§5zx). Next: for that join, `LEFT OUTER`, larger query tables, other
    rankings and NVIDIA GPUs; `EMBED` of a column (`Query.embed` from SQL); for the index, a faster build (assignment in a
    kernel), indexes the vector stores keep up to date as documents come, product quantisation for
    memory, and a fixed cost per query below 10 ms. More jitNN operators: ONNX sessions,
    scoring models (float outputs), fit as a query step; `Tensor.of(FloatArray...)` upstream (§5c).
22. **Semantic filters and LLM functions** (§5za has the filter and classification steps, their
   budget, Spring AI's and LangChain4j's models behind them, and jitLLM in-process on the GPU; §5zr
   has the filter's probability column, parallel calls for the remote adapters, and `AI_FILTER` and
   `AI_CLASSIFY` in Xolve SQL). Next:
   * the same functions through the Spark rule: registered with Spark's parser by
     `XolveSparkExtensions`, nondeterministic, and offloaded by `SparkTranslator`; a plan Xolve
     refuses would fail with the reason, since Spark has no implementation to keep it;
   * one budget of model calls shared by every AI function in a query (today each has its own);
   * one classify step for the same `AI_CLASSIFY` in WHERE and SELECT (today each asks the model);
   * LLM functions that produce values, in order of how far their answers can be checked:
     extraction into typed columns (a number, a date, one of a list: parsed and validated, NULL
     when not), then summaries and free completion, whose text can't be checked and would be
     marked as generated in the plan.
23. **Superset:** a chart over a time column, now that the grains are there (§5s, §5zm), and joins.
24. **Apache Ossie (incubating)** (§5zzb passes Ossie's wide table suite and offers the metrics to agents through MCP, a
    spike): enough to follow the specification until it settles. Left of the required language:
    `TIME` values, window functions, and a few casts. The parts of a second in `EXTRACT` and `DATE_PART` are
    still being settled there ([what Xolve is waiting for](NOTES.md#waiting-on-other-projects)). The fraud
    demo's outputs (expected frauds, amount at risk) would make a model to show it with. Superset
    needs a design of its own: in Ossie a model isn't a SQL table. Ossie has no release yet, so each
    step follows a pinned commit; and Xolve's results on its suite are worth taking to the podling.
25. **Agents calling Xolve:** any MCP client can call Xolve's tables, plans and SQL now (§5zn), and one SQL task runs on
    Spring AI, Embabel and Apache Burr (incubating), scored against Xolve's own answers (§5zzg). Next: the MCP server's
    Streamable HTTP transport; the three frameworks calling Xolve as MCP clients, with jitLLM steps among their actions;
    harder questions (joins) and more models for the task; and an
    end-to-end agent loop beside Doris: embeddings computed by Xolve on the GPU and loaded into
    Doris's vector index, retrieval from Doris, exact analytics through Xolve's MCP tools, and the
    agent's traces logged back to Doris (built: §5zo). Next for it: Doris's hybrid search as a tool, and the
    questions as an evaluation set scored over repeated runs.

**Orchestration and platform**
26. **A Groovy dataflow** in process (the Hamilton question, §6): a spike (§5zzf). Next: caching steps between runs, reading a
    plan that two steps go on from once, and a dataflow as one Airflow or DolphinScheduler task.
27. **DolphinScheduler and Apache Hop.**
    * DolphinScheduler: a native Xolve task type (§5r).
    * Hop (§5zs, a spike: an `XolveQuery` source transform on Hop's local engine, about 15× Hop's
      own transforms warm). Next: a GUI dialog and a packaged plugin, tried in Hop GUI and `hop-run`;
      Hop's rows into the transform (mid-pipeline, not only a source); a Beam handler so Hop's Beam
      run configurations use `XolveRead`.
28. **Arrow Flight:** authentication and TLS, and `DoPut` (§5j).
29. **TornadoVM on JDK 22+** (`-jdk22plus`, FFM final) for the main build, dropping
    `--enable-preview` (the notebooks already use it, §5t).
30. **Native images** (§5zd has the AOT and kernel caches), with kernels generated when the
    image is built (from closures and a declared schema) instead of while a query runs, since an
    image can't define classes at run time. TornadoVM 8.x builds GPU programs into native images
    (its kernel compiler is plain Java), so such a binary could still run on the GPU. The data path
    (Arrow, parquet-java with Hadoop, TornadoVM's arrays, Groovy's runtime) already builds and runs
    in an image at the JVM's speed (§5zd); what's left is the kernels.

**Analytics, continued**
31. **More from Apache DataSketches** (§5ze has HLL distinct counts, KLL quantiles and Spark-readable
    HLL sketches, on the host). Next:
    * the Spark rule taking over Spark's sketch aggregates (`hll_sketch_agg`, `kll_sketch_agg`),
      whose registers Xolve's already match (its older `approx_count_distinct` is HLL++, a different
      algorithm, and stays refused); `APPROX_COUNT_DISTINCT` and `APPROX_PERCENTILE` in Xolve SQL;
    * merging partial sketches across partitions (§5i, §5n), the sketches' error bounds as columns,
      theta sketches (set operations) and frequent items;
    * a GPU HLL update (a hash and a register max) whose registers match DataSketches' bit for bit,
      checked as `SparkSketchTest` checks Spark's; then a three-way comparison of update throughput:
      datasketches-java on the host, datasketches-rust (whose binary format is to be checked against
      Java's) and the GPU kernel, with identical registers as the gate before any timing.
32. **Apache Pinot, the live direction** (§5zf has the batch hand-over): Pinot's broker gRPC API can
    return results in Arrow encoding, so Xolve could take fresh rows from Pinot as Arrow batches and
    run its fused queries over them (the fraud model over the last minutes of transactions). Which
    release first has the Arrow encoding is to be checked. Later, Pinot's multi-stage engine: it is
    built on Calcite but row-oriented, with an open proposal for Arrow blocks between stages, the
    natural hook for Xolve to run stages.

**Data, continued**
33. **Apache Fluss** (§5zi reads log tables as Fluss's own Arrow batches, a bounded snapshot).
    Next: the read stall with large writer batches, reproduced against a real cluster and taken
    upstream; projection for the Arrow batch scan, and `pollRecordBatch` on the public API (upstream
    asks); partitioned tables; then Fluss's union read in one query, the lake's snapshot through
    Xolve's Paimon reader (§5zc) and the fresh tail as Arrow batches from Fluss; continuous queries
    over the tail; primary-key tables (state in RocksDB, not Arrow) later.

**Platform, continued**
34. **Apache Kyuubi** (§5zh: Spark with Xolve behind it; Xolve as a Kyuubi JDBC engine beside Doris;
    a shared device among a shared engine's sessions). Next: jitLLM for the Data Agent engine's model,
    once jitLLM's OpenAI-compatible server returns tool calls (or through an adapter over its
    tool-calling API); the demos on a cluster; the device shared across JVMs too (executors on one
    host), and priorities rather than first come, first served.
35. **Apache Celeborn** (§5zj runs Spark's shuffle through Celeborn under Xolve, by configuration):
    why Xolve's partial aggregate loses its gain under Celeborn's shuffle writer (§5zj's open
    question); Spark 4.3's `BlockingShuffleManager` in Celeborn itself (upstream), so the demo's
    shim can go; then the real connection, Xolve's columnar shuffle (item 15) writing Arrow batches
    to Celeborn, as Gluten's and Auron's columnar shuffles do, which would remove §5f's row
    boundary at the shuffle.
36. **Apache Auron (incubating)** (Kuaishou's Blaze) is a Spark extension like Gluten and Comet,
    with DataFusion behind JNI and its own columnar shuffle: it fills the slot `XolveSparkExtensions`
    does, with one backend, so Xolve can't plug into it as it does into Gluten, and two rules would
    claim the same operators. Its place is as a baseline: Auron and Comet as columns beside "Spark
    alone" and "with Xolve" in the Spark tables (§5e, §5zg), to show where a fused JVM/GPU kernel
    beats a native CPU engine and where it doesn't.
37. **GINQ's SQL backend** (§5zk runs GEP-26's translated SQL on Xolve and Doris): Spark through
    Kyuubi as a third engine; and GINQ's mixed mode, when GEP-26 has it, with Xolve as the database
    side. (GINQ's `==` on a string column runs since §5zm.)
38. **Apache Kafka, read by Xolve** (§5zl reaches Kafka through Iceberg): a bounded read of a topic,
    as for Fluss (§5zi). It would list each partition's offsets when the query starts, read up to
    them, and convert Avro records to Arrow columns through Arrow Java's Avro adapter. Its value is
    the comparison it allows: the same query over the same rows from Kafka's Avro log and from
    Fluss's Arrow log. In Kafka every record is decoded row by row, on one thread per partition,
    before a kernel sees it; in Fluss no record is decoded at all. Avro container files as a storage
    format fit the same way, as a reader like ORC's (§5q), but without column pruning or statistics.
39. **Apache Ignite** (§5zza runs Xolve and jitNN on Ignite 2's nodes, a spike): a real cluster, where the
    nodes don't share cores, is the first thing to measure. Then the remaining types, keys as columns, and
    caches as Xolve SQL tables. For machine learning, jitNN has a `Collective` (`ai.beestream.jitnn.dist`,
    sums across devices in one process, or NVIDIA GPUs across processes): one over Ignite's messaging
    could let its own training loops run where the rows are, beyond k-means.
