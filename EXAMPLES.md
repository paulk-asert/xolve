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

# Xolve by example

A tour of what Xolve does, one runnable example per feature: a few lines of code, the command
that runs it, and what it printed. Every number here is from a real run, on an Apple M4 Pro
(Metal GPU, no fp64) in December 2026, and is reported in [DESIGN.md](DESIGN.md), which has the
details, the caveats and the failures. [PITCH.md](PITCH.md) says why an Apache project might
care; the [README](README.md) has every command. Wherever Xolve runs under another engine, its
answers are checked against that engine running alone.

1. [A query, fused](#1-a-query-fused)
2. [The same brick under many engines](#2-the-same-brick-under-many-engines)
3. [Analytics and AI in one query](#3-analytics-and-ai-in-one-query)
4. [Your data, where it lives](#4-your-data-where-it-lives)
5. [Your tools](#5-your-tools)
6. [Your schedules](#6-your-schedules)
7. [What's next](#7-whats-next)

## 1. A query, fused

### The Groovy DSL

```groovy
Query.parquet('build/sales')
     .filter('price > 20 && qty != null')
     .project(region: 'region',
              revenue: 'price * qty * (1 + tax)',
              discounted: 'qty >= 10 ? price * qty * 0.9 : price * qty',
              oddRatio: 'sqrt(price) / (qty - 5)')          // x / 0 is NULL, as in SQL
     .aggregate(['region'], sum('revenue'), avg('discounted'), count(), count('oddRatio'))
     .execute()
```

`./gradlew runCpu` (or `runGpu`). The filter, the projections and the GROUP BY become one generated
Groovy kernel (`@GpuKernel`), compiled at run time and run on the CPU or, through TornadoVM, the GPU.
The Parquet scan decodes pages straight into buffers Arrow and TornadoVM share.

* 4M rows: **55 ms** warm: 30 ms scan, 26 ms kernel.
* A selective filter skips the row groups and files whose Parquet statistics rule it out:
  `id < 100000` over 4M rows reads 1 of 12 row groups, 9 ms against 24 ms. NaN, signed zeros and
  NULLs are handled so that pruning never changes an answer.
  [§5w](DESIGN.md#5w-built-parquet-row-group-pruning)
* Placement by cost: this kernel is cheap (cost 36 a row), so it stays on the CPU. A heavy one
  (15 transcendental functions a row) runs in 2.9 ms on the GPU against 68–75 ms on all CPU cores.
* Exact: on random expressions with NULLs, zero divisors, nested CASE and three-valued logic, the
  Metal GPU matches the CPU **bit for bit** (306,103 rows over 200 expressions).

[DESIGN.md §2–§4, §5d, §5f](DESIGN.md#2-what-xolve-does-today-all-measured-on-an-apple-m4-pro)

### The same, with closures

With `xolve-groovy` on the compile classpath, the expressions can be written as Groovy closures:

```groovy
def min = 20
Query.parquet('build/sales')
     .filter { price > min && qty != null }            // min is a local: its value, not a column
     .project(region: 'region',
              revenue: { price * qty * (1 + tax) },
              discounted: { qty >= 10 ? price * qty * 0.9 : price * qty })
     .aggregate(['region'], sum('revenue'), avg('discounted'))
     .execute()
```

* The same query: an AST transform keeps each closure's source and Xolve parses it as it parses the
  string form, so the plan, the pruning and the kernel are identical (`ClosureExprTest`).
* In a `Query...` chain, an expression Xolve can't run is a compile error, with the reason at the
  column: `Not a Xolve expression: Unsupported call: qty.abs()`. Such chains compile under
  `@CompileStatic` too.
* `stream.filter { it > 2 }` and other `filter` calls are untouched. The string form stays the
  common language: SQL, Python over Flight and the other engines all speak it.
* The [CPU tour notebook](notebooks/xolve-tour.ipynb) writes its query this way; a notebook's
  variables are values, as Groovy reads them.

[DESIGN.md §5zb](DESIGN.md#5zb-built-expressions-as-groovy-closures-xolve-groovy)

### A dataflow of steps (a spike)

Steps that name, by their parameters, the steps they take, as in Apache Hamilton. A `Query` parameter goes on with the
plan, so the steps run as one fused query; a `List` or `Result` parameter gets its rows. Independent branches run at once:

```groovy
def flow = Dataflow.define {
    sales    { String dir -> Query.parquet(dir) }
    big      { Query sales -> sales.filter { price > 20 } }
    byRegion { Query big -> big.aggregate(['region'], sum('price', 'revenue')) }
    best     { List byRegion -> byRegion.max { it.revenue }.region }
}
assert flow.run(['best'], dir: 'data/sales').best in 0..7
```
[DESIGN.md §5zzf](DESIGN.md#5zzf-built-a-spike-a-groovy-dataflow-in-one-process-xolve-dataflow)

### Strings and dates

```groovy
Query.parquet('build/sales')
     .filter("category in ['books', 'toys'] && review == null && price > 20")
     .aggregate(['region'], sum('price'), count())
     .execute()

Query.parquet('orders.parquet')
     .filter("sold_on >= date('2026-02-01') && sold_on < date('2026-03-01')")   // a DATE column
     .aggregate(['sold_on'], sum('amount'))                                     // keys come back as LocalDate
     .execute()
```

* **Strings:** `==`, `!=`, `<` and the other comparisons, `in [...]`, `startsWith`, `endsWith`,
  `contains`, `like('g_r%')` and `== null`. SQL has the same: `=`, `IN`, `LIKE`, `IS NULL`.
* **How they run:** the host tests each predicate once per distinct string, using the scan's
  dictionary codes, and hands the answer to the kernel as a number. So it combines with the
  numeric parts in one kernel, on the CPU or the GPU, and row groups are pruned by string min and
  max.
* **Dates:** a DATE is a day count, an INT on the device. It comes out as a date. SQL's `CURRENT_DATE` is
  today in the JVM's time zone, or the one given to `XolveSql.timeZone(...)`.
* **Under Spark** too: `WHERE category IN ('books', 'garden') AND ...` before the polynomial aggregate
  gives Spark's rows; with Xolve as the scan, 176 ms against Spark alone's 261 ms on 10M rows.

[§5zm](DESIGN.md#5zm-built-string-predicates-and-date-columns)

Dates have parts and can be truncated, and strings can be matched whatever their case:

```groovy
Query.parquet(orders).filter('year(day) == 2026').project(month: "trunc(day, 'month')", amount: 'amount')
     .aggregate(['month'], sum('amount')).execute()                 // the first of each month, as a day count
new XolveSql().table('orders', orders).execute('''
    SELECT FLOOR(sold_on TO MONTH) AS m, COUNT(*) AS n FROM orders
    WHERE LOWER(category) = 'books' AND EXTRACT(ISODOW FROM sold_on) > 5 GROUP BY FLOOR(sold_on TO MONTH)''')
```

ISO weeks go with their own year: `GROUP BY EXTRACT(ISOYEAR FROM sold_on), EXTRACT(WEEK FROM sold_on)`.

Times too, to the microsecond:

```groovy
Query.parquet(events).filter("ts >= timestamp('2026-02-01 00:00:00') && hour(ts) < 12")
     .project(h: "trunc(ts, 'hour')").aggregate(['h'], count()).execute()
new XolveSql().table('events', events).execute('''
    SELECT XOLVE_DATE_TRUNC('hour', ts) AS h, COUNT(*) AS n, MAX(ts) AS latest FROM events
    WHERE ts > CURRENT_TIMESTAMP - INTERVAL '7' DAY GROUP BY XOLVE_DATE_TRUNC('hour', ts)''')
```

A timestamp with a time zone, which is what Spark writes, is a moment, and the session's zone says what its date and hour are:

```groovy
new XolveSql().timeZone('America/New_York').table('events', sparksFiles).execute('''
    SELECT FLOOR(ts TO DAY) AS d, COUNT(*) AS n FROM events
    WHERE ts >= TIMESTAMP '2026-03-01 00:00:00' AND EXTRACT(HOUR FROM ts) BETWEEN 9 AND 17 GROUP BY FLOOR(ts TO DAY)''')
```

Days with 23 hours or 25 come out right: the zone's clock changes are a list the kernel searches.

The date arithmetic is in the kernel, and gives what `java.time` gives for every day from year 1 to year 9999, on the CPU
and on a Metal GPU. [§5zm](DESIGN.md#5zm-built-string-predicates-and-date-columns)

### Joins, fused too

```groovy
Query.parquet('orders')
     .join(Query.parquet('customers'), on: [cust: 'cust_id'], columns: ['weight'])
     .filter('weight > 1')
     .project(region: 'region', v: 'amount * weight')
     .aggregate(['region'], sum('v'), count())
```

A broadcast hash join: the small side is built once into a table kernels can probe (an array for
dense keys, a hash table otherwise), and the probe becomes part of the same fused kernel, on the CPU
or the GPU, so the whole query is still one `FusedAggregate`. Inner, left, semi and anti joins;
string build columns are added on the host, and a condition on one (`"name.like('A%') || amount > 90"`, or the same in SQL) is worked out
once for each row of the small table, so it can go anywhere in a filter over both sides. Build keys may repeat (customers joined to their
orders): each probe row then comes out once per match, and the filters and aggregates after the
join still run as kernels. Keys may be BIGINTs, strings or several columns (`on: ['region',
'channel']`): they are mapped to the build side's dense ids on the host, and the rest of the join
runs in kernels as before. On Metal, the same answers as the CPU, exactly.
[§5u](DESIGN.md#5u-built-broadcast-hash-joins-fused-into-the-kernels)

Every query runs within a memory budget (`.memory('2g')`, default half the machine's memory): an
operator, or a join table, that would go past it stops the query with a message naming it, before
the machine runs out. [§5x](DESIGN.md#5x-built-memory-budgets-per-query)

### SQL, through Apache Calcite

```groovy
def sql = new XolveSql().table('sales', Path.of('build/sales'))
println sql.execute('''
    SELECT region, SUM(price * qty) / COUNT(*) AS avg_sale
    FROM sales WHERE tax > 0
    GROUP BY region HAVING COUNT(*) > 100
    ORDER BY avg_sale DESC LIMIT 3''').table()
```

`./gradlew :xolve-sql:sqlDemo`. Calcite parses, validates and plans; Xolve runs the plan, fused,
typed as Calcite types it. Equi-joins on integer and string keys, one column or several (inner,
LEFT, RIGHT, `IN`, `EXISTS`, one-to-many)
run as Xolve's fused broadcast hash joins: `FROM sales s JOIN regions r ON s.region = r.region ...
GROUP BY s.region` is a single fused kernel on the CPU or the GPU. What Xolve can't run exactly
(other joins, comparisons of two string columns, whole numbers that might not fit 64 bits) is **refused with the reason**, never
approximated. `cents * 0.01` is exact, and so is its sum, as is arithmetic on DECIMAL columns. `STDDEV` and `VARIANCE` are exact to about 12 digits, however far from zero the values are. Calcite's own row-at-a-time engine
runs every test query too, and the answers agree.
[§5h](DESIGN.md#5h-built-sql-through-apache-calcite-xolve-sql)

### Why a query runs where it does

Put `EXPLAIN` before a query (or call `sql.explain(query)`, or `explain()` on a `Query`) and it says, without running it, where each part
would run and why. This works from a JDBC, Flight SQL or MCP client too. A join that fuses, over 4M sales:

```sql
EXPLAIN SELECT s.region, SUM(s.price * r.weight) AS weighted, COUNT(*) AS n
FROM sales s JOIN regions r ON s.region = r.region
WHERE s.qty > 3 AND r.weight > 0.5 GROUP BY s.region
```

After Calcite's plan and Xolve's steps come the places (the longest lines are cut here):

```
Runs on tornado (its device has no fp64):
  FusedAggregate[filter ((qty > 3.0) AND match(regions on region)), by region: SUM((price * regions.weight[region])), ...]:
      on the CPU: it is cheap, at a cost of 8 a row: below 40 (-Dxolve.minGpuCost), moving the columns costs more than the device saves
    ParquetScan[4 file(s)]: on the JVM
  regions, built into a table first (here taken to have one row for each region):
    FilterProject[filter (weight > 0.5)]: on the CPU: it is cheap, at a cost of 1 a row ...
      ParquetScan[1 file(s)]: on the JVM
```

It is one kernel, the one drawn in the [README](README.md), and too cheap to be worth a trip to the GPU. This one doesn't fuse, because of a string:

```sql
EXPLAIN SELECT region, SUM(price * 1.1) AS marked_up FROM sales WHERE category = 'books' GROUP BY region
```

```
Runs on tornado (its device has no fp64):
  HashAggregate[by [region]: [a1]]: on the JVM, not fused into a kernel: the query tests category, a string, before it
    FilterProject[filter (#str0 == 1:int), compute [e0]]: on the CPU: it is cheap, at a cost of 2 a row ...
      StringPredicates[(category == 'books')]: on the JVM, as kernels read numbers: once for each distinct string where the file has a dictionary
        ParquetScan[4 file(s)]: on the JVM
```

Other reasons it gives: the kernel computes in DOUBLE and the device can't, it calls a function whose last digits may differ there, or a GROUP BY
has two keys, or one with too many values. The plan and the run ask the same code, so they agree.
[§5h](DESIGN.md#5h-built-sql-through-apache-calcite-xolve-sql)

### Spatial, as Wayang and Sedona answer it

<picture>
  <source srcset="docs/img/spatial-still.png" media="(prefers-color-scheme: light) and (prefers-reduced-motion: reduce)">
  <source srcset="docs/img/spatial-dark-still.png" media="(prefers-reduced-motion: reduce)">
  <source srcset="docs/img/spatial.gif" media="(prefers-color-scheme: light)">
  <img src="docs/img/spatial-dark.gif" width="800" alt="How a point gets its answer. A concave polygon with a hole is drawn on an x-y plane with its bounding box. Six row groups are vertical strips; the two outside the box are marked skipped. Twelve sample points in turn cast a ray to the right, the crossings with the shell and the hole are circled and counted, and the verdict appears: shell odd and hole even is inside, a point in the hole is outside, points exactly on an edge or a vertex touch. Then every other point in the read row groups takes its colour at once, and counters show 4 of 6 row groups read and the points inside, touching and outside.">
</picture>

*How a point gets its answer (illustrative data, JTS's rules): row groups whose x and y ranges miss
the shape's bounding box are skipped; each point counts the edges a ray to its right crosses, ring
by ring ([docs/img/spatial.js](docs/img/spatial.js)).*

```sql
SELECT id FROM places
WHERE ST_Contains(ST_GeomFromText('POLYGON ((0 0, 10 0, 10 10, 5 6, 0 10, 0 0), (2 2, 4 2, 4 4, 2 4, 2 2))'),
                  ST_Point(x, y))
```

Points held as two columns, tested against a constant geometry in a kernel. The DSL has the same
functions: `Spatial.within('x', 'y', wkt)`, `Spatial.dwithin(...)` and `Spatial.distanceSphere(...)`.
Every OGC predicate that Wayang's spatial operators and Sedona's `ST_` functions use gives JTS's
answer, the engine both of them compute with, including for points exactly on edges and vertices.
Under Wayang, a `SpatialFilterOperator` whose key is `XolveSpatial.point(columns, 'x', 'y')` is
placed on Xolve by Wayang's optimizer, and selects the same rows as Wayang's own Java (JTS) platform.
Under Spark, Apache Sedona's `ST_` functions on a point of columns and a constant geometry are
offloaded to Xolve, and give the same rows as Sedona alone.
[§5y](DESIGN.md#5y-built-spatial-predicates-the-subset-wayang-and-sedona-share)

## 2. The same brick under many engines

### Apache Spark

```properties
spark.sql.extensions=xolve.spark.XolveSparkExtensions
spark.xolve.backend=gpu
```

That's all Spark needs. A `ColumnarRule` offers each Project, Filter, partial aggregate and broadcast
join to Xolve, and Xolve takes the ones whose semantics it can match exactly: ANSI division, NaN
ordering, NULLs, Spark's own aggregate buffers. Here is one of `sparkDemo`'s queries, a FLOAT
polynomial summed per category, as Spark SQL:

```sql
SELECT category, SUM(score) AS total, COUNT(*) AS n
FROM (SELECT category,
             price * qty * 0.01 - tax * (price + 1) * (qty - tax) + ...   -- 12 terms in all
               AS score
      FROM sales WHERE qty * price > 100 OR qty IS NULL)
GROUP BY category
```

`./gradlew :xolve-spark:sparkDemo -Pargs="rows=10000000 runs=3 only=summed"` runs it with Spark alone,
then with Xolve, and compares the rows (abridged):

```text
=== aggregate: float polynomial summed per category (GPU)
  [as the scan]
    decision : offload to gpu: filter (((qty * price) > 100.0) OR (qty IS NULL)), compute [...] (cost/row 98)
                 ...and Xolve scans the 2 Parquet file(s) itself: no staging
               partial aggregate in Xolve: keys [0] [SUM_DOUBLE(1), COUNT()]
    results  : identical (5 rows)
  rows     : [books,-8.805052238578835E8,1845462]
             [games,-8.785099951066465E8,1847882]
             [garden,-8.80756675448843E8,1847792]
             [kitchen,-8.782365089017906E8,1845170]
             [music,-8.806743489911909E8,1848806]
  time     : Spark alone 296 ms; Xolve over Spark's scan 256 ms; Xolve as the scan 210 ms (best of 3)
```

The filter and the 12-term polynomial run as one kernel on the Metal GPU, and Spark's partial
aggregate runs inside Xolve's node, so only one row per category crosses back into Spark. The sums
are Spark's to the last bit. On its best runs this query takes 132 ms as the scan against Spark's
282 ms (2.1×), helped by a string key's groups coming straight from Parquet's dictionary ids.

When Xolve can't match Spark exactly, it says so and leaves the operator to Spark. This is the
double haversine query on a GPU, where SIN and ASIN can differ from `java.lang.Math` in the last bits
(the run on the Intel GPU, wrapped):

```text
=== double haversine, ANSI off: the GPU declines (its trig functions may drift)
    decision : keep Spark's operator: the expression uses ASIN, whose device result may differ from
               java.lang.Math in its last bits (spark.xolve.allowDrift=true accepts that;
               spark.xolve.backend=cpu is exact)
    results  : identical (10,000,000 rows)
```

All 12 of the demo's queries give rows identical to Spark alone's, on the Mac's Metal GPU and on an
Intel GPU (OpenCL, fp64). Spark's broadcast hash joins are handed over too (`XolveJoinExec`: inner,
outer, semi and anti, INT, BIGINT, string and composite keys, AQE on or off). For a lone
Project/Filter, Spark's whole-stage code generation is hard to beat, because turning Xolve's columns
back into Spark's rows costs as much as Xolve's work: the gains come where that boundary goes.
[§5e, §5f](DESIGN.md#5e-built-xolve-under-spark-sql-xolve-spark), [§5zg](DESIGN.md#5zg-built-sparks-partial-aggregate-inside-xolves-node)

#### Behind Apache Kyuubi

Kyuubi is a multi-tenant gateway: BI tools connect over JDBC, and Kyuubi starts and shares Spark
engines for them. Its Spark engine loads Xolve from configuration alone. `./gradlew :xolve-spark:kyuubiDemo`
starts a Kyuubi server on localhost and runs the same query over Kyuubi's JDBC, with
`SET spark.xolve.enabled=false` and then `true` in one session:

```text
=== aggregate: float polynomial summed per category (GPU)
  decision : offload to gpu: filter (((qty * price) > 100.0) OR (qty IS NULL)), compute [...] (cost/row 98)
             ...and Xolve scans the 2 Parquet file(s) itself: no staging
             partial aggregate in Xolve: keys [0] [SUM_DOUBLE(1), COUNT()]
  results  : identical (5 rows)
  time     : Spark alone 452 ms; with Xolve 266 ms (best of 3, over Kyuubi's JDBC)
```

#### Xolve and Apache Doris, behind one Kyuubi

Xolve's own SQL is a Kyuubi engine too, with no Spark at all: `xolve-kyuubi` adds a dialect for
Kyuubi's JDBC engine that reaches Xolve's Arrow Flight SQL service. A session picks its engine with a
few settings; Doris goes through Kyuubi's own dialect and the MySQL protocol:

```groovy
def props = new Properties()
props.setProperty('user', 'me')
['kyuubi.engine.type': 'JDBC', 'kyuubi.engine.jdbc.type': 'xolve',          // or 'doris'
 'kyuubi.engine.jdbc.driver.class': 'org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver',
 'kyuubi.engine.jdbc.connection.url': 'jdbc:arrow-flight-sql://localhost:32011',
 'kyuubi.engine.jdbc.connection.properties': 'useEncryption=false'].each { k, v -> props.setProperty("hiveconf:$k", v) }
DriverManager.getConnection('jdbc:kyuubi://localhost:10009/', props).createStatement().executeQuery('''
    SELECT region, COUNT(*) AS n, SUM(price) AS s, SUM(price * qty) AS r
    FROM sales WHERE qty IS NOT NULL GROUP BY region''')
```

`./gradlew :xolve-kyuubi:kyuubiJdbcDemo` runs one Kyuubi server in front of both engines. Xolve writes
1M sales rows to Parquet, its Flight SQL service serves the file, Doris (in Docker) stream-loads the
same file, and the query runs on each (abridged):

```text
=== Kyuubi's JDBC engine, kyuubi.engine.jdbc.type=xolve
  region        n         sum(price)    sum(price * qty)
       0    112499        11362557.61        119357568.13
       1    112499        11363045.11        119311551.25
     ...
  answer   : 8 regions, as expected (counts exact, FLOAT sums within 1e-5)
  time     : 45 ms through Kyuubi (best of 3)
Doris loaded 1,000,000 rows from the Parquet file in 0.6 s
=== Kyuubi's JDBC engine, kyuubi.engine.jdbc.type=doris
  region        n         sum(price)    sum(price * qty)
       0    112499        11362563.33        119357566.64
       1    112499        11363046.55        119311553.99
     ...
  answer   : 8 regions, as expected (counts exact, FLOAT sums within 1e-5)
  time     : 34 ms through Kyuubi (best of 3)
```

The counts agree exactly. The sums differ in their seventh digit: they are sums of FLOAT columns,
which each engine adds in its own order and width, and both are within float precision of the
exact sums. To make this work, Xolve's SQL learned `SELECT 1`, which Kyuubi's engine runs at
startup, as JDBC pools and BI tools do.

On a GPU machine, a shared engine's sessions share one device: at most `xolve.gpu.slots` batches run
on it at a time, and a batch that finds it busy runs on the CPU instead. Four sessions at once took
307 ms that way, against 868 ms waiting for a single slot (`./gradlew deviceShareDemo`).
[§5zh](DESIGN.md#5zh-built-apache-kyuubi-in-front-of-spark-with-xolve)

#### With Apache Celeborn as the shuffle

```properties
spark.shuffle.manager=org.apache.spark.shuffle.celeborn.SparkShuffleManager
spark.celeborn.master.endpoints=localhost:9097
```

Celeborn is a remote shuffle service: shuffle data goes to Celeborn workers rather than executors'
disks. `./gradlew :xolve-spark:celebornDemo` starts a Celeborn master and worker on localhost and runs
the aggregate queries with Spark's shuffle and then Celeborn's, each with Xolve off and on. The rows
are identical all four ways, with no change to Xolve (on Spark 4.3, Celeborn's shuffle manager needs
a one-class shim until Celeborn supports it). Under Celeborn, though, Xolve doesn't gain yet: an
open question, being measured.
[§5zj](DESIGN.md#5zj-built-apache-celeborn-as-sparks-shuffle-under-xolve)

### Apache Gluten

```properties
spark.plugins=org.apache.gluten.GlutenPlugin
```

Xolve as a Gluten 1.8 backend beside Velox and ClickHouse: a plain JVM `Backend`, with no Substrait
and no JNI. `./gradlew :xolve-gluten:glutenDemo -Pargs="rows=10000000 backend=gpu"`: the heavy query
runs as one `XolveScan[gpu]` node, 9,235,112 rows identical to Spark alone.
[§5k](DESIGN.md#5k-built-xolve-as-an-apache-gluten-backend-xolve-gluten)

### Apache Flink

`table.exec.accelerator.enabled=true` (on the gpu-offload fork's accelerator SPI): Flink offers
Xolve one Calc at a time. `./gradlew :xolve-flink:flinkDemo -Pargs="rows=2000000"`: a FLOAT polynomial
runs on Metal, identical to Flink alone, 1.85M rows with NULLs; DOUBLE work is declined on a GPU
without fp64, with the reason.
[§5b](DESIGN.md#5b-built-xolve-as-a-flink-accelerator-provider-xolve-flink)

### Apache Beam

```groovy
pipeline.apply(XolveRead.query('SELECT region, SUM(price * qty) AS revenue, AVG(price) AS p ' +
        'FROM sales WHERE price > 20 GROUP BY region').table('sales', '/data/sales'))
```

Each file is a work item, Xolve computes partial aggregates per file, and Beam merges them. The
same pipeline on three runners, 4M rows, GROUP BY with SUM, COUNT and AVG:

| runner | Beam SQL alone | `XolveRead` |
|---|---|---|
| Direct | 27,955 ms | **111 ms** |
| Flink 2.2 (embedded) | 17,233 ms | **593 ms** (492 ms of it is the job's fixed cost) |
| Spark 4.0 (`local[4]`) | 4,517 ms | **159 ms** |

[§5i](DESIGN.md#5i-built-xolve-under-apache-beam-xolve-beam)

### Apache Wayang

Wayang's cost-based optimizer places each operator on a platform; Xolve is one more platform and
fuses its stages. `./gradlew :xolve-wayang:wayangDemo`, one 4M-row file: **82 ms** with Xolve offered,
against 1,087 ms on Java alone, with the same groups. On 20,000 rows Wayang rightly keeps everything
on Java. [§5g](DESIGN.md#5g-built-xolve-as-an-apache-wayang-platform-xolve-wayang)

### Apache DataFusion (Java)

```groovy
def ctx = new SessionContext()
XolveTables.registerParquet(ctx, 'sales', dir)                        // Xolve scans, in partitions
XolveTables.register(ctx, 'revenue', { -> Query.parquet(dir).filter('price > 20 && qty != null')
        .project(region: 'region', revenue: 'price * qty * (1 + tax)')
        .aggregate(['region'], sum('revenue'), count()) } as Supplier<Query>)
ctx.sql("SELECT n.name, r.sum_revenue FROM revenue r " +
        "JOIN (VALUES (0, 'north'), (1, 'south')) AS n(region, name) ON r.region = n.region")
```

DataFusion plans the SQL and runs the joins and strings; Xolve runs whole fused queries as tables,
with DataFusion's filters pushed down. DataFusion is the faster CPU engine for plain scans (10 ms
against 22–29 ms); Xolve earns its place where it brings the GPU: on arithmetic-heavy work, 57 ms
against DataFusion alone's 104 ms. So a table with nothing for the GPU is DataFusion's own: it reads
the files, and runs the query as a view, and `XolveTables.decisions` says who runs each table and why.
[§5n](DESIGN.md#5n-built-apache-datafusion-java-as-a-peer-engine-xolve-datafusion)

## 3. Analytics and AI in one query

A small neural network (7 features, 12 `tanh` units, 109 weights) scores card transactions for
fraud. Compiled into Xolve's expressions, it fuses with the features and the GROUP BY into one
kernel; rendered as SQL, it runs in any engine.

```groovy
def model = FraudModel.load()                          // trained in 2 s: ./gradlew trainFraudModel
model.byRegionQuery('build/fraud').execute(Query.backend('gpu'))
// per region: transactions, amount, expected frauds (sum of scores), amount at risk (amount x score)
```

`./gradlew fraudDemo` and `./gradlew :xolve-flight:fraudPythonDemo`, 4M transactions, the same
answers every way:

| | time |
|---|---|
| **Xolve, one fused query, GPU, 1M-row batches** | **85 ms** |
| Python does it all (pyarrow, numpy, pandas) | 301 ms |
| Xolve, one fused query, CPU (default 64K-row batches; about 170–190 ms with 1M, measured in the GPU notebook) | 369 ms |
| Xolve exports the inputs over Flight, numpy scores | 378 ms |
| the model called per row in Java (a scoring UDF) | 1,636 ms |

The same model in other engines: Flink SQL with the model's Calc in Xolve, **2.4×** faster than
Flink alone (3,426 ms against 8,348 ms: Flink's own code evaluates `LN` 96 times a row, Xolve's
kernel 4); Beam with `XolveRead`, 17–120× faster than Beam SQL alone. And the analytics next to the
model show where it's wrong:

```
region    transactions   expected frauds   actual frauds   amount at risk
islands        498,475            11,618          16,811        1,530,051
```

The data gives that region extra risk and the model has no region feature: comparing a model's
expectations with outcomes, per segment, in the same query.
[§5o](DESIGN.md#5o-built-analytics-and-ai-in-one-query-fraud-scoring)

Xolve SQL can hand a GROUP BY that is exact (whole numbers, decimals, dates and strings) to another engine,
jitSQL, and do the rest of the query itself:

```groovy
def sql = new XolveSql().table('lineitem', path).aggregates(new JitsqlEngine())
sql.execute(q1).rows          // 24 ms, where Xolve alone takes 169: TPC-H's q1 at scale 1, on the CPU
sql.explain(q1)               // Runs: jitSQL (CPU) does the GROUP BY and what is under it
```

The rows are the same to the last bit. What jitSQL doesn't take, Xolve runs, and `explain` gives the reason.
[§5zzd](DESIGN.md#5zzd-built-exact-group-bys-by-jitsql-xolve-jitsql)

Models from libraries run inside queries too: jitNN's k-means predicts over the Arrow buffers
without copying, **157 ms** for 4M rows on Metal.
[§5c](DESIGN.md#5c-built-jitnn-models-inside-queries-xolve-jitnn)

<picture>
  <source srcset="docs/img/ai-funnel-still.png" media="(prefers-color-scheme: light) and (prefers-reduced-motion: reduce)">
  <source srcset="docs/img/ai-funnel-dark-still.png" media="(prefers-reduced-motion: reduce)">
  <source srcset="docs/img/ai-funnel.gif" media="(prefers-color-scheme: light)">
  <img src="docs/img/ai-funnel-dark.gif" width="800" alt="Retrieve, then judge. Three row groups of 20 rows stream into a fused kernel. A language filter drops rows into a filtered-out tray; the rest are scored against an 8-dimension query vector by cosine similarity and land, with score bars, in a scored area. The best 8 move to a top-8 heap. A jitLLM judge prefills the question once (one model call) and P(yes) gauges grow for all 8 at once against a 0.5 line; 0.97, 0.88 and 0.71 pass and become the answers: 3 of 60 rows, the model having seen 8.">
</picture>

*Retrieve, then judge (illustrative data): the fused kernel filters and scores every row, the top-k
keeps the best, and only those reach the model, which reads the question once and answers every
branch in one call ([docs/img/ai-funnel.js](docs/img/ai-funnel.js)).*

### Vector search, as a Spring AI VectorStore

```groovy
VectorStore store = XolveVectorStore.builder(embeddingModel, Path.of('build/store'))
        .metadata(category: 'string', year: 'int', rating: 'double', published: 'boolean')
        .build()
store.add(documents)
store.similaritySearch(SearchRequest.builder().query('rain storm ocean').topK(5)
        .filterExpression("category == 'science' && year >= 2010").build())
```

A Spring AI `VectorStore` whose similarity search is one Xolve kernel: the filter expression and
the cosine score, on the CPU or the GPU, over Parquet, then the best k. The same documents in Spring
AI's own `SimpleVectorStore` give the same results and scores, through deletes, replacements and
reopening the store. `XolveEmbeddingStore` does the same under LangChain4j's API, matching its
`InMemoryEmbeddingStore`, LangChain4j's filter semantics included. Underneath, `Vectors.cosine('emb', query)` and `.topK(10, 'score')` work in
any Xolve query. On Metal they run on the GPU.
[§5z](DESIGN.md#5z-built-vector-search-and-xolve-as-a-spring-ai-vectorstore-xolve-spring-ai)

In SQL, a vector column is `REAL ARRAY`, and `EMBED` embeds the question with a registered model:

```groovy
def sql = new XolveSql().table('reviews', path).model('qwen3', embedder)
sql.execute('''SELECT id, text, COSINE_SIMILARITY(embedding, EMBED('the item was damaged in delivery')) AS score
               FROM reviews WHERE stars <= 2 ORDER BY score DESC LIMIT 5''')
```

The filter and the score are one kernel, and `ORDER BY score DESC LIMIT 5` is Xolve's top-k.
`COSINE_DISTANCE`, `INNER_PRODUCT` and `L2_DISTANCE` work the same way, and the query vector can also
be `ARRAY[...]` or a parameter.
[§5zt](DESIGN.md#5zt-built-vector-search-in-xolve-sql)

For large tables, an IVF index clusters the table into lists, and an approximate search reads only
the lists nearest the query:

```groovy
VectorIndex.build(Path.of('reviews'), 'embedding', Path.of('reviews_ivf'), lists: 700)
sql.table('reviews_ivf', Path.of('reviews_ivf'))
sql.execute('''SELECT id, text, COSINE_SIMILARITY_APPROXIMATE(embedding, EMBED('leaking hose'), 8) AS score
               FROM reviews_ivf ORDER BY score DESC LIMIT 10''')
```

On 500,000 clustered vectors, probing 8 of 700 lists read 1.3% of the rows and found the exact top
10, 14× faster than scoring every row. Approximation is asked for by name. Anywhere an index can't
serve it, `_APPROXIMATE` is refused with the reason, rather than quietly computed exactly.
[§5zu](DESIGN.md#5zu-built-an-ivf-vector-index-vectorindex)

Under Spark, Spark 4.3's own vector functions over `ARRAY<FLOAT>` columns run in Xolve's kernels,
with nothing to change in the query:

```sql
SELECT id, title, vector_cosine_similarity(emb, array(0.12F, -0.40F, ...)) AS score
FROM docs WHERE category = 2 ORDER BY score DESC LIMIT 10
```

Xolve computes them the way Spark does: in double, eight elements to a step, rounded to float. The
scores are Spark's bit for bit, on the CPU and on GPUs with fp64. A row Xolve's kernel can't take
(an array of another length, a NULL element) is handed back to Spark, so Spark's error comes
exactly where Spark would raise it. On a GPU without fp64, the similarities stay with Spark unless
`spark.xolve.allowDrift=true` lets them run in float. On 100,000 vectors of 384 dimensions it runs
no faster than Spark's own loop. The gain is that the rest of the Project or Filter isn't kept
from Xolve because a similarity is in it.
[§5zv](DESIGN.md#5zv-built-sparks-vector-functions-under-the-spark-rule)

For the `ORDER BY ... LIMIT`, Xolve passes on only the rows that can still be among the best ten, and
Spark orders those, so the answer is Spark's. It works for any numeric, date or timestamp sort key,
selected or not. On 20M rows ordered by `price * qty`, 208 rows reached Spark rather than 20 million,
and the query ran about three times faster than on Spark alone.
[§5zw](DESIGN.md#5zw-built-sparks-order-by--limit-k-over-xolve)

For many questions at once, Spark 4.3 has a nearest-by join, and Xolve takes that too:

```sql
SELECT q.id, d.id, d.title
FROM questions q JOIN docs d EXACT NEAREST 10 BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)
```

Spark pairs every question with every document and sorts the pairs. Xolve reads each document once,
scores it against every question and keeps each one's best ten, with Spark's scores bit for bit. For 100
questions and 100,000 documents of 384 dimensions it took 0.6 s, against 41 s for Spark's join and 9.5 s
for the fastest equivalent we could write by hand. The questions must be the side Spark broadcasts:
under 10 MB by default, and best kept in a table of their own.
[§5zx](DESIGN.md#5zx-built-spark-43s-nearest-by-join)

To see what Xolve would take of a Spark workload, and why it leaves the rest, read its `[xolve]` log lines.
`sparkTpch` does that for the 22 TPC-H queries and counts the reasons:

```
./gradlew :xolve-spark:sparkTpch -Pargs="dir=/path/for/data sf=1 types=decimal"
```

[§5zy](DESIGN.md#5zy-built-tpc-h-under-the-spark-rule-and-the-types-it-asked-for)

DECIMAL sums are where it helps an ordinary query most. With the default settings TPC-H's q1 ran four times
faster than on Spark alone, with the same digits and nothing to change in the query:

```sql
SELECT l_returnflag, l_linestatus, sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price, avg(l_quantity) AS avg_qty
FROM lineitem WHERE l_shipdate <= DATE '1998-09-02' GROUP BY l_returnflag, l_linestatus
```

A plain `SELECT k, sum(amount) FROM t GROUP BY k` is taken too.

[§5zz](DESIGN.md#5zz-built-decimal-under-the-spark-rule)

### Semantic filters: a model's yes/no per row, after the cheap work

```groovy
Query.parquet('reviews').filter('stars <= 3')
     .semanticFilter(column: 'text', model: new SpringAiSemanticModel(chatModel),
                     'Is this review complaining about delivery or shipping?')
```

The fused filter runs first. The model sees only the rows it keeps, in batches, each distinct text
once, within a budget of calls. With a local `qwen3:8b` through Spring AI's Ollama `ChatModel`, it
agreed with the hand labels on all 10 reviews the star filter kept. A LangChain4j `DecisionModel`
(local `tev1`, calibrated probabilities against the threshold) agreed on all 10 too, in 6 s. And
in-process: `JitLlmJudge` runs Mistral 7B through jitLLM on the same GPU as the query. It scores
the whole batch at once, reading P(yes) from the next-token logits, with no service: 4.8 s for the
query, 10 of 10 at threshold 0.4. With no GPU, jinfer does it in this JVM too, behind LangChain4j: all 10, and
1.1 s for 12 reviews with a 2B decision model (`./gradlew :xolve-langchain4j:jinferDemo`, JDK 25).

Classification is the same step's other half: a label per row from a fixed list, with its
probability, which later steps can filter on.

```groovy
Query.parquet('reviews').filter('stars <= 3')
     .semanticClassify(column: 'text', output: 'topic', confidence: 'p', model: judge,
                       labels: [delivery: 'getting the order: late, lost, or not arrived',
                                taste   : 'the flavour',
                                price   : 'the cost, or value for money',
                                quality : 'the product itself: damaged, faulty, or not as described'],
                       'What is this review mainly about?')
     .filter('p >= 0.6')
     .aggregate(['topic'], count())
```

`labels:` is a list, or a map from each label to what it means, for the prompt; the column holds the
label, and one the model didn't give is NULL, never guessed. On 12 hand-labelled reviews, Qwen3 8B
in-process through jitLLM, scoring the first answer token, agreed on all 12 with descriptions (9
without), in 5.5 s, with a probability per label that marks the unsure ones; `qwen3:8b` through
Spring AI's chat model agreed on 12 either way, thinking first, in 22 to 56 s.
[§5za](DESIGN.md#5za-built-semantic-filters-a-models-yesno-per-row)

The same steps in SQL, with the models registered on the session:

```groovy
def sql = new XolveSql().table('reviews', path).model('qwen', new SpringAiSemanticModel(chatModel))
sql.execute('''SELECT id, text FROM reviews
               WHERE stars <= 3 AND AI_FILTER(text, 'Is this review complaining about delivery or shipping?')''')
sql.execute('''SELECT AI_CLASSIFY(text, ARRAY['delivery', 'taste', 'price', 'quality']) AS topic, COUNT(*) AS n
               FROM reviews GROUP BY AI_CLASSIFY(text, ARRAY['delivery', 'taste', 'price', 'quality'])''')
```

The WHERE clause's ordinary conditions still run first, fused, and the model sees only what they
keep. `AI_FILTER` under OR or NOT is refused with the reason, since the cheap conditions couldn't
limit it there. `sql.ai(parallel: 4, maxCalls: 50)` sets the steps' options: a remote chat model takes
several batches at once, within an exact budget of calls. With `qwen3:8b` through Spring AI, the SQL
filter agreed with the hand labels on all 10 reviews too
(`gradle :xolve-spring-ai:sqlAiDemo -Pargs="model=qwen3:8b"`). An agent can write the same SQL
through the MCP server, whose instructions describe the functions when models are registered.
[§5zr](DESIGN.md#5zr-built-ai_filter-and-ai_classify-in-sql-with-parallel-model-calls)

### Approximate aggregates, with Apache DataSketches

```groovy
Query.parquet('events')
     .aggregate(['region'], approxCountDistinct('user'), approxQuantile('amount', 0.99, 'p99'), hllSketch('user'))
```

Asked for by name, never swapped in for an exact aggregate: HLL distinct counts (about 1.6% error),
KLL quantiles (about 1.65% rank error), and the HLL sketch itself. Over the same Parquet, Xolve's
sketches have exactly the registers of Spark's `hll_sketch_agg` (INT, BIGINT and string columns),
and Spark's `hll_sketch_estimate` reads them.
[§5ze](DESIGN.md#5ze-built-approximate-aggregates-with-apache-datasketches)

### Apache Pinot serving Xolve's fraud scores

```groovy
PinotFraudJob.hourly(model, transactions)      // score, then per region and hour: sums and sketches
     .write('fraud_hourly.parquet')            // KLL and CPC sketches as BYTES, which Pinot merges
```

Xolve scores 1M transactions with the fraud model and writes 192 hourly rows with sketches in 1.65 s;
Pinot ingests them and answers any range of hours and regions in milliseconds (13 ms over every
hour, 7 ms over the night), merging the sketches at query time: p99 fraud scores, median amounts,
distinct transactions. Pinot's answers match Xolve's own, and a Superset dashboard over Pinot gets
its charts in under 100 ms:

![Superset over Pinot: expected frauds by region, the p99 fraud score by hour, the amount at risk, and a table by region](docs/img/pinot-superset-dashboard.png)

[§5zf](DESIGN.md#5zf-built-apache-pinot-as-the-serving-layer-xolve-pinot)

## 4. Your data, where it lives

### Apache Iceberg

```groovy
def sales = XolveIceberg.load('/data/warehouse/sales')
sales.query('region == 2 || region == 5').aggregate(['region'], sum('price'), count()).execute()
new XolveSql().table('sales', sales.sqlTable())        // SQL; WHERE prunes files
```

Iceberg plans and prunes the files; Xolve scans them. `./gradlew :xolve-iceberg:icebergDemo`, 4M
rows in 16 data files: **64 ms** against 1,025 ms for Iceberg's generic reader; `region IN (2, 5)`
reads 4 of 16 files, **16 ms**. Time travel too. Columns are found by field id, so a table reads as
Iceberg reads it after columns are renamed, dropped, added or widened. Deleted rows are left
out, by position (deletion vectors, and v2's position delete files) or by value (the equality deletes of Flink's upserts). [§5m](DESIGN.md#5m-built-apache-iceberg-tables-xolve-iceberg)

Tables can come from a catalog too, Apache Polaris or any with Iceberg's REST API. Each query asks it for the table, and each
table's files are read with the short-lived keys the catalog gives for that table alone (on S3, Google Cloud Storage
or Azure), renewed as they run out:

```groovy
def lake = IcebergCatalog.polaris('http://localhost:8181/api/catalog', 'lake', 'client-id:client-secret')
new XolveSql().catalog('lake', lake).use('lake', 'shop')
        .execute('SELECT region, COUNT(*) AS n FROM sales GROUP BY region')
```

And a query's rows go back as a new snapshot, partitioned as the table is, in files with the table's field ids and
statistics, committed once:

```groovy
lake.create('shop.daily', Query.parquet('events').filter('amount > 50').project(region: 'region', amount: 'amount'),
            partitionBy: ['region'])        // or Iceberg's transforms of a column: 'day(ts)', 'bucket(16, id)'
```
[§5m](DESIGN.md#5m-built-apache-iceberg-tables-xolve-iceberg)

### Apache Kafka, through Iceberg

```properties
# Kafka Connect, with Apache Iceberg's own sink: the topic's records become an Iceberg table
connector.class=org.apache.iceberg.connect.IcebergSinkConnector
topics=sales
iceberg.tables=demo.sales
iceberg.tables.auto-create-enabled=true
iceberg.tables.default-partition-by=region
iceberg.control.commit.interval-ms=5000
```

Xolve doesn't read Kafka. In the usual setup, Iceberg's Kafka Connect sink commits a topic to an
Iceberg table, and Xolve queries the latest snapshot, as it does any Iceberg table.
`./gradlew :xolve-kafka:kafkaIcebergDemo` produces sales rows as Avro records to Kafka
(apache/kafka-native in Docker), in two waves of 1M. Kafka Connect runs Iceberg's sink, and after
each wave Xolve queries the table:

```
wave 2: 1,000,000 Avro records produced to Kafka topic sales (4 partitions) in 8.1 s
Iceberg's sink has committed them, 17.2 s after the first record: 2,000,000 rows in 72 data files, 5 snapshot(s) so far
Xolve over the latest snapshot (108 ms, best of 3): scan .../warehouse/demo/sales (72 of 72 data file(s), pruned by ...)
region          n         revenue
     0     203814    236116557.64
     1     203263    235390851.50
     ...
     7     203947    236471051.52
the same as the rows produced (revenue within 1e-5)
region 3 alone: scan .../warehouse/demo/sales (9 of 72 data file(s), pruned by ((ref(name="region") == 3 ...: n 203640, the same
```

* The answers match the rows as they were produced, and the region partitioning prunes files.
* Every commit adds files, one per Kafka partition and region it saw. Querying more often and
  committing more often means more, smaller files to read. Iceberg's compaction (rewriting data
  files) is the usual remedy.
* The Avro records reach Kafka Connect through a small converter with the schema agreed up front,
  which keeps the pipeline Apache-only. Usually a schema registry's converter does this.

[§5zl](DESIGN.md#5zl-built-apache-kafka-through-iceberg)

### Apache Paimon

```groovy
def sales = XolvePaimon.load(catalog, 'shop', 'sales')
sales.query('region == 2 || region == 5').aggregate(['region'], sum('price'), count()).execute()
new XolveSql().table('sales', sales.sqlTable())        // SQL; WHERE prunes files
XolvePaimon.load(catalog, 'shop', 'orders$ro')          // a primary-key table's compacted files
```

Paimon plans and prunes the splits; Xolve scans their files. `./gradlew :xolve-paimon:paimonDemo`,
4M rows in 16 data files: **59 ms** against 374 ms for Paimon's own reader; `region IN (2, 5)` reads
4 of 16 files, **21 ms**. Append tables, and primary-key tables once fully compacted, with deletion
vectors or through their read-optimized view, with columns found by field id as for Iceberg; a split
that needs a merge on read is refused with the reason. [§5zc](DESIGN.md#5zc-built-apache-paimon-tables-xolve-paimon)

### Apache Fluss

```groovy
def sales = new XolveFluss(connection, TablePath.of('shop', 'sales'))
sales.query().filter('price > 20 && qty != null').aggregate(['region'], count(), sum('price')).execute()
```

A log table's records stay Arrow from Fluss's tablet server to Xolve's kernels: Fluss's log
scanner hands over its Arrow record batches, and Xolve reads a bounded snapshot (each bucket up to
its latest offset when the query starts). How fast depends on the writer's batches: with batches
of thousands of rows, a GROUP BY over 1M rows took about half the time of a JVM loop over Fluss's
row scanner; with Fluss's default writer against an in-process cluster (about 9 rows a batch),
the loop was faster. Primary-key tables are refused with the reason.
[§5zi](DESIGN.md#5zi-built-apache-fluss-log-tables-xolve-fluss)

### Apache Ignite

```groovy
def sales = new XolveIgnite(ignite, 'sales', 'Sale')          // a cache of binary objects
sales.aggregate('price > 20', ['region'], [['COUNT_STAR', null, 'n'], ['SUM', 'price', 'total']])

def whiskies = new XolveIgnite(ignite, 'whiskies', 'Whisky')
new IgniteKMeans(whiskies, features, 5).fit(startingCentres).centres       // jitNN on each node
```

Optional, and only when you call it: add `xolve-ignite`, and use `XolveIgnite` on a cache. Xolve never
picks Ignite by itself, Ignite's own SQL doesn't go through Xolve, and `XolveSql` can't name a cache yet.
Every node that holds the cache needs the same jars, and the JVM flags in `xolve-ignite/build.gradle`.

A spike. Ignite 2 sends the work to the nodes that hold the rows; Xolve runs a GROUP BY over each
node's partitions, and only the groups come back to be merged. k-means works the same way, with jitNN
doing each iteration's sums on the CPU or the GPU, in the place of the machine learning library Ignite
moved out of its core. `./gradlew :xolve-ignite:igniteDemo` and `:xolve-jitnn:igniteWhiskyDemo` start
three nodes on this machine: a GROUP BY over 3M rows took **157 ms** against 314 ms for Ignite's SQL. [§5zza](DESIGN.md#5zza-built-a-spike-apache-ignite-2-with-xolve-and-jitnn-on-its-nodes-xolve-ignite)

### Apache ORC

```groovy
OrcFormat.query('/data/sales-orc').filter('id < 5000').execute()     // ORC skips 4 of 5 row groups
new XolveSql().table('sales', new OrcTable(Path.of('/data/sales-orc')))
```

ORC files through ORC's own Java library, under the same queries as Parquet: fused kernels,
partitions by stripe, SQL tables, and ORC's statistics used to skip stripes and row groups. A file
full of NaN, ±0.0 and NULLs gives the same rows with and without that skipping, over 16 filters.
[§5q](DESIGN.md#5q-built-apache-orc-through-orcs-java-library-xolve-orc)

### Object stores, through Apache OpenDAL

```groovy
FileSystems.newFileSystem(URI.create('s3://sales/'), [endpoint: 'http://127.0.0.1:9000', region: 'us-east-1'])
Query.parquet(XolvePaths.of('s3://sales/2026/')).filter('price > 20').execute()
```

OpenDAL as Java NIO file systems (S3, GCS, Azure), so a bucket works wherever Xolve takes a `Path`,
with no Hadoop. Reads are ranged and footers cached: over the S3 protocol, 2 columns of 2 files took
2 requests and 175 KB of 393 KB.
[§5p](DESIGN.md#5p-built-apache-opendal-for-object-stores-xolve-opendal)

### Keeping hot tables in memory

```groovy
TableCache.enable('2g')       // or -Dxolve.cache=2g, or cache=2g on the MCP and Flight SQL servers
```

* **What it does:** repeated queries over the same files (an agent's, a dashboard's) skip reading
  and decoding Parquet. Decoded column chunks are kept, keyed by each file's path, size and modified
  time, and evicted least recently used first.
* **What it gains** (`./gradlew cacheBench`, 4M rows, warm against no cache): a fused GROUP BY
  50 → 29 ms, a filter and projection 76 → 39 ms, a string-filtered GROUP BY 166 → 120 ms. Answers
  are the same, and pruning still prunes.

[§5zq](DESIGN.md#5zq-built-a-table-cache-for-repeated-queries)

### Writing results

```groovy
query.write('out/revenue.parquet')                                  // one file
query.write('out/revenue', rowsPerFile: 1_000_000)                  // part files, writers side by side
query.write(XolvePaths.of('s3://reports/revenue'), compression: 'zstd')
query.write('out/revenue', format: OrcFormat.INSTANCE)              // ORC (local files)
```

A query's batches go straight to Parquet or ORC, selected rows only, without being collected. A
local file appears only when complete (written under a temporary name, then renamed); a directory
is written by one writer per core over contiguous row groups, and reads back in the query's order.
The 4M-row sales data set: 1.1 s with one writer, **313 ms** as four files written side by side.
[§5v](DESIGN.md#5v-built-writing-query-results-parquet-and-orc)

## 5. Your tools

### Python, through Arrow Flight

```python
from xolve_flight import Xolve
x = Xolve("grpc://localhost:8815")
df = x.query("SELECT region, SUM(price * qty) AS revenue FROM sales GROUP BY region").to_pandas()
```

`./gradlew :xolve-flight:pythonDemo`: a 3.6M-row result into Python in **77 ms** (47M rows/s). An
Apache Hamilton dataflow runs its SQL-shaped nodes in Xolve and the rest in pandas.
[§5j](DESIGN.md#5j-built-python-through-arrow-flight-xolve-flight)

### Metrics by name, from an Apache Ossie model

```groovy
def ossie = new XolveOssie(OssieModel.load(Path.of('retail_model.ossie.yaml')))
        .table('retail.orders', orders).table('retail.customers', customers)
ossie.query(dimensions: ['customers.region'], metrics: ['orders.total_revenue'], filters: ['orders.amount > 100'])
ossie.query(dimensions: ['customers.region'], metrics: ['orders.total_revenue', 'returns.total_returns'])    // two datasets
```

A spike. The model says what `total_revenue` means and how orders relate to customers; the question names them, with
no SQL. Xolve answers it, with one query for each dataset that has metrics, or declines with Ossie's error code and the reason: a customers table
with a repeated key is declined, as its orders would count twice. Dates and timestamps are in: by the hour with
`DATE_TRUNC('hour', ordered_at)`, or how stale the data is with `DATEDIFF(minute, MAX(ordered_at), CURRENT_TIMESTAMP)`. On Ossie's own compliance suite
(`./gradlew :xolve-ossie:test`), 58 of the 61 cases pass, and 3 are declined for such keys.

For an agent, give the MCP server below the model too, and it gets `list_metrics` and `query_metrics`:

```
claude mcp add xolve -- $PWD/xolve-mcp/build/install/xolve-mcp/bin/xolve-mcp sales=$PWD/build/sales model=$PWD/xolve-ossie/examples/sales.ossie.yaml
```

<picture>
  <source srcset="docs/img/metrics-still.png" media="(prefers-color-scheme: light) and (prefers-reduced-motion: reduce)">
  <source srcset="docs/img/metrics-dark-still.png" media="(prefers-reduced-motion: reduce)">
  <source srcset="docs/img/metrics.gif" media="(prefers-color-scheme: light)">
  <img src="docs/img/metrics-dark.gif" width="800" alt="The same question asked two ways, looped: which three regions had the most revenue from books? Two lanes, each an agent (qwen3:8b), what it sends, Xolve over the sales (28 dots in 7 categories, 4 of them books), and an answer. In the first lane the agent writes its own SQL, SELECT region, SUM(price * qty) AS revenue FROM sales GROUP BY region, with no WHERE: Xolve counts all 28 dots, and the answer for region 3 is $477.6M, exact for what was sent, but every category and with tax left in. In the second the agent looks in the model, where net_revenue, also called revenue, sales or turnover, is SUM(price * qty * (1 - tax)), and asks for that metric where category = 'books': Xolve counts only the 4 books, and the answer is $63.4M, exact for what was asked, books with revenue as defined.">
</picture>

*Asked for revenue from books, a local qwen3:8b with SQL alone left out the books filter. With the model it asked for
`sales.net_revenue`, and gave the figure pyarrow does. One run of a small model (`:xolve-agent:metricAgentDemo`), which can
get a question wrong with metrics too; 28 dots stand for 4M sales ([docs/img/metrics.js](docs/img/metrics.js)).*
[§5zzb](DESIGN.md#5zzb-built-a-spike-apache-ossie-metrics-answered-by-xolve-xolve-ossie)

### An MCP server, for agents

```
./gradlew :xolve-mcp:installDist
claude mcp add xolve -- $PWD/xolve-mcp/build/install/xolve-mcp/bin/xolve-mcp sales=$PWD/build/sales
```

Any MCP client (Claude Code, Claude Desktop, an agent framework) can launch Xolve this way and
use three read-only tools: `list_tables`, `explain` and `query` (and two more with an Ossie model, above). The answers are exact, or a
refusal that says why, which the agent can read and act on. `./gradlew :xolve-mcp:mcpDemo` shows
what an agent sees:

```
> list_tables
  sales (4,000,000 rows, 4 file(s)): id INTEGER NOT NULL, region INTEGER NOT NULL, price REAL NOT NULL, qty REAL, tax REAL NOT NULL, category VARCHAR NOT NULL, review VARCHAR

> query [sql:SELECT region, COUNT(*) AS orders, SUM(price * qty) AS revenue FROM sales WHERE category IN ('books', 'toys') AND review IS NULL AND price > 20 GROUP BY region ORDER BY revenue DESC LIMIT 3]
  region | orders |        revenue
  -------+--------+---------------
       5 | 129531 | 135,253,237.97
       4 | 129153 | 135,011,841.15
       3 | 129149 | 134,922,606.22
  1092.6 ms on cpu

> query [sql:SELECT category, COUNT(*) AS n FROM sales WHERE INITCAP(category) = 'Books' GROUP BY category]   (a tool error)
  Xolve can't run this: INITCAP (OTHER_FUNCTION) has no Xolve kernel equivalent
```

* **Bounded results.** Rows are capped (`limit`, at most the server's `maxRows`), and the
  server says when it held rows back.
* **Structured content.** Results come as structured content too: columns, rows, row count, time,
  backend and Xolve's plan.
* **Timing.** The first query of a fresh JVM is the slow one (1.1 s here; the next took 273 ms).

[§5zn](DESIGN.md#5zn-built-xolve-as-an-mcp-server-for-agents-xolve-mcp)

### An agent loop beside Apache Doris

<picture>
  <source srcset="docs/img/agent-loop-still.png" media="(prefers-color-scheme: light) and (prefers-reduced-motion: reduce)">
  <source srcset="docs/img/agent-loop-dark-still.png" media="(prefers-reduced-motion: reduce)">
  <source srcset="docs/img/agent-loop.gif" media="(prefers-color-scheme: light)">
  <img src="docs/img/agent-loop-dark.gif" width="800" alt="An agent loop beside Apache Doris, looped. Sixteen reviews fly from Xolve's reviews.parquet, embedded with Query.embed, into Doris's HNSW index. The question appears: is there a region where complaints about garden products stand out? The agent (qwen3:8b through jitLLM) searches Doris: the question's point lights its five nearest reviews, which fly back. It asks Xolve through the MCP server with INITCAP(category) = 'Garden', and Xolve refuses with the reason: INITCAP has no Xolve kernel equivalent. The agent rewrites the query, and Xolve's counts per region grow: 23 in region 3, then 7, 7, 6, 4, 4, 3 and 2. The answer types in: region 3, 23 garden complaints, the most, next 7, from SQL; reviews mention leaking hoses. Every model turn and tool call drops a square into the trace, which goes to Doris, and Doris totals it: 4 model turns, 1 search, 2 queries, 1 refused.">
</picture>

*Each system doing what it's for: Xolve embeds and computes exactly, Doris indexes and serves, a local model reasons and calls tools. The counts and the question are a real run's (§5zo); the refused query is added to show the loop, with the reason Xolve gives ([docs/img/agent-loop.js](docs/img/agent-loop.js)).*

```groovy
def embedder = new JitLlmEmbedder(Path.of('Qwen3-Embedding-0.6B-Q8_0.gguf'))      // jitLLM, on the GPU
def docs = Query.parquet('reviews.parquet').embed('embedding', 'text', embedder).execute().rows
// stream-loaded into Doris: INDEX idx_embedding (embedding) USING ANN PROPERTIES ("index_type" = "hnsw", "metric_type" = "inner_product", ...)
```

`./gradlew :xolve-agent:agentDemo -Pargs="chat=<qwen3:8b GGUF> embed=<Qwen3-Embedding GGUF>"` runs the
whole loop on one laptop:
* **Embedding:** Xolve embeds 1,500 customer reviews where it scans them, and Doris indexes the
  vectors (HNSW).
* **The agent:** a local model (qwen3:8b through jitLLM, with tool calls) answers questions using
  Doris's vector search and Xolve's MCP tools for exact numbers.
* **The trace:** every turn goes back to Doris, which reports on the agent's work at the end.

```
=== Is there a region where complaints about garden products stand out? Back it up with numbers from the reviews table.
> query {"sql":"SELECT region, COUNT(*) AS complaint_count FROM reviews WHERE category = 'garden' AND stars <= 2 GROUP BY region ORDER BY complaint_count DESC LIMIT 1"}  (74 ms)
    region | complaint_count
    -------+----------------
         3 |              23
> search_reviews {"query":"garden product issues","category":"garden","k":8}  (188 ms)
    "The garden hose split and leaked after a week" (garden, 5 of the nearest 50, regions 3 5, 1.4 stars on average, similarity 0.57)
    "Seeds took longer to germinate than promised" (garden, 25 of the nearest 50, regions 0 2 4 5 6 7, 2.5 stars on average, similarity 0.52)
    ...
--- answer (7.7 s, 1001 tokens in, 57 out)
Region 3 has 23 complaints about garden products, which is the highest among all regions. Reviews mention issues like
"The garden hose split and leaked after a week" ...

=== the agent's own trace, analysed in Doris
kind   tool            calls errors   avg ms tokens in tokens out
model                      5      0     7765      4332        262
tool   query               2      0      790
tool   search_reviews      2      0      208
```

* **Every number comes from SQL.** The 23 matches pyarrow's count over the same file (the next
  highest region has 7). The agent is told never to count search results, after an earlier run
  showed why.
* **Schema up front.** The tables' schema goes in the prompt: without it, the 8B model once
  invented a `products` table. Doris's report on the trace showed the failed queries.

[§5zo](DESIGN.md#5zo-built-an-agent-loop-beside-apache-doris-xolve-agent)

### One SQL task, three agent frameworks

The same questions, prompt, model and Xolve, on Spring AI, Embabel and Apache Burr. Xolve is the agent's SQL tool: it
runs a query exactly, or refuses it and says why, so the agent can write it another way. On Spring AI it is a tool:

```groovy
@Tool(name = 'run_sql', description = 'Runs one SQL statement in Xolve and gives its first rows, or says why Xolve refused it')
String runSql(String sql) { bench.tool(answer, sql, limit) }
...
client.prompt().system(SqlAgentBench.PROMPT).user(question).tools(new SqlTool(bench, answer, 8)).call().content()
```

On Embabel, typed states, where only Xolve can make an answer:

```groovy
static record Drafting(Ask ask) implements Stage {
    @Action(clearBlackboard = true)
    Checking draft(Ai ai) { new Checking(ask, ai.withLlm(options).createObject(SqlAgentBench.stepPrompt(ask.question, ask.answer), Step)) }
}
static record Checking(Ask ask, Step step) implements Stage {
    @Action(clearBlackboard = true)
    Stage check() { ... }    // Xolve runs the step: back to Drafting with its reason, or Done with SQL it accepted
}
```

On Burr, in Python, a state machine whose `check` asks Xolve over Arrow Flight:

```python
ApplicationBuilder().with_actions(draft=draft, check=check, done=done) \
    .with_transitions(("draft", "check"), ("check", "draft", expr("next == 'draft'")), ("check", "done", default))
```

```
./gradlew :xolve-agents:springAiAgent -Pargs="runs=3"
  q1 right in 2 queries (1 refused), 4331 ms: SELECT region, COUNT(*) AS "count" FROM sales GROUP BY region
  q5 right in 2 queries (1 refused), 4566 ms: SELECT region, SUM(CASE WHEN category = 'toys' THEN 1 ELSE 0 END) * 1.0 / COUNT(*) AS fraction ...
  q8 right in 1 queries (1 refused), 3679 ms: Xolve does not support the `PERCENTILE_CONT` aggregate function for calculating medians.
Spring AI, qwen3:8b, run 1: 10 of 11 right, 14 queries run, 5 refused, 40 s
```

With qwen3:8b, Spring AI and Embabel get 10 of 11 on every run and Burr 9; with qwen3.6:27b-coding, 11, 11 and 10.

Burr's UI shows each question's run step by step, with the state after each step: here the model's first query is
refused (`count` is a reserved word), it sends the same query again and gets the reminder instead, and then quotes the
name, which Xolve runs.

![Burr's UI for the question "How many orders are there in each region?": the steps draft, check, draft, check and so on to done, the draft, check and done graph, and the state after the last check, whose trail has the refused query, the reminder for the repeat, and the quoted one that ran](docs/img/burr-sql-agent.png)

[DESIGN.md §5zzg](DESIGN.md#5zzg-built-one-sql-task-for-agents-on-spring-ai-embabel-and-apache-burr-xolve-agents)

### Arrow Flight SQL and Apache Superset

```python
import adbc_driver_flightsql.dbapi as flight_sql                   # Apache Arrow ADBC
with flight_sql.connect("grpc://localhost:32010") as conn, conn.cursor() as cur:
    cur.execute("SELECT region, COUNT(*) AS n FROM tx GROUP BY region")
    table = cur.fetch_arrow_table()
```

Xolve speaks Arrow Flight SQL, the protocol SQL tools use, and a small SQLAlchemy dialect over ADBC
(`xolve://host:32010`) connects Apache Superset. Each Superset chart is one Xolve plan, and matches
Xolve run directly within 1e-7:

![The Superset dashboard over Xolve](docs/img/superset-fraud-dashboard.png)

[§5s](DESIGN.md#5s-built-arrow-flight-sql-and-an-apache-superset-dashboard-over-xolve)

### GINQ, Groovy's query language

**Over a Xolve result.** GINQ queries any collection, so it can shape what Xolve hands back. Xolve
does the heavy part (4M rows from the Parquet files, filtered and grouped in one fused pass, down to 8 rows),
and GINQ joins those rows with an in-memory table, filters, orders and keeps the top three
(`./gradlew :xolve-groovy:ginqDemo`):

```groovy
def totals = Query.parquet('build/sales')
                  .filter('price > 20 && qty != null')
                  .project(region: 'region', revenue: 'price * qty')
                  .aggregate(['region'], sum('revenue'), count())
                  .execute().rows                      // 8 rows

GQ {
    from t in totals
    join r in REGIONS on r.id == t.region              // [[id: 0, name: 'North', manager: 'Ana'], ...]
    where t.count > 100_000
    orderby t.sum_revenue in desc
    limit 3
    select r.name, r.manager, Math.round(t.sum_revenue) as revenue, t.count as orders
}
```
```
+-----------+---------+-----------+--------+
| name      | manager | revenue   | orders |
+-----------+---------+-----------+--------+
| West      | Di      | 472851211 | 407023 |
| Mountains | Hal     | 472676068 | 408048 |
| Coast     | Fi      | 472477009 | 407132 |
+-----------+---------+-----------+--------+
```

None of GINQ's work is pushed down to Xolve here: GINQ runs over the 8 rows, in memory.

**As SQL, run by Xolve (Groovy 7, a preview).** GEP-26 gives GINQ a SQL backend: Groovy translates
the query to SQL as it compiles (a construct it can't translate is a compile error), the captured
variables become parameters, and a database runs it. `xolve-ginq` runs the same GINQ queries on
Xolve, over its Flight SQL service, and on Apache Doris, built against Groovy from
[apache/groovy#2658](https://github.com/apache/groovy/pull/2658):

```groovy
def db = Sql.newInstance('jdbc:arrow-flight-sql://localhost:32012/?useEncryption=false')
float minPrice = 150
GQL(provider: 'native-sql', dataSource: db) {         // for Doris: provider: 'jooq-sql', dialect: 'MYSQL'
    from s in 'sales'
    where s.price > minPrice && s.qty != null
    groupby s.category into g
    orderby g.category
    select g.category, g.count() as orders, g.sum(s -> s.price * s.qty) as revenue
}
```
```
Xolve (198 ms) ran: SELECT s.category AS category, COUNT(*) AS orders, COALESCE(SUM(s.price * s.qty), 0) AS revenue
    FROM sales s WHERE s.price > ? AND s.qty IS NOT NULL GROUP BY s.category ORDER BY s.category ASC NULLS LAST
    with [150.0]
category  orders  revenue
   books  130647  240479309.81
   games  131084  241680153.30
   ...
    toys  131381  242551845.52
Doris (46 ms) ran: select s.category as category, count(*) as orders, coalesce(sum((s.price * s.qty)), 0) as revenue
    from sales as s where (s.price > ? and s.qty is not null) group by s.category
    order by case when s.category is not null then 0 else 1 end, s.category asc
    with [150.0]
the same answer from both
```

* Each engine gets SQL in its own dialect: ANSI SQL (`FETCH FIRST ? ROWS ONLY`) for Xolve's
  Calcite, and MySQL's (`LIMIT ?`, `<=>`) from jOOQ for Doris.
* The demo also runs a GROUP BY with HAVING, and a top five with ORDER BY and LIMIT. Xolve and Doris
  give the same answers to all three.
* A fourth query filters on a string (`s.category == 'garden'`). Xolve used to refuse it; since
  string predicates (§5zm) it runs in 121 ms, with the same answer as Doris.
* Doris is faster on these: it has the 4M rows loaded in its own storage, while Xolve reads the
  Parquet files for every query.

`./gradlew :xolve-ginq:ginqSqlDemo` runs it, with Doris in Docker. Add `-Pargs="doris=false"` for
Xolve alone. The module is only part of the build when Groovy 7's `groovy-ginq-sql` snapshot is in
`~/.m2`, from building the PR's branch with `./gradlew publishToMavenLocal`.

[§5zk](DESIGN.md#5zk-built-ginq-over-xolve-results-and-ginqs-sql-backend-over-xolve)

### The Groovy shell, with charts inline

Groovy 6's `groovysh` can add Xolve's jars to a running session, and its `/img` command draws a chart
in the terminal. Here the fraud model scores 4M transactions, XChart comes from Maven Central with
`/grab`, and the frauds the model expects are drawn against the labels:

![A groovysh session: Xolve's jars added, the fraud model and the labels summed by region, and an XChart bar chart drawn in the terminal. Expected and actual frauds agree in every region but the islands](docs/img/groovysh-xchart.png)

Seven regions agree to within 2%. The islands don't: 11,618 frauds expected, 16,811 labelled. That is
the blind spot planted in the data, because the model isn't given the region.

To run it, from the top of the repo with Groovy 6.0.2 on Java 25:

```bash
./gradlew :xolve-sql:notebookLib       # Xolve and its jars, in build/notebook-lib
JAVA_OPTS='--add-opens=java.base/java.nio=ALL-UNNAMED --enable-native-access=ALL-UNNAMED --sun-misc-unsafe-memory-access=allow' groovysh
```

Or let `/grab` fetch Xolve from your local Maven repository, in place of `/classloader`. Run
`./gradlew publishToMavenLocal` first, then:

```groovy
/grab io.github.beehive-lab:tornado-api:8.3.1-jdk22plus
/grab io.github.paulk-asert:xolve-groovy:0.1.0-SNAPSHOT
```

The first line is TornadoVM's array types for Java 22 and later, which the CPU backend uses too. `/grab`
keeps its own copy of a snapshot, so after publishing again, delete `~/.groovy/grapes/io.github.paulk-asert/xolve*`.

The GPU notebook below writes the transactions if they aren't there. So does this, after the `tx = ...` line:

```groovy
TransactionData.write(java.nio.file.Path.of(tx), 1_000_000, 4)
```

`/img` needs a terminal that can show pictures (this is WezTerm); in others, `/img --gui $img` opens
a window.
[§5t](DESIGN.md#5t-built-xolve-in-jupyter-notebooks-groovy-jupyter)

### Jupyter notebooks, in Groovy

[`notebooks/xolve-tour.ipynb`](notebooks/xolve-tour.ipynb) runs Xolve in Jupyter on the
[groovy-jupyter](https://github.com/paulk-asert/groovy-jupyter) kernel (Groovy 6, JDK 25): a DSL
query, SQL through Calcite (and a query Xolve refuses, with the reason), and the fraud model with the
analytics around it. A query's rows (a `List` of `Map`s) show as a table, and the notebook draws the
model's expected frauds against the labels:

```groovy
model.byRegionQuery(tx).execute(cpu).rows     // rendered as an HTML table by the kernel
```

[`notebooks/xolve-tour-gpu.ipynb`](notebooks/xolve-tour-gpu.ipynb) runs the fraud query on the GPU
from the same kernel, with TornadoVM's runtime and Metal driver as jars (no TornadoVM install):
4M transactions in **60 ms on the Apple M4 Pro's GPU against 187 ms on all CPU cores** (both with
1M-row batches), the same counts, sums within 1.8e-6. Its chart shows why the batch size matters on
both backends: 350 and 101 ms with Xolve's default of 64K-row batches.

![The GPU notebook: the device, CPU and GPU timings, the same answers, the plan on TornadoVM](docs/img/xolve-notebook-gpu.png)

Both are saved with their outputs, so GitHub shows them ([the CPU tour as a picture](docs/img/xolve-notebook-cpu.png)).
To run them: `./gradlew :xolve-sql:notebookLibGpu` (Xolve's jars and TornadoVM's, which the first
cell adds to the session), then open them with the Groovy kernel.
[§5t](DESIGN.md#5t-built-xolve-in-jupyter-notebooks-groovy-jupyter)

### Native code, through the Arrow C Data Interface

```groovy
CData.exportQuery(query, backend, streamAddress)      // an ArrowArrayStream for any native engine
```

Written with Java's FFM API alone: no JNI and no native library of Xolve's own. 4M rows to a plain C
consumer, zero-copy, in **59 ms**, checked against Arrow Java's own importer and the C program.
[§5l](DESIGN.md#5l-built-the-arrow-c-data-interface-through-ffm-xolvecdatacdata)

## 6. Your schedules

### Apache Airflow

The demo as an Airflow 3.4 Dag through Airflow's Java SDK, declared in Groovy: `generate_sales`,
`revenue_by_region`, `report`, each task a JVM, results passed through XCom.
[xolve-airflow/README.md](xolve-airflow/README.md), [§6](DESIGN.md#6-orchestration-the-hamilton--airflow-question)

### Apache DolphinScheduler

The fraud workflow as three Shell tasks (generate, score, report), defined and run through
DolphinScheduler's REST API, passing paths on as output parameters. A run, and the `score` task's
log: Xolve's plan (the fused aggregate over the Parquet scan), the time, and the `${setValue(...)}`
lines DolphinScheduler hands to the next task:

![A DolphinScheduler run of the fraud workflow, all three tasks green, and the score task's log with Xolve's plan](docs/img/dolphinscheduler-workflow.png)

`./gradlew :xolve-dolphinscheduler:dolphinDemo` (a standalone server in Docker).
[§5r](DESIGN.md#5r-built-apache-dolphinscheduler-runs-xolve-workflows-xolve-dolphinscheduler)

## 7. What's next

The dashed item in the [overview diagram](docs/img/xolve-overview.svg), and the rest of [DESIGN.md §7](DESIGN.md#7-roadmap):

* **Velox as a peer engine** through the Arrow C Data Interface.
* **Agents:** Spring AI, Embabel and Apache Burr (incubating) calling Xolve as MCP clients, with jitLLM steps among their
  actions, and harder questions (joins) and more models for the SQL task.
* **The Groovy dataflow,** from a spike: caching steps between runs, and a dataflow as one Airflow or DolphinScheduler task.
