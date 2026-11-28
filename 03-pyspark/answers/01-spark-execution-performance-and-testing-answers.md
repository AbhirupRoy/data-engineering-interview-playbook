# Spark Execution, Performance, and Testing — Detailed Answers

<a id="q-spark-arch-001"></a>

## Q-SPARK-ARCH-001 — Explain a Spark Job from Action to Tasks

[Back to question](../questions/01-spark-execution-performance-and-testing.md#q-spark-arch-001)

### Execution flow

Transformations such as `select`, `filter`, and many joins build a logical plan; they do not necessarily execute immediately. An action such as `count`, `collect`, or a write triggers execution.

At a high level:

1. The driver constructs the query plan and submits work.
2. Spark analyzes and optimizes the logical plan, then selects a physical plan.
3. The scheduler creates a DAG of stages. Wide dependencies, such as shuffles, commonly introduce stage boundaries.
4. A stage is divided into tasks, generally one task per input partition for that stage.
5. The task scheduler launches tasks on executors.
6. Executors process partitions, may spill data, exchange shuffle blocks, and report metrics/status.
7. The driver coordinates completion and handles failures/retries according to Spark's execution model.

A **job** is triggered by an action. A **stage** is a set of tasks separated by shuffle or other execution boundaries. A **task** is a unit of work operating on a partition. A **partition** is a logical chunk of distributed data, not a machine or executor.

### Diagnosing

Use the Spark UI and SQL tab to inspect the physical plan, stage duration, task duration distribution, shuffle read/write, spill, GC time, input size, and executor utilization. A single straggler may indicate skew, but also inspect executor loss, I/O, garbage collection, and uneven input files.

### Evaluation

A strong candidate distinguishes logical transformations from physical execution and uses actual plan/UI evidence rather than guessing from source code.

<a id="q-spark-perf-001"></a>

## Q-SPARK-PERF-001 — Diagnose a Slow Join and Data Skew

[Back to question](../questions/01-spark-execution-performance-and-testing.md#q-spark-perf-001)

### First diagnose, then tune

Compare task input sizes and durations. If a small number of tasks process vastly more records or shuffle bytes and run much longer, skew is plausible. If all tasks are slow, investigate total data volume, I/O, insufficient resources, serialization, or an inefficient plan.

Inspect:

- `explain("formatted")` output and Spark SQL plan.
- Join type and join keys.
- Input and shuffle bytes, records, spill, and task duration distribution.
- Broadcast size and executor memory pressure.
- Skewed key frequencies and partition distribution.

### Inspect AQE and shuffle settings before changing them

~~~python
for key in [
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.shuffle.partitions",
    "spark.sql.autoBroadcastJoinThreshold",
]:
    print(key, spark.conf.get(key, "<not set>"))
~~~

These values are version-, distribution-, and session-dependent. Inspect the effective configuration rather than relying on remembered defaults. AQE can adapt parts of the physical plan using runtime statistics, but it cannot make every skew pattern cheap; for example, a single extremely large logical group may still dominate an aggregation or window. If changing settings, change one relevant variable at a time and compare the executed plan and stage metrics.

### Join strategies

- **Broadcast hash join:** sends the smaller relation to executors so the large side can be joined without shuffling both sides. “Small” means safe to broadcast in memory, not merely a small compressed file.
- **Sort-merge join:** commonly used for large relations; both sides are partitioned and sorted by join keys, which incurs shuffle/sort costs but scales.
- **AQE:** with runtime statistics, can coalesce shuffle partitions, change some join strategies, and handle skewed shuffle partitions when enabled and applicable.
- **Salting:** can distribute a hot key across multiple buckets, but requires careful treatment of the other side and can multiply rows if implemented incorrectly.
- **Pre-aggregation/filtering:** reduce data before the join when semantics permit.

Do not broadcast blindly. A relation that expands significantly after decoding can exhaust executor memory. Also consider concurrent broadcasts and cluster-wide memory.


### Worked skew example: salt only the hot keys

First confirm the hot key from key-frequency analysis and task-level shuffle metrics. Prefer Spark AQE skew handling when it is effective for the physical join. Manual salting is a specialized fallback, not a default step.

For a hot-key join, the large fact side can assign each row a deterministic salt, while the matching dimension rows for only the hot keys are expanded across the same salt range. Non-hot keys use salt zero on both sides.

~~~python
from pyspark.sql import functions as F

salt_count = 16
hot_keys = ["CUSTOMER-42"]  # illustrative; keep this bounded if used in a driver-side expression

fact_salted = fact.withColumn(
    "_salt",
    F.when(
        F.col("customer_id").isin(hot_keys),
        F.pmod(F.xxhash64("transaction_id"), F.lit(salt_count)),
    ).otherwise(F.lit(0)),
)

salt_values = F.array(*[F.lit(i) for i in range(salt_count)])
dimension_salted = dimension.withColumn(
    "_salt_values",
    F.when(
        F.col("customer_id").isin(hot_keys),
        salt_values,
    ).otherwise(F.array(F.lit(0))),
).withColumn("_salt", F.explode("_salt_values")).drop("_salt_values")

joined = fact_salted.join(
    dimension_salted,
    on=["customer_id", "_salt"],
    how="inner",
).drop("_salt")
~~~

This example assumes transaction_id is stable and sufficiently distributed for the hot key. If it is not unique, hashing a stable row identifier (or a deterministic composite key) is preferable. The hot-key list must be small enough for the expression; for many hot keys, derive and join a skew-key table instead. Replication multiplies the hot dimension rows by salt_count, so choose the count based on measured skew and available parallelism. Validate row counts and join multiplicity against an unsalted reference on a representative fixture. Never salt just one side: that loses matches. For outer joins, null keys, or non-unique dimension keys, explicitly test preservation and multiplicity semantics.

### Executor heartbeat timeout: diagnose before increasing the timeout

An executor heartbeat timeout means the driver did not receive expected heartbeat signals within the configured interval. It is a symptom, not a diagnosis. Increasing the timeout may hide the symptom while making failure detection slower.

Investigate:
- **Long garbage collection or memory pressure:** executor logs, GC time, heap usage, memory overhead, and container OOM events.
- **Overloaded executor:** active tasks, CPU saturation, thread starvation, large shuffle blocks, and skewed partitions.
- **Network instability:** driver/executor connectivity, DNS, packet loss, and shuffle/network errors.
- **Long-running or blocked work:** determine whether a task is still progressing or the executor process is unresponsive.
- **Cluster-manager or node loss:** container exit reason, node health, preemption, and resource allocation events.

Correlate Spark UI timelines with executor logs and cluster-manager events. Fix the underlying skew, memory, Python worker, or network issue where evidence points. Change heartbeat/network timeout settings only when legitimate pause behavior justifies it, and understand the slower failure-detection trade-off.

**Evaluation:** A strong candidate asks what the executor was doing immediately before the timeout and uses logs/metrics to identify the cause. "Increase spark.network.timeout" as the first response is a red flag.

### Evaluation

A strong candidate does not jump straight to “increase executors.” They form a diagnosis from task-level evidence, estimate the relation size in memory, and explain correctness implications of skew workarounds.

<a id="q-spark-perf-002"></a>

## Q-SPARK-PERF-002 — Partition Sizing and Small Files

[Back to question](../questions/01-spark-execution-performance-and-testing.md#q-spark-perf-002)

### Why small files hurt

Many tiny files increase object listing and open overhead, task scheduling overhead, file/metadata counts, and query planning cost. They can reduce scan efficiency and create operational overhead for compaction.

### repartition versus coalesce

- `repartition(n)` redistributes data and generally causes a shuffle. It can increase or decrease partition count and can rebalance data.
- `coalesce(n)` typically reduces partition count with less data movement, but may create uneven partitions and cannot generally increase parallelism.

For writes, use partition counts and target file sizes based on measured data volume, compression ratio, downstream workload, and available parallelism. Avoid a single output partition for large datasets.

Partitioning by a high-cardinality field can create a very large directory/file fan-out. Physical partitioning should match common pruning predicates and table-format guidance, not every column that seems useful.


### Worked output-layout example

Suppose the input is a DataFrame of events and the common downstream predicate is event_date. Choose a write layout based on measured post-compression volume and typical query filters, not on a fixed partition-count recipe.

~~~python
# Rebalance before writing when the current distribution is unsuitable.
# This causes a shuffle; inspect the resulting task distribution.
prepared = events.repartition(240)  # distribute rows without forcing one partition per event_date

(
    prepared.write
    .mode("append")
    .format("parquet")
    .option("compression", "snappy")
    .option("maxRecordsPerFile", 2_000_000)
    .partitionBy("event_date")
    .save(output_path)
)
~~~

The numbers are illustrative, not target settings. maxRecordsPerFile limits rows, not bytes, so variable-width records can still produce differently sized files. partitionBy creates directory partitions; repartition controls the distribution of rows across tasks. Repartitioning by the same column does not guarantee exactly one file per date: multiple tasks can write files into the same directory. Too few shuffle partitions reduce parallelism; too many create small files and scheduling overhead. Check output file sizes, task counts, partition skew, and downstream scan metrics after a representative run.

### Table format context

Iceberg and similar table formats maintain metadata and support rewrite/compaction operations, but they do not magically prevent every small-file problem. Writers, maintenance schedules, partition design, and workload patterns still matter.

### Evaluation

Strong answers discuss both write throughput and downstream scan behavior. “Set coalesce(1)” is a red flag for large-scale data.

<a id="q-spark-test-001"></a>

## Q-SPARK-TEST-001 — Unit Testing PySpark Transformations

[Back to question](../questions/01-spark-execution-performance-and-testing.md#q-spark-test-001)

### Test the transformation contract

- Build small DataFrames with explicit schemas. Avoid relying on inference for NULL-heavy or ambiguous values.
- Assert output schema: column names, data types, nullability where meaningful, and required columns.
- Compare rows as multisets unless ordering is explicitly part of the contract. Spark DataFrames are not ordered without an `orderBy`.
- Include empty input, duplicate keys, NULLs, malformed values, boundary timestamps, and conflicting source records.
- Test deterministic tie-break rules.
- Keep tests small so they validate transformation logic without collecting production-scale data.

Example pattern:

```python
def test_normalize_customers(spark):
    source_schema = "customer_id INT, name STRING"
    source = spark.createDataFrame(
        [(1, "Ada"), (2, None)],
        schema=source_schema,
    )

    actual = normalize_customers(source)

    assert actual.columns == ["customer_id", "name"]
    assert sorted(actual.collect()) == sorted([
        (1, "ADA"),
        (2, None),
    ])
```

The expected row representation may need to use `Row` objects or normalized tuples depending on the transformation.


### A stronger pytest comparison pattern

For small fixtures, compare normalized rows as a multiset so duplicate rows are not accidentally discarded and DataFrame ordering is not assumed. Keep collect() bounded to the tiny test fixture.

~~~python
from collections import Counter

from pyspark.sql.types import IntegerType, StringType, StructField, StructType


def test_normalize_customers(spark):
    input_schema = StructType([
        StructField("customer_id", IntegerType(), nullable=False),
        StructField("name", StringType(), nullable=True),
    ])
    expected_schema = StructType([
        StructField("customer_id", IntegerType(), nullable=False),
        StructField("name", StringType(), nullable=True),
    ])
    source = spark.createDataFrame(
        [(1, "Ada"), (2, None), (2, None)],
        schema=input_schema,
    )

    actual = normalize_customers(source)

    assert actual.schema == expected_schema
    actual_rows = Counter(tuple(row) for row in actual.collect())
    expected_rows = Counter([(1, "ADA"), (2, None), (2, None)])
    assert actual_rows == expected_rows
~~~

If the transformation intentionally changes nullability or metadata, assert the relevant schema contract explicitly rather than blindly comparing the entire schema object. Add tests for empty DataFrames, null join keys, duplicate source keys, timestamp ties, decimal precision/scale, and malformed casts. For nondeterministic logic, either make the contract deterministic or assert only the behavior the contract promises.

### Unit versus integration

Unit tests validate transformation semantics using a local Spark session and controlled data. Integration tests validate connector behavior, catalog access, file formats, permissions, table commits, and runtime configuration against isolated infrastructure.

Do not use `collect()` on large test datasets. For partition-sensitive behavior, construct small but deliberate partition layouts and validate physical behavior separately; do not assume a unit test proves cluster-scale performance.

### Evaluation

Strong candidates test schema and semantics, understand nondeterministic row order, and avoid treating local Spark as proof of distributed production behavior.

<a id="q-spark-sql-001"></a>

## Q-SPARK-SQL-001 — Window Functions and Distributed Execution

[Back to question](../questions/01-spark-execution-performance-and-testing.md#q-spark-sql-001)

### Logical operation

A window specification partitions rows by customer and orders each customer's rows by timestamp. Spark must ensure rows for a given window partition are brought together and ordered appropriately. This can involve an exchange (shuffle) and sort.

```python
from pyspark.sql import Window, functions as F

window = (
    Window.partitionBy("customer_id")
    .orderBy(
        F.col("source_updated_at").desc_nulls_last(),
        F.col("event_id").desc(),
    )
)

latest = (
    changes
    .withColumn("rn", F.row_number().over(window))
    .filter(F.col("rn") == 1)
    .drop("rn")
)
```

The final ordering key should be stable and unique if deterministic selection is required. If a single customer has a huge number of rows, that key can create a skewed window partition.

### Alternatives

An aggregate to find maximum timestamp followed by a join may reduce or change work, but ties can return multiple rows. It also requires a clear tie-break rule and careful join semantics. The physical plan and data distribution decide performance; compare plans and measured execution.

### Evaluation

A strong candidate understands the cost of repartitioning and sorting by keys, and does not assume window syntax is a purely local operation.


<a id="q-spark-perf-003"></a>

## Q-SPARK-PERF-003 — Diagnose Python UDF Overhead and Choose the Right Expression API

[Back to question](../questions/01-spark-execution-performance-and-testing.md#q-spark-perf-003)

### Where the overhead comes from

Spark SQL expressions can be optimized and executed within Spark's JVM execution engine. A regular Python UDF introduces a Python execution boundary: data must be serialized and transferred to Python worker processes, the Python function runs, and results return to the JVM. This can limit optimizer visibility and add per-batch/per-row processing and serialization costs.

Do not simplistically claim that every row causes a separate Py4J call. Py4J is used for communication between the Python driver and JVM APIs; executor-side Python UDF execution uses Spark's Python worker protocol and data exchange mechanisms.

### Preferred optimization order

1. Replace UDF logic with built-in Spark SQL functions where possible (`when`, `regexp_replace`, `transform`, `element_at`, date functions, and native expressions).
2. Reduce columns and rows before Python execution.
3. If Python logic is necessary, evaluate a pandas UDF/vectorized approach for batch processing.
4. Measure serialization, Python worker CPU, memory, and skew; do not assume Arrow eliminates all overhead.
5. Keep UDFs deterministic and avoid hidden network calls or mutable external state inside executor functions.

Pandas UDFs use Arrow for columnar data exchange, reducing some serialization overhead compared with conventional row-oriented Python UDF execution. They still incur Python execution, conversion, memory, and worker scheduling costs.

The setting `spark.sql.execution.arrow.pyspark.enabled` is relevant to Arrow-based conversions such as `toPandas()` and creating Spark DataFrames from Pandas. It is not a universal switch required to enable pandas UDFs; pandas UDFs use Arrow as part of their execution model.

### Diagnose with evidence

Use `explain("formatted")` to inspect the plan for Python evaluation nodes and surrounding exchanges. Compare stages and task metrics in the Spark UI: executor CPU, Python worker time where available, input/shuffle volume, spill, garbage collection, and task duration distribution. Benchmark representative data, not only a tiny local sample.

A Python UDF can be justified for specialized libraries or logic that cannot reasonably be expressed with native functions. Isolate it, minimize its input/output columns, and test its semantics carefully.

### Evaluation

- **Weak:** Says “UDFs are slow because of Py4J per row” or assumes Arrow makes Python code free.
- **Competent:** Knows built-in expressions are preferable and identifies Python/JVM serialization overhead.
- **Strong:** Distinguishes driver Py4J from executor Python worker execution and explains Arrow/vectorization limits.
- **Exceptional:** Uses plans and runtime metrics to quantify the bottleneck and chooses the least expensive correct execution model.

<a id="q-spark-stream-001"></a>

## Q-SPARK-STREAM-001 — Explain Exactly-Once Processing in Structured Streaming

[Back to question](../questions/01-spark-execution-performance-and-testing.md#q-spark-stream-001)

### Exactly-once is an end-to-end property

A checkpoint is essential for tracking progress and restoring streaming state, but it does not independently make an arbitrary source-to-sink pipeline exactly-once. Correctness depends on the combination of:
- A source that can replay the required input consistently.
- Durable offset/progress tracking and checkpoint state.
- Deterministic or appropriately managed processing.
- A sink that commits output transactionally or safely handles replay/idempotent writes.
- A recovery protocol that coordinates output commits with batch completion.

If a sink writes files and the driver fails before Spark records the batch as complete, Spark may replay the batch. If the sink appends the same logical output again, duplicates can result even though the checkpoint is present.

### Example failure sequence

1. Micro-batch N reads source offsets.
2. The job writes output objects.
3. The driver fails before the batch completion is durably recorded.
4. On restart, the source replays batch N.
5. A naive append-only sink writes the same logical records again.

A safe design needs a batch identity and sink commit protocol. For example, a sink can use the streaming query identity plus batch ID as an idempotency key, write to a deterministic staging location, validate output, and publish exactly one committed result for that batch. Concurrent writers and partial output still need explicit handling.

### Source and sink distinctions

- Replayable sources can provide records again after failure; an ephemeral or non-replayable source changes the guarantee.
- Transactional sinks can atomically commit a batch and record its identity.
- Idempotent sinks can accept a repeated batch without duplicating logical output.
- A raw object-store append is not automatically transactional merely because objects become visible after upload.
- Table formats can provide commit protocols when the runtime/catalog/storage combination supports them, but the full integration must be validated.

### Stateful processing, watermarks, and late data

Watermarks help bound state and define how long the engine waits for late events in event-time operations. They are not a universal guarantee that no later event can arrive, nor do they repair downstream sink semantics. Explain the business consequence of dropping data older than the watermark and how late corrections are reconciled.

### Testing recovery

Inject failures:
- Before any sink write.
- During partial output.
- After output is written but before commit metadata.
- After sink commit but before batch completion is recorded.
- During restart/replay.

For every case, assert the final logical sink contents, not just that the query restarted. Verify duplicate prevention, state restoration, and checkpoint compatibility.


### Testing a replay-safe foreachBatch sink

A practical integration test should use a real streaming source and a temporary checkpoint directory, then deliberately restart from that same checkpoint. foreachBatch receives a batch DataFrame and batch ID; the sink must make repeated processing of the same logical batch safe. Spark does not make arbitrary side effects inside the callback transactional.

~~~python
# Illustrative pattern: the sink implementation must enforce uniqueness
# on (query_id, batch_id) or publish to a deterministic transactional table.
def write_batch_idempotently(batch_df, batch_id):
    if batch_already_committed(query_id, batch_id):
        return

    staged = stage_batch(batch_df, query_id=query_id, batch_id=batch_id)
    validate_staged_batch(staged)
    commit_batch_atomically(staged, query_id=query_id, batch_id=batch_id)

query = (
    input_stream.writeStream
    .foreachBatch(write_batch_idempotently)
    .option("checkpointLocation", checkpoint_path)
    .start()
)
~~~

The functions above represent sink-specific operations and are deliberately not presented as a drop-in implementation. A check-then-write sequence without atomic uniqueness or a transaction has a race: two attempts can both observe "not committed." Use a transactional table commit, unique constraint/conditional object publication, or another sink-native idempotency primitive. A foreachBatch callback can be invoked again after failure, so test duplicate invocation with the same batch ID and simulate failure after the sink commit but before Spark records batch completion.

For a file-source integration test, write a bounded set of input files, start with a temporary checkpoint, wait for the available input to be processed using the trigger supported by the deployed Spark version, stop the query, restart with the same checkpoint, and assert final logical output. Keep the source files and checkpoint lifecycle controlled. A local test validates the protocol's behavior on that setup; it does not prove the production object store/catalog combination is transactional.

### Evaluation

- **Weak:** “Checkpointing gives exactly once.”
- **Competent:** Mentions source offsets and checkpoint recovery.
- **Strong:** Explains replay and sink idempotency/transactional commit.
- **Exceptional:** Walks through ambiguous commit failures, batch identity, state/watermark semantics, and failure-injection tests.

**Red flag:** claiming exactly-once output to ordinary append-only files solely because a checkpoint directory exists.

<a id="q-spark-mem-001"></a>
## Q-SPARK-MEM-001 — Diagnose Driver/Executor Memory Pressure and GC

[Back to question](../questions/01-spark-execution-performance-and-testing.md#q-spark-mem-001)

### Diagnose from evidence

Correlate slow stages with executor GC time, peak execution/storage memory, memory and disk spill, shuffle read/write, task duration distribution, failed/retried tasks, executor loss reason, and physical-plan operators (Exchange, Sort, Aggregate, Join, Python evaluation). A few extreme tasks suggest skew; uniformly high spill suggests broad memory/shuffle pressure. GC is a symptom, not proof the collector is misconfigured.

### Driver versus executor

Driver pressure commonly follows collect(), large toPandas(), unbounded driver-side iteration, oversized broadcast construction, retained Python objects, or huge numbers of tiny tasks/partitions. The driver coordinates; it should not hold the full distributed dataset.

Executor pressure occurs while tasks process partitions. Causes include oversized partitions, skewed joins/aggregations, shuffle/sort state, excessive caching, object-heavy RDD code, Python worker allocations, and too many concurrent tasks. JVM heap, Python worker memory, native allocations, and container limits are distinct.

### A practical sequence

1. Identify the failing process and exact failure: driver JVM OOM, executor JVM OOM, Python worker crash, container kill, or node OOM.
2. Locate the failing stage and compare median/p95/max task duration, input, shuffle, spill, and GC.
3. Inspect df.explain("formatted") for exchanges, sorts, joins, aggregates, broadcasts, and Python evaluation.
4. Inspect partition sizes and key distribution; do not repartition blindly because repartition itself shuffles.
5. Remove unused cache, choose persistence levels based on reuse and memory, and unpersist when finished.
6. Reduce rows/columns before exchanges, prefer built-in expressions, pre-aggregate where correct, and handle hot keys explicitly.
7. Re-run representative workloads and compare correctness, elapsed time, spill, GC, and peak memory.

### JVM and memory configuration

Frequent young collections may indicate high short-lived allocation; long old-generation/full collections can indicate retained objects or heap pressure. G1 may improve pause behavior for some workloads, but measure first and validate against the deployed Spark/JDK distribution. CMS is obsolete and removed from modern JDKs. Tune JVM options only after examining GC logs and identifying the affected driver/executor process.

JVM heap holds JVM/Spark objects. Spark unified memory manages execution/storage usage within its configured region. Memory overhead covers non-heap/container needs; Python workers and native libraries can consume it. Increasing executor heap alone may not fix a container kill caused by Python/native memory. Off-heap is not a universal fix. Defaults and deploy-mode behavior vary by Spark version and cluster manager.

| Evidence | Likely response |
|---|---|
| Driver OOM after collect/toPandas | Keep work distributed; aggregate/sample before transfer; bound driver results |
| Few tasks dominate and spill | Diagnose skew; salt/split hot keys only when semantics permit |
| All tasks spill after exchange | Reduce shuffled data; tune partition count using measured partition sizes |
| GC high with many cached blocks | Remove unnecessary persistence; unpersist promptly |
| Container killed while JVM heap appears below limit | Inspect Python/native/off-heap use and memory overhead |
| Excessive tiny tasks | Reduce pathological partition counts carefully |

repartition(n) causes a shuffle. coalesce(n) can reduce partitions with less movement but may create uneven, oversized partitions. Neither is automatically the right answer.

### Evaluation

Weak: immediately increases memory or changes GC flags. Competent: distinguishes driver/executor and knows common anti-patterns. Strong: uses stage/task metrics, plans, partition distributions, and process logs. Exceptional: separates JVM/Python/native/container memory and proves a targeted change fixes the bottleneck without changing results.
