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

---

## Runtime-version boundary for interviewers

The core Spark explanations are deliberately version-aware rather than tied to one vendor runtime. Spark 3.5.10 is a useful reference for the existing 3.5-era examples; upstream Apache Spark 4.2.0 was released in December 2026, while AWS Glue 6.1 embeds Spark 4.1.3. EMR release labels and Spark distributions must be checked independently. Do not assume that the latest upstream Spark API, SQL behavior, UDF defaults, or state-store feature is available in Glue or a particular EMR release. Ask candidates to name the runtime they operated and verify behavior against that runtime's documentation and integration tests.

References: [Apache Spark 4.2.0 release notes](https://spark.apache.org/releases/spark-release-4-2-0.html); [AWS Glue 6.1 migration guide](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-61.html).

## Senior-level answer calibration across the eight scenarios

Use the detailed answers below as the technical reference, but grade candidates on the causal chain they establish. A strong candidate does not jump from symptom to a familiar Spark knob.

- **Execution:** connects a DataFrame operation to the physical operator, stage boundary, task distribution and observed metric.
- **Joins/skew:** verifies actual build-side size and key distribution; reads the executed plan and task metrics; preserves join semantics when salting or pre-aggregating.
- **Partitions/files:** distinguishes execution partitioning from directory partitioning and chooses layout from both write workload and downstream access patterns.
- **Testing:** asserts schema, null semantics, multiplicity, deterministic results and replay behavior—not only row equality on a happy path.
- **Windows:** defines a valid total ordering from business/source semantics; recognizes that an arbitrary tie-breaker can make output repeatable but still wrong.
- **Python UDFs:** identifies the actual Python execution boundary and benchmarks alternatives; does not claim Arrow makes Python execution free.
- **Streaming:** treats source offsets, checkpoint state and sink commits as separate mechanisms; tests failure windows and idempotent recovery.
- **Memory:** identifies the killed process/container and memory domain before tuning heap, overhead, cache or GC.

When a candidate proposes a change, ask: “Which metric should improve if your hypothesis is correct? Which metric or correctness check could get worse? What result would make you abandon this hypothesis?” This separates causal engineering from memorized tuning advice.

## Progressive follow-up answers

The following sections map directly to the numbered prompts in the [Spark execution, performance, and testing questions](../questions/01-spark-execution-performance-and-testing.md).

<a id="q-spark-arch-001-follow-ups"></a>

### Q-SPARK-ARCH-001 — Follow-up answers

1. **Lazy versus eager operations:** Transformations such as `select`, `filter`, and many joins build a logical plan lazily. Actions such as `count`, `collect`, `show`, and writes trigger execution (some actions return limited data but still execute the required plan). Caching can mark data for persistence but is normally populated only when an action materializes it.
2. **Stage boundaries:** A shuffle dependency (wide transformation), such as a repartition or many joins/aggregations, generally creates a stage boundary. Narrow dependencies can often be pipelined within a stage. The actual plan and AQE can alter the final stage structure.
3. **Partition, task, stage, job:** A partition is a logical chunk of distributed data; a task is an execution attempt for a partition within a stage; a stage is a set of tasks separated by shuffle dependencies; a job is triggered by an action and may contain multiple stages. Retries/speculation mean a task can have more than one attempt.
4. **Find the slowest stage:** In the Spark UI, inspect job/stage timelines, task duration distributions, input/output, shuffle read/write, spill, GC time, scheduler delay, failed/retried tasks, and executor distribution. A single long-tail task suggests skew or resource imbalance; uniformly slow tasks suggest broader scan, compute, or capacity constraints.
5. **Shuffle join:** Spark redistributes rows by join key so matching keys can be processed together. This incurs network I/O, serialization, disk spill, and often sorting/aggregation. Inspect exchange nodes, shuffle bytes, skew, and whether broadcast or a different physical strategy is appropriate.

<a id="q-spark-perf-001-follow-ups"></a>

### Q-SPARK-PERF-001 — Follow-up answers

1. **Skew versus insufficient capacity:** Skew appears as a small number of tasks/partitions taking much longer or processing far more rows/bytes than peers. Capacity pressure tends to affect many tasks through queueing, low available cores, memory pressure, or uniformly slow execution. Compare per-task input, duration, spill, executor utilization, and scheduler delay.
2. **What a shuffle does:** It redistributes records across executors/partitions, commonly by key. It is expensive because it serializes, transfers, sorts or hashes, writes/reads shuffle files, and can spill to disk; it also creates a synchronization boundary between stages.
3. **Unsafe broadcast:** A dimension small on disk can expand substantially when deserialized and replicated in executor memory. Concurrent tasks, multiple broadcasts, executor count, object overhead, and memory overhead matter. Check actual serialized and in-memory size and the plan; do not broadcast if it risks executor OOM or GC pressure.
4. **AQE skew handling:** With AQE enabled and supported by the Spark version/configuration, runtime statistics can identify skewed shuffle partitions and split them into smaller work units for supported joins; AQE can also coalesce partitions or change join strategy. It cannot fix every skew pattern or arbitrary operator, so inspect the final adaptive plan and task metrics.
5. **Why more partitions can hurt:** More partitions can reduce per-task data but increase task scheduling, shuffle metadata, file count, and tiny-task overhead. It can also increase concurrent memory pressure. Choose partition counts from measured data volume, cluster parallelism, and task sizes.
6. **Spark UI metrics:** Compare task duration percentiles, input records/bytes, shuffle read/write, remote fetch wait, spill (memory/disk), GC time, peak execution memory, executor lost/retries, scheduler delay, and skewed partition sizes. Correlate with SQL physical plan and executor logs.
7. **Heartbeat timeout diagnosis:** Check executor logs and GC pauses, CPU saturation, task duration/progress, network errors and shuffle-fetch failures, container memory/OOM events, driver logs, and cluster-manager/YARN/Kubernetes events. A heartbeat timeout is a symptom, not a diagnosis; distinguish a blocked/GC-paused executor from network partition, overload, or driver/cluster-manager failure before changing timeout settings.

<a id="q-spark-perf-002-follow-ups"></a>

### Q-SPARK-PERF-002 — Follow-up answers

1. **repartition versus coalesce:** `repartition(n)` generally redistributes data with a shuffle and can increase or decrease partitions, often balancing them better. `coalesce(n)` commonly reduces partitions with less data movement and can leave uneven partitions. Choose based on required balance and output parallelism; inspect the resulting task/file distribution.
2. **partitionBy during write:** `DataFrameWriter.partitionBy` creates directory-style partitioning by column values in the output layout; it is distinct from the DataFrame's in-memory execution partitions. High-cardinality columns create many directories and small files, increasing listing, metadata, and planning cost.
3. **File-size impact:** Too many small files increase object-store listing/open overhead, metadata operations, task scheduling, and query planning. Oversized files may limit parallelism or create long-running tasks. Columnar file size and row-group/stripe layout also affect scan efficiency.
4. **Why no universal output partition count:** Data volume, compression ratio, row width, skew, target file size, storage, downstream concurrency, and cluster resources vary. Derive an initial target from measured compressed output and validate file sizes and task balance.
5. **Iceberg maintenance:** Iceberg tracks data files and metadata snapshots and provides operations such as compaction/rewrite and snapshot expiration/orphan cleanup through supported engines/procedures. It does not automatically guarantee optimal file sizes or eliminate the need to schedule maintenance, control write distribution, manage delete files, and monitor metadata growth.

<a id="q-spark-test-001-follow-ups"></a>

### Q-SPARK-TEST-001 — Follow-up answers

1. **Deterministic inputs and schemas:** Create small local DataFrames with explicit `StructType` schemas, fixed values/timestamps, and no inference from ambiguous or empty inputs. Keep fixtures independent of external services.
2. **Compare schemas and rows:** Correct values with an incorrect type, nullability, field order/name, or nested structure can break downstream contracts. Assert schema intentionally as well as row content; normalize ordering only when the transformation's contract is unordered.
3. **Duplicates, NULLs, empty inputs, ordering:** Include duplicate business keys, conflicting timestamps, null join keys/attributes, empty left/right inputs, and tie cases. Assert deduplication ordering with a stable tie-breaker; do not rely on DataFrame row order unless explicitly sorted.
4. **Pure versus integration tests:** Test deterministic transformation logic with local Spark and small fixtures; isolate source/sink, catalog, credentials, and distributed deployment behavior in integration tests. Keep the core transformation callable without starting external infrastructure.
5. **Why large collect is dangerous:** `collect()` transfers all rows to driver memory and can cause driver OOM/network pressure. Prefer distributed assertions/aggregations, bounded samples, or writing test output to a controlled sink.
6. **Partitioning/shuffle behavior:** Assert semantic output independently of physical partition count, then add targeted integration/performance tests that inspect plans and metrics for required behavior. Avoid brittle assertions on exact task counts or operator names across Spark versions; test skew and partition-sensitive logic with representative distributions.

<a id="q-spark-sql-001-follow-ups"></a>

### Q-SPARK-SQL-001 — Follow-up answers

1. **Why shuffle and sort?** Rows with the same customer key must be brought together for the window partition, and ordered by update timestamp (plus tie-breaker). Spark may use an exchange followed by sort and window operators.
2. **Disproportionate customer:** One customer's records can form a hot, oversized partition, causing long tasks, spill, and memory pressure. Inspect key distribution and task metrics. Salting is not a drop-in fix for ordered windows because it can split a customer's required ordering; use a semantics-preserving staged strategy only if it can reconstruct the complete order.
3. **Deterministic tie-break:** Order by business update timestamp and then a stable unique source sequence/event ID. If conflicting events remain tied without a business precedence rule, quarantine or resolve them explicitly.
4. **Aggregate-plus-join alternative:** It may reduce data for some maximum-value problems, but joining back on a non-unique timestamp/value can return multiple rows or multiply data. Null semantics and ties differ. Use a unique deterministic winner rule and compare the complete result against the window implementation.
5. **Inspect physical plan:** Use `explain("formatted")` and inspect Exchange, Sort, Window, scan filters, partitioning, and adaptive plan details. Correlate with Spark UI shuffle bytes, task skew, spill, and stage duration.

<a id="q-spark-perf-003-follow-ups"></a>

### Q-SPARK-PERF-003 — Follow-up answers

1. **Regular Python UDF boundary:** Spark evaluates Python UDFs through Python worker processes. Data is serialized from JVM execution to Python workers, the Python function runs, and results are serialized back. Batching and execution details vary; it is not equivalent to a Py4J call for every row.
2. **Why not one Py4J call per row?** Py4J primarily bridges the Python driver and JVM driver APIs. Distributed UDF execution uses executor-side Python workers and batched data exchange mechanisms; the per-row work is not a separate driver-to-JVM Py4J invocation.
3. **Pandas UDFs and Arrow:** Arrow provides a columnar, batch-oriented interchange format that can reduce row-wise serialization overhead and enable vectorized Pandas operations. It does not eliminate JVM/Python transfer, Python execution, batch memory use, conversion costs, or semantic differences.
4. **Why built-ins first?** Built-in expressions remain inside Spark's optimized execution engine and can benefit from Catalyst optimization, code generation, and native execution. They avoid Python worker transfer and often enable better predicate/column pruning.
5. **Inspect plan/UI:** Look for Python evaluation nodes (such as BatchEvalPython or ArrowEvalPython, depending on API/version), stage boundaries, task time, Python worker memory, serialization, spill, and GC. Compare with a native-expression implementation on the same input.
6. **When a UDF is justified:** Use one when logic cannot reasonably be expressed with supported native functions or a suitable JVM/SQL extension, and when measured performance is acceptable. Keep it deterministic where possible, minimize inputs/outputs, and test null/type/edge semantics.
7. **Arrow configuration:** `spark.sql.execution.arrow.pyspark.enabled` controls Arrow optimization for supported conversions such as `toPandas()` and `createDataFrame(pandas_df)` in applicable Spark versions. It is not a global toggle that converts ordinary Python UDFs into pandas UDFs; declare/use the pandas UDF API explicitly and check version-specific settings. Keep this answer version-scoped: the Spark 3.5.x behavior described here must not be assumed for every newer release. Apache Spark 4.2.0 (upstream, released December 2026) changes the defaults by enabling Arrow-optimized Python UDFs and Arrow-based PySpark IPC by default. AWS Glue 6.1 currently embeds Spark 4.1.3, not upstream Spark 4.2.0; do not transfer Spark 4.2 defaults to Glue 6.1. Confirm the exact managed runtime and UDF API/configuration before making performance claims.

<a id="q-spark-stream-001-follow-ups"></a>

### Q-SPARK-STREAM-001 — Follow-up answers

1. **What checkpoint records:** It persists query progress and recovery metadata such as source offsets/committed batches and state-store information for stateful operators. It does not make arbitrary external sink writes transactional or guarantee end-to-end exactly-once semantics by itself.
2. **Replay to non-transactional sink:** If output is written but the engine has not durably recorded batch completion, recovery can replay the batch and write the same rows again. A plain append sink may therefore duplicate output.
3. **Transactional/idempotent sink:** A sink that commits each micro-batch atomically with a stable batch/query identity can recognize retries and prevent duplicate effects. Verify the connector's actual guarantee and transaction scope; do not infer it from the word “exactly-once”. With `foreachBatch`, `batchId` is useful for detecting retries while resuming the same query from the same checkpoint, but it is not a globally unique business batch key: deleting/replacing the checkpoint creates a new query identity and can restart batch numbering. Use a durable logical pipeline/query generation plus a stable source-range or business-batch identity in the sink's idempotency/transaction key. Document how intentional replays and backfills are distinguished from accidental retries.
4. **Output modes and watermark:** Append emits rows when they are final under the operator/watermark semantics; Update emits changed result rows; Complete emits the full result table and may retain all aggregate state. Watermarks bound certain event-time state and determine when results can be finalized/late data handled.
5. **Data written, batch metadata not committed:** The batch may replay. The sink must deduplicate/transactionally commit by query and batch identity, or writes must be naturally idempotent (for example, deterministic upsert/replace of a batch partition).
6. **Custom replay-safe sink:** Use the supported `foreachBatch` or DataSource V2 sink contract as appropriate. Write data and a durable batch marker atomically in the same transactional system where possible; otherwise use idempotent keys/upserts and a recoverable commit protocol. A separate non-atomic marker alone can still leave a crash window. For `foreachBatch`, key the idempotency record using a stable pipeline identity and source/business batch identity in addition to the Spark `batchId`; do not rely on `batchId` alone across checkpoint recreation, query replacement, or backfill.
7. **Test driver failure:** Inject failure before write, during write, after data write but before sink commit marker, and after commit but before Spark records batch completion. Restart from the same checkpoint and assert no missing or duplicate business effects.

<a id="q-spark-mem-001-follow-ups"></a>

### Q-SPARK-MEM-001 — Follow-up answers

1. **Evidence:** Correlate Spark UI stage/task metrics, event logs, executor and driver logs, GC logs, container/pod termination reasons, physical plans, shuffle/spill, cached blocks, and peak execution memory. Compare task distributions and driver versus executor symptoms.
2. **Driver exhaustion:** `collect()` and `toPandas()` move data to driver memory; large broadcasts consume memory on driver and executors; excessive task counts and large scheduling metadata can burden the driver. Bound results, aggregate before collecting, and size broadcasts using actual deserialized footprint.
3. **Executor/container pressure:** Skew and oversized partitions create large per-task working sets; wide shuffles create buffers and spill; caching retains blocks; Python workers and native libraries add non-JVM memory. Diagnose partition sizes and process/container memory, not just JVM heap.
4. **Memory areas:** JVM heap stores Java/Scala objects. Spark execution/storage memory is managed within Spark's unified memory model. Memory overhead is container memory outside the executor heap (including native/off-heap/Python needs depending on deployment). Python workers have separate process memory; off-heap is separately configured/allocated and is not interchangeable with heap.
5. **G1 GC:** G1 can be useful for large heaps and pause-time goals when supported by the deployed JDK/Spark setup, but it must be measured. It cannot fix excessive object allocation, skew, retained caches, or oversized partitions; changing collector flags without GC evidence may worsen performance.
6. **When to unpersist/repartition/salt/redesign:** Unpersist when cached data is no longer reused. Repartition when measured imbalance or required parallelism justifies the shuffle. Salt only genuinely skewed associative aggregations/joins with a correct second aggregation/removal step; it is not generally safe for ordered per-key windows. Redesign when the data model or algorithm repeatedly creates unbounded state, massive shuffles, or driver collection.
