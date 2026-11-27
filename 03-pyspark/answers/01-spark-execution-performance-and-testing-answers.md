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

### Join strategies

- **Broadcast hash join:** sends the smaller relation to executors so the large side can be joined without shuffling both sides. “Small” means safe to broadcast in memory, not merely a small compressed file.
- **Sort-merge join:** commonly used for large relations; both sides are partitioned and sorted by join keys, which incurs shuffle/sort costs but scales.
- **AQE:** with runtime statistics, can coalesce shuffle partitions, change some join strategies, and handle skewed shuffle partitions when enabled and applicable.
- **Salting:** can distribute a hot key across multiple buckets, but requires careful treatment of the other side and can multiply rows if implemented incorrectly.
- **Pre-aggregation/filtering:** reduce data before the join when semantics permit.

Do not broadcast blindly. A relation that expands significantly after decoding can exhaust executor memory. Also consider concurrent broadcasts and cluster-wide memory.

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

### Evaluation

- **Weak:** “Checkpointing gives exactly once.”
- **Competent:** Mentions source offsets and checkpoint recovery.
- **Strong:** Explains replay and sink idempotency/transactional commit.
- **Exceptional:** Walks through ambiguous commit failures, batch identity, state/watermark semantics, and failure-injection tests.

**Red flag:** claiming exactly-once output to ordinary append-only files solely because a checkpoint directory exists.


### Executor heartbeat timeout: diagnose before increasing the timeout

An executor heartbeat timeout means the driver did not receive expected heartbeat signals within the configured interval. It is a symptom, not a diagnosis. Increasing the timeout may hide the symptom while making failure detection slower.

Investigate:
- **Long garbage collection or memory pressure:** inspect executor logs, GC time, heap usage, memory overhead, and container kill/OOM events.
- **Overloaded executor:** inspect active tasks, CPU saturation, thread starvation, large shuffle blocks, and skewed partitions.
- **Network instability:** inspect driver/executor connectivity, packet loss, DNS, and shuffle/network errors.
- **Long-running or blocked work:** distinguish a task that is still progressing from an executor process that is unresponsive.
- **Cluster manager or node loss:** check container/pod exit reason, node health, preemption, and resource allocation events.

Correlate Spark UI task/stage timelines with executor logs and cluster-manager events. Fix skew, memory sizing, Python worker pressure, or network problems where evidence points. Adjust heartbeat/network timeout settings only when the workload's legitimate pause behavior justifies it, and understand the slower detection trade-off.

**Evaluation:** A strong candidate asks what the executor was doing immediately before the timeout and uses logs/metrics to identify the cause. “Increase spark.network.timeout” as the first response is a red flag.
