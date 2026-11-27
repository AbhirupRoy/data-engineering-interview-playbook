# Snowflake Architecture, Ingestion, and CDC — Detailed Answers

<a id="q-sf-arch-001"></a>

## Q-SF-ARCH-001 — Explain Snowflake Query Execution and Micro-Partition Pruning

[Back to question](../questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-arch-001)

### Micro-partitions and pruning

Snowflake stores table data in immutable micro-partitions and maintains metadata about value ranges and other properties. During query planning/execution, predicates can eliminate micro-partitions whose metadata proves they cannot contain qualifying values. This is pruning.

Poor pruning means many partitions must be scanned even though the result is selective. Causes include predicates that do not align with data organization, broad ranges, expressions that prevent effective pruning in some cases, or data loaded in an unhelpful order.

### Investigation

Use Query Profile and query history to inspect partitions scanned versus total, bytes scanned, scan time, join cardinality, spill, and operator-level time. Confirm the query predicate and data distribution before changing the warehouse.

Clustering can improve locality for common filters on large tables, but maintenance has compute/storage implications and may not help queries that do not filter on the chosen dimensions. Clustering is not a universal replacement for sound data modeling and selective predicates.

### Evaluation

A strong candidate reasons from profile evidence and workload patterns rather than proposing clustering keys or larger warehouses by reflex.

<a id="q-sf-ing-001"></a>

## Q-SF-ING-001 — Ingest Billions of Rows from Snowflake to Oracle

[Back to question](../questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-ing-001)

### Start with measurable constraints

Do not begin by choosing a huge Spark cluster. Establish:

- Approximate row count, average/maximum row width, compression, and data distribution.
- Full versus incremental load, consistency point, and acceptable source query impact.
- Target Oracle constraints: safe concurrent sessions, transaction/batch limits, indexes, redo/undo pressure, and load windows.
- Network bandwidth and location, authentication, driver compatibility, and permitted extraction/load interfaces.
- Recovery contract: target key, staging/merge strategy, commit boundary, and reconciliation requirements.

Ask the application/database owners for workload limits and operational constraints, not unnecessary administrator-level details. The framework developer should own extraction design, bounded concurrency, batching, checkpoints, metrics, and safe recovery while platform owners supply service limits and access.

### Architecture pattern

A defensible design commonly separates extraction, durable staging, and target application:

1. Run a bounded Snowflake query with a stable snapshot/incremental boundary.
2. Extract in parallel only to the degree supported by the source warehouse and network.
3. Persist intermediate data in a durable, restartable format/location where permitted.
4. Load Oracle using bounded writer concurrency and batch sizes.
5. Apply changes through a staging table and set-based merge/insert strategy where appropriate.
6. Reconcile counts and business aggregates before declaring completion.

The best mechanism depends on network placement, supported connectors, data types, target constraints, and operational rules. Do not assume a single JDBC read/write configuration is sufficient for five billion records.

### Resource controls

- Source: warehouse size, query concurrency, result partitioning, bytes scanned, and query duration.
- Spark: executor cores/memory, number of tasks, partition sizes, shuffle, retries, and spill.
- Network: throughput, saturation, and transfer concurrency.
- Oracle: session count, batch size, commit frequency, redo/undo, lock contention, and load throughput.

Use bounded concurrency and backpressure. More Spark partitions do not necessarily mean more target throughput; Oracle may become the bottleneck.

### Restart and correctness

Persist a run ID, source snapshot/watermark, extraction partitions, and durable completion status. Use deterministic staging keys and target-side idempotency. A task retry must not cause duplicate committed target rows. Avoid treating Spark task completion as proof that a target transaction committed exactly once.

Reconcile at multiple levels: row counts, distinct business keys, null counts, min/max timestamps, and domain aggregates. For mutable data, reconcile by key/range or snapshot, not just global counts.

### Evaluation

Exceptional candidates ask for concrete constraints, propose a measured pilot, define throttle/abort thresholds, and separate framework responsibilities from database administration.

<a id="q-sf-cdc-001"></a>

## Q-SF-CDC-001 — Design CDC with Streams, Tasks, and MERGE

[Back to question](../questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-cdc-001)

### Core model

A Snowflake Stream exposes change records relative to an offset on its source object. It is not simply a permanent queue of every historical event. When stream data is consumed in a committed DML transaction, the stream offset advances as part of that transaction's semantics.

A Task schedules SQL or procedure execution. A MERGE applies source changes to the target according to matching keys and explicit update/insert/delete rules.

Illustrative pattern:

```sql
MERGE INTO target AS t
USING (
    SELECT *
    FROM source_stream
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY business_key
        ORDER BY source_updated_at DESC, event_id DESC
    ) = 1
) AS s
ON t.business_key = s.business_key
WHEN MATCHED AND s.is_deleted THEN DELETE
WHEN MATCHED THEN UPDATE SET
    t.value = s.value,
    t.updated_at = s.source_updated_at
WHEN NOT MATCHED AND NOT s.is_deleted THEN
    INSERT (business_key, value, updated_at)
    VALUES (s.business_key, s.value, s.source_updated_at);
```

This is illustrative. Actual stream metadata columns, delete representation, ordering, and schema depend on the source and stream type. Multiple changes per key require an explicit business rule; “latest” must use a reliable source sequence/timestamp and stable tie-breaker.

### Failure and transaction boundaries

A key design question is whether stream consumption and target mutation occur in the same committed transaction. If the DML transaction fails and rolls back, its changes—including stream offset advancement associated with that transaction—are not committed. If the transaction commits, the offset advances. Avoid splitting consumption and application into separate non-atomic steps without a durable intermediate ledger.

Multiple consumers should use independent streams when each consumer needs its own offset. Do not assume one shared stream behaves like a fan-out queue where each consumer gets an independent copy.

### Evaluation

A strong candidate explains offset semantics, transaction boundaries, delete handling, deduplication, and reconciliation. “Streams are Kafka topics” is a red flag.

<a id="q-sf-sem-001"></a>

## Q-SF-SEM-001 — Query Semi-Structured JSON Data

[Back to question](../questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-sem-001)

### Example

```sql
SELECT
    payload:customer:id::NUMBER AS customer_id,
    payload:customer:name::STRING AS customer_name,
    item.value:sku::STRING AS sku,
    item.value:quantity::NUMBER AS quantity
FROM raw_events,
LATERAL FLATTEN(INPUT => payload:items) AS item;
```

Path expressions access nested fields. Explicit casts make the target type visible, but malformed values can fail or become NULL depending on the conversion function and expression used. Validate types and malformed records deliberately.

### Cardinality and missing data

FLATTEN turns array elements into rows. A record with three items produces three rows. Flattening two independent arrays in the same row source can create a Cartesian multiplication if their relationship is not modeled explicitly.

Missing JSON paths and explicit JSON null are not identical concepts. Use inspection functions and explicit validation to distinguish absent fields, null values, and type mismatches when business rules depend on them.

Frequently filtered/joined fields may deserve typed relational columns or curated projections. Keep the raw payload when auditability and schema evolution matter.

### Evaluation

Strong candidates explain row multiplication, optional paths, casting failures, and schema drift—not only path syntax.

<a id="q-sf-ops-001"></a>

## Q-SF-OPS-001 — Investigate a Slow or Expensive Snowflake Query

[Back to question](../questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-ops-001)

### Investigation sequence

1. Compare query text, parameters, warehouse, role, and workload period with a known-good run.
2. Inspect Query Profile for scan volume/pruning, join output cardinality, expensive operators, spill, and time distribution.
3. Check query history for queueing, compilation, execution, warehouse load, and concurrency.
4. Compare data volume and distribution, not just row counts.
5. Form one hypothesis and change one variable at a time.
6. Measure runtime, bytes scanned, spill, credits, and impact on concurrent workloads.

Scaling a warehouse can help when compute or memory is insufficient, but it does not repair a poor join, exploding cardinality, or ineffective pruning. Multi-cluster warehouses primarily address concurrency/queueing; they do not automatically make one query's plan more efficient.

### Evaluation

A strong answer uses measured evidence, distinguishes scan/compute/queueing, and reports both latency and cost. Avoid simplistic “always use a larger warehouse” advice.
