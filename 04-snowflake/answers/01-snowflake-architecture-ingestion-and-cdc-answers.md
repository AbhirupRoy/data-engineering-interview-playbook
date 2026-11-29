# Snowflake Architecture, Ingestion, and CDC — Detailed Answers

<a id="q-sf-arch-001"></a>

## Q-SF-ARCH-001 — Explain Snowflake Query Execution and Micro-Partition Pruning

[Back to question](../questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-arch-001)

### Micro-partitions and pruning

Snowflake stores table data in immutable micro-partitions and maintains metadata about value ranges and other properties. During query planning/execution, predicates can eliminate micro-partitions whose metadata proves they cannot contain qualifying values. This is pruning.

Poor pruning means many partitions must be scanned even though the result is selective. Causes include predicates that do not align with data organization, broad ranges, expressions that prevent effective pruning in some cases, or data loaded in an unhelpful order.

### EXPLAIN versus Query Profile

EXPLAIN describes the plan Snowflake generates without executing the query. It is useful for inspecting planned operators and access paths before running the query, but it does not provide actual runtime measurements or prove how many rows each operator processed. For example:

~~~sql
EXPLAIN USING TABULAR
SELECT customer_id, SUM(order_total)
FROM analytics.orders
WHERE order_date >= DATEADD(day, -30, CURRENT_DATE())
GROUP BY customer_id;
~~~

After executing the query, inspect its Query Profile in Snowsight (Monitoring → Query History → query ID → Query Profile). The profile exposes the executed operator graph and runtime statistics. Inspect scan partitions/bytes, rows entering and leaving operators, join output cardinality, local/remote spill, operator time, and queueing/warehouse load in query history. GET_QUERY_OPERATOR_STATS can also expose operator statistics programmatically for supported recent queries.

Treat the plan as a hypothesis and the executed profile as evidence. A plan alone cannot tell you whether the warehouse queued, spilled, or processed an unexpectedly large intermediate result.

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

### Stream row semantics and failure boundaries

A standard table stream exposes source columns plus METADATA$ACTION, METADATA$ISUPDATE, and METADATA$ROW_ID. An UPDATE is represented as a DELETE image and an INSERT image with METADATA$ISUPDATE = TRUE; a true DELETE has METADATA$ACTION = 'DELETE' and METADATA$ISUPDATE = FALSE. Do not translate every DELETE action into a business delete: doing so would delete rows that are merely the before-image of an update. The stream is a change delta between offsets, not a durable event log of every intermediate application event.

A consumer applying current-state CDC must define how to reduce multiple changes for a business key, how to identify true deletes, and which source sequence/tie-breaker establishes order. The exact transformation depends on whether the source is a table stream, append-only stream, view stream, or an externally supplied event feed.

A key design question is whether stream consumption and target mutation occur in the same committed transaction. If the DML transaction fails and rolls back, its changes—including stream offset advancement associated with that transaction—are not committed. If the transaction commits, the offset advances. Avoid splitting consumption and application into separate non-atomic steps without a durable intermediate ledger.

Multiple consumers should use independent streams when each consumer needs its own offset. Do not assume one shared stream behaves like a fan-out queue where each consumer gets an independent copy. Also monitor staleness: if a stream is not consumed within the source object's retention window, its offset can become stale and require reinitialization/reconciliation.

A task retry is not itself an exactly-once guarantee. Make the source boundary, deduplication order, target mutation, and audit evidence deterministic. For a multi-statement apply plus ledger update, deliberately define the transaction scope and ensure both are committed together when they must be atomic.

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

Frequently filtered/joined fields may deserve typed relational columns or curated projections. Keep the raw payload when auditability and schema evolution matter. Validate casts explicitly (for example, TRY_TO_NUMBER plus a rejected-record path) rather than silently converting malformed values to NULL. Track schema versions or observed field/type changes and decide whether unknown fields are accepted, quarantined, or rejected.

Parquet and Avro are typed, schema-bearing formats; they are not simply JSON text files. Inspect inferred types and nested structures before assuming every field can be represented identically in VARIANT. Snowflake's structured OBJECT/ARRAY/MAP types and schema-evolution options can be useful where supported, but they have different type-enforcement and compatibility behavior from flexible VARIANT storage.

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


<a id="q-sf-proc-001"></a>

## Q-SF-PROC-001 — Design and Choose Snowflake Stored Procedures

[Back to question](../questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-proc-001)

### 1. Correct the language misconception

Snowflake stored procedures are not JavaScript-only. Current supported handler languages include:

- **Snowflake Scripting (SQL):** a natural choice for SQL-centric control flow, variables, branching, loops, exception handling, and SQL execution close to the data.
- **JavaScript:** executes procedural logic through Snowflake's JavaScript stored-procedure API, including issuing SQL statements and consuming result sets. It is useful in established JavaScript procedure estates, but it is not the only option.
- **Python (Snowpark):** useful when Python libraries and Python-oriented logic are valuable. The handler runs in Snowflake's managed procedure environment; it is not equivalent to an unrestricted Python process on a VM.
- **Java and Scala (Snowpark):** useful for JVM/Snowpark ecosystems and packaged application logic.

The correct choice depends on the work, dependency requirements, team skills, deployment model, and runtime constraints. Do not choose a language merely because it is familiar.

### 2. Procedure versus function versus task versus external orchestration

A stored procedure is appropriate for imperative workflows: validate inputs, execute multiple SQL statements, manage explicit control flow, handle errors, and return a status/result.

A UDF is intended to compute and return a value as part of a SQL expression; it is not a substitute for a multi-statement workflow with side effects. A Task schedules work and can call SQL or a procedure; it is a scheduling/orchestration primitive, not a procedural language. External orchestration is usually preferable when the workflow must coordinate APIs, multiple databases, object storage, human approvals, or an organization's cross-platform retry and deployment controls.

Prefer set-based SQL over row-by-row loops. A procedure that issues one statement per record usually creates avoidable statement overhead and poor scalability. Let SQL process sets; use procedural code to coordinate meaningful steps.

### 3. Minimal SQL Scripting example

This example demonstrates input validation, a transaction, and exception propagation. It assumes the target and audit tables already exist and that the caller has the necessary privileges.

~~~sql
CREATE OR REPLACE PROCEDURE apply_customer_batch(p_batch_id STRING)
RETURNS STRING
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_rows NUMBER DEFAULT 0;
    v_transaction_started BOOLEAN DEFAULT FALSE;
    e_invalid_batch EXCEPTION (-20001, 'batch_id is required');
BEGIN
    IF (p_batch_id IS NULL OR TRIM(p_batch_id) = '') THEN
        RAISE e_invalid_batch;
    END IF;

    BEGIN TRANSACTION;
    v_transaction_started := TRUE;

    MERGE INTO curated.customer AS tgt
    USING (
        SELECT customer_id, customer_name, source_version, event_id
        FROM staging.customer_batch
        WHERE batch_id = :p_batch_id
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY source_version DESC, event_id DESC
        ) = 1
    ) AS src
      ON tgt.customer_id = src.customer_id
    WHEN MATCHED AND (
        src.source_version > tgt.source_version
        OR (
            src.source_version = tgt.source_version
            AND src.event_id > tgt.last_event_id
        )
    ) THEN UPDATE SET
        customer_name = src.customer_name,
        source_version = src.source_version,
        last_event_id = src.event_id
    WHEN NOT MATCHED THEN INSERT
        (customer_id, customer_name, source_version, last_event_id)
        VALUES (
            src.customer_id, src.customer_name,
            src.source_version, src.event_id
        );

    v_rows := SQLROWCOUNT;

    INSERT INTO ops.batch_audit(batch_id, status, affected_rows, completed_at)
    VALUES (:p_batch_id, 'APPLIED', :v_rows, CURRENT_TIMESTAMP());

    COMMIT;
    v_transaction_started := FALSE;
    RETURN 'APPLIED: ' || v_rows || ' rows';

EXCEPTION
    WHEN OTHER THEN
        IF (v_transaction_started) THEN
            ROLLBACK;
            v_transaction_started := FALSE;
        END IF;
        RAISE;
END;
$$;
~~~

This is a teaching example, not a complete production framework. It assumes the target stores `last_event_id` and that the lexicographic pair `(source_version, event_id)` defines a stable, unique order for each `customer_id`; validate non-NULL values and conflicting payloads before the MERGE, and quarantine invalid rows rather than silently filtering them. If event_id is not a meaningful ordering field, require a strictly increasing unique source_version and reject ties instead. The source batch must also be complete and validated. The version predicate prevents an older replay from regressing the target. The audit design must distinguish an attempted batch from an applied batch and support reconciliation after an ambiguous client disconnect. The custom exception and guarded rollback illustrate Snowflake Scripting's declared-exception and transaction-scope model; validate the full procedure against the target Snowflake release before adopting it in production.

### 4. Rights are part of the API contract

- **Owner's rights** (the default) execute mostly with the procedure owner's privileges. This supports controlled delegation, but can expose powerful operations if the procedure accepts arbitrary object names or SQL.
- **Caller's rights** execute with the caller's privileges and are appropriate when the procedure should not exceed the caller's access.
- **Restricted caller's rights** provide a constrained caller-rights model for supported scenarios, allowing the procedure owner to limit which caller privileges can be used.
- These modes are mutually exclusive for a procedure. They are not a replacement for a carefully designed role model.

Use least privilege, validate allowed operations and object scope, and avoid turning a privileged owner's-rights procedure into a generic arbitrary-SQL endpoint. Where appropriate, use references to constrain which objects are accessed.

### 5. Dynamic SQL and error handling

Bind values rather than concatenating user-provided values into SQL text. Identifiers (database, schema, table, and column names) generally cannot be treated as ordinary value binds; validate them against an allow-list and use the language's identifier-safe facilities where available.

Handle expected business conditions explicitly and allow unexpected errors to fail visibly. Return structured error/status information only when the caller can act on it; do not swallow errors and report success. Capture query IDs and diagnostic context where practical, while excluding secrets and sensitive payloads from logs.

### 6. Transaction boundaries are not nested-transaction magic

Stored procedures are not automatically atomic: a failure in one statement does not by itself guarantee that all earlier successful statements are rolled back. Use an explicit transaction when a group of DML statements must commit or roll back as one unit. Transaction scope has important rules:

- A transaction can be entirely inside a procedure or a procedure can execute entirely inside a transaction opened by its caller.
- A transaction cannot be started outside a procedure and completed inside it, or started inside and completed after returning from it.
- A transaction started in one procedure cannot be committed or rolled back by another procedure.
- Scoped transactions in nested procedure calls are separate transactions, not ordinary nested savepoints.
- DDL and other statements that implicitly commit can conflict with an active transaction in another scope.

Pair each BEGIN with its COMMIT or ROLLBACK in the same scope. Do not assume that a procedure call makes several external systems atomic. A Python audit write, for example, is not automatically part of a Snowflake transaction.

### 7. Testing and operational design

Test at several levels:

- **Unit/logic tests:** input validation, branching, deterministic deduplication, and returned status.
- **Snowflake integration tests:** actual SQL behavior, transaction rollback, stream consumption where relevant, data types, and procedure rights.
- **Negative tests:** missing batch, duplicate source keys, malformed values, missing grants, invalid identifiers, and injected SQL strings.
- **Concurrency tests:** two invocations for the same batch, overlapping keys, and lock/contention behavior.
- **Recovery tests:** procedure commits but client loses the response; retry must inspect durable batch evidence instead of assuming failure.

Record procedure version, batch/run ID, caller/role, query IDs, start/end times, row counts, status, and error class. Make the procedure's retry contract explicit.

### 8. Evaluation signals

- **Weak:** Claims JavaScript is mandatory, treats procedures as unrestricted server scripts, or assumes nested transactions/savepoints behave like another RDBMS.
- **Competent:** Knows multiple languages, basic rights modes, and exception handling.
- **Strong:** Chooses the abstraction based on execution needs, explains rights and transaction scope, uses set-based SQL, and tests failure/replay behavior.
- **Exceptional:** Designs a narrow privilege boundary, safe dynamic SQL, deployment/version strategy, observability, concurrency behavior, and reconciliation for ambiguous outcomes.

**Red flags:** arbitrary SQL through metadata; owner's-rights procedures with broad privileges and no allow-list; per-row SQL loops; swallowed exceptions; claiming cross-system atomicity.

### 9. Authoritative references

- [Stored procedures overview and supported languages](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-overview)
- [CREATE PROCEDURE reference](https://docs.snowflake.com/en/sql-reference/sql/create-procedure)
- [Caller's rights and owner's rights](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-rights)
- [Transactions and stored procedures](https://docs.snowflake.com/en/sql-reference/transactions)
- [Streams and change metadata](https://docs.snowflake.com/en/user-guide/streams-intro)
- [Stream staleness and retention](https://docs.snowflake.com/en/user-guide/streams-intro#data-retention-period-and-staleness)
- [Query Profile](https://docs.snowflake.com/en/user-guide/ui-query-profile)
- [EXPLAIN](https://docs.snowflake.com/en/sql-reference/sql/explain)
- [Loading data with schema detection and evolution](https://docs.snowflake.com/en/user-guide/data-load-schema-evolution)
