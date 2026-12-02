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

---

## Progressive follow-up answers

This combined answer file contains six question IDs. The sections below preserve the exact question order and numbering in the [question collection](../questions/01-snowflake-architecture-ingestion-and-cdc.md).

<a id="q-sf-arch-001-follow-ups"></a>

### Q-SF-ARCH-001 — Follow-up answers

1. **Pruning evidence:** In Query Profile, compare partitions scanned with total partitions and inspect scan rows/bytes and filter selectivity. A high scan fraction for a selective predicate suggests weak pruning, but first confirm the predicate, data distribution, and expected matching volume.
2. **EXPLAIN versus Query Profile:** EXPLAIN shows planned operators and estimated work before execution; Query Profile shows the executed operator graph and runtime statistics such as rows, bytes, timing, and spill. Use both: estimates form a hypothesis, runtime evidence tests it.
3. **Operator statistics:** Inspect table scan partitions/bytes/rows, join input/output rows and join type, aggregation/window volume, local/remote spill, operator time, and queue/compilation time. Large row growth at a join often indicates fan-out.
4. **Clustering trade-off:** Clustering can improve pruning for recurring selective filters on very large tables, but reclustering consumes credits and can increase storage/maintenance churn. Consider query frequency, scan reduction, table size, natural ordering, clustering depth, and workload lifetime before adopting it.
5. **Predicates and layout:** A selective predicate helps only when micro-partition metadata can exclude partitions. If values are scattered across most partitions, a selective logical filter can still scan broadly. Keep predicates direct and type-compatible; avoid unnecessary functions/casts on the filtered column.
6. **Pruning versus contention:** Poor pruning appears as excessive partitions/bytes scanned and high scan work. Resource contention appears as queueing or slower execution despite similar scan/operator work. Compare Query Profile, warehouse load/concurrency, queue time, and equivalent historical queries.
7. **Why indexes mislead:** Standard Snowflake tables use micro-partition metadata and pruning rather than user-managed B-tree indexes. Think in terms of data locality, clustering, partition metadata, and workload evidence—not index creation.

<a id="q-sf-ing-001-follow-ups"></a>

### Q-SF-ING-001 — Follow-up answers

1. **Estimate volume and throughput:** Establish row count, average and percentile row width, selected columns, compression, source query duration, extract format, network path, and target write rate. Benchmark representative slices end-to-end; derive throughput from measured bytes/second and rows/second, not row count alone.
2. **Choose parallelism safely:** Partition extraction on a stable, reasonably distributed key or range, measure skew, and cap concurrent writers. Coordinate with Oracle application owners on safe session/concurrency and target IO/redo limits; increase gradually while monitoring target latency and errors.
3. **Resource controls:** Snowflake warehouse size controls source query compute/concurrency; JDBC fetch size influences rows buffered per fetch; Spark partitions control parallel task count and memory/shuffle; Oracle batch size controls rows per write/commit. Tune them independently with bounded memory and backpressure.
4. **Ask for constraints, not admin access:** Request supported connection/driver details, safe concurrency, target maintenance windows, resource quotas, acceptable throughput, schema/key semantics, and error/rollback expectations. Avoid asking for DBA credentials, global configuration access, or unrestricted monitoring when workload-level limits suffice.
5. **Restart and reconciliation:** Assign a durable run/batch ID and deterministic source boundary; write to staging or a restartable partition; use target-side unique business keys/merge or replace semantics; record committed chunks; and reconcile counts/control totals. A retry after ambiguous commit must inspect target evidence before replaying.
6. **Throttle/stop signals:** Apply backpressure on rising target latency, lock waits, connection failures, resource pressure, repeated rejects, or reconciliation drift. Stop on correctness violations or unknown commit state; throttle before resource saturation.

<a id="q-sf-cdc-001-follow-ups"></a>

### Q-SF-CDC-001 — Follow-up answers

1. **What a Stream represents:** A Stream exposes change records relative to an offset on a supported source object; it is not a separately stored full copy of the source table. Its offset advances when a transaction that consumes the stream commits successfully.
2. **MERGE failure:** If the consuming transaction rolls back, the stream offset is not advanced by that failed transaction and the changes remain available for retry, subject to staleness/retention. Keep stream consumption and target mutation in one Snowflake transaction where possible.
3. **UPDATE representation:** A standard stream can expose update pairs as a DELETE-marked old row and an INSERT-marked new row, with METADATA$ISUPDATE identifying update-related records. Do not treat every DELETE action as a business delete; distinguish the old half of an update from a true delete using both metadata fields and the source key/version.
4. **Prove replay safety:** Inject failures before commit, during the transaction, and after commit but before the client records success. Verify that a retry sees either the original unconsumed changes or a committed target/offset state, never double-applies the same business effect. Use stable keys and deterministic MERGE logic.
5. **Multiple consumers:** A Stream has one offset; consumers that need independent progress should use separate Streams or another deliberate fan-out design. A consumer's committed read advances its own Stream, not another consumer's independent offset.
6. **Append-only/other CDC:** Use an append-only Stream when only inserts are relevant and update/delete tracking is not required. Choose another CDC source when the source system's log, ordering, retention, or cross-platform delivery contract is authoritative and Snowflake table streams do not meet it.
7. **Reconciliation:** Compare target state with a source snapshot or high-watermark-bounded source state using key counts, version/timestamp checks, delete state, and aggregate control totals. Track lag and stream staleness; provide a full-rebuild/backfill path.

<a id="q-sf-sem-001-follow-ups"></a>

### Q-SF-SEM-001 — Follow-up answers

1. **JSON, Avro, Parquet:** Load supported files through stages/file formats and COPY or other ingestion paths. JSON is commonly retained as VARIANT for flexible semi-structured access; Avro and Parquet have typed/schema-bearing structure and may be queried or loaded into relational columns depending on format and use case. Keep raw payloads for audit/reprocessing, then project stable, frequently used attributes into typed columns.
2. **Missing path versus JSON null:** A missing path has no value at that location; explicit JSON null is a present JSON null value. Snowflake SQL NULL is distinct again. Use path/type/IS_NULL_VALUE checks and test all three cases before applying COALESCE or casts.
3. **FLATTEN cardinality:** FLATTEN emits rows for array elements or object entries, expanding one input row into zero or more output rows. A parent with five array elements can produce five rows; downstream sums at parent grain can therefore multiply.
4. **Multiple arrays:** Flatten one array at a time and preserve parent keys/array indexes. Flattening two arrays independently in one FROM clause can create a Cartesian product (m × n rows). If elements are positionally paired, join by index; otherwise aggregate each array separately to its intended grain before combining.
5. **Project typed columns when:** A field is frequently filtered, joined, grouped, constrained, or used in BI; its type/meaning is stable; and repeated VARIANT path extraction/casting is costly or weakens data quality. Keep raw VARIANT for schema evolution and audit needs.
6. **Detect schema drift:** Profile key presence and types over time, compare against an expected schema contract, track unknown/new fields and cast failures, and quarantine incompatible records. Monitor null/missing rates and changes in nested array/object shape.

<a id="q-sf-ops-001-follow-ups"></a>

### Q-SF-OPS-001 — Follow-up answers

1. **Spill versus scan:** Scan volume appears in table-scan partitions/bytes and rows read. Spill is reported on operators that exceed available memory and use local or remote storage. A query can scan modest data yet spill on a large join/sort, or scan a lot without spilling.
2. **Scale up versus out:** Scale up for a single query that needs more compute/memory or benefits from greater parallel processing, after checking the plan. Scale out with a multi-cluster warehouse to handle concurrent queries/queueing. Multi-cluster does not make one expensive query intrinsically faster.
3. **Multi-cluster limits:** It can add clusters to handle concurrency and reduce queue time. It does not repair poor pruning, join explosion, inefficient SQL, or a single query's spill by itself; those require query/warehouse sizing investigation.
4. **Cost/performance arithmetic:** Compare elapsed time and credits for equivalent workload and cache conditions. Include warehouse size, auto-suspend/resume, concurrency, retries, serverless services, and cost per successful unit of work. A faster query is not automatically cheaper.
5. **Prove tuning benefit:** Run controlled A/B tests on representative data, preserve result correctness, compare repeated trials with cache state understood, and capture partitions/bytes scanned, operator rows, spill, queue time, elapsed time, and credits. Compare total workload cost, not one cherry-picked run.

<a id="q-sf-proc-001-follow-ups"></a>

### Q-SF-PROC-001 — Follow-up answers

1. **Supported languages:** Snowflake stored procedures support Snowflake Scripting (SQL), JavaScript, Java, Python, and Scala handler implementations subject to language/runtime and package support. Choose Snowflake Scripting for SQL-centric transactional work, JavaScript for supported procedural logic, and Python/Java/Scala when their libraries or programming model materially help. Verify supported runtime versions and package constraints at deployment time.
2. **Choose the abstraction:** Use a SQL UDF for reusable expression logic, a stored procedure for multi-step procedural operations/transactions, a Task for scheduled or triggered execution, Snowpark for relational transformations expressed through DataFrame APIs, and external orchestration for cross-system dependencies, approvals, or centralized workflow management.
3. **Owner's versus caller's rights:** Owner's rights execute with procedure-owner privileges and can delegate controlled operations; caller's rights use caller privileges. A broadly privileged owner's-rights procedure accepting arbitrary identifiers/SQL can become a privilege-escalation endpoint. Restrict allowed objects/actions, validate identifiers, use least privilege, and consider references/restricted caller's rights where appropriate.
4. **Transaction scope:** A transaction cannot begin outside a procedure and be committed inside it, or begin inside and be completed by its caller. A procedure must complete transactions it starts within its own scope; nested procedure calls do not create ordinary nested savepoints. DDL may implicitly commit. Keep BEGIN/COMMIT/ROLLBACK in one scope and test the exact call chain.
5. **Safe dynamic SQL:** Bind data values using supported bind mechanisms. Identifiers cannot generally be value-bound; validate them against an allow-list and use identifier-safe APIs/quoting. Never concatenate untrusted values or accept arbitrary SQL merely because metadata supplied it.
6. **Testing:** Cover success, expected/unexpected SQL errors, rollback, invalid identifiers, insufficient grants under both rights modes, duplicate input, concurrent calls, and client disconnect after commit. Integration tests are required for Snowflake transaction and privilege behavior; local tests can cover validation and orchestration logic.
7. **Per-row loop redesign:** Push set-based filtering, joins, aggregation, and MERGE into SQL/Snowpark relational operations. Batch unavoidable external calls, use bulk APIs, and measure. A row-at-a-time SQL loop adds statement overhead and sacrifices optimizer opportunities.

