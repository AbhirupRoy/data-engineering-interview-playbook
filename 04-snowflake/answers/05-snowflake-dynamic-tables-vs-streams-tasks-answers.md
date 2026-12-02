# Snowflake Dynamic Tables, Streams, and Tasks — Detailed Answers

<a id="q-sf-dt-001"></a>

## Q-SF-DT-001 — Design Incremental Transformation Pipelines with Dynamic Tables, Streams, and Tasks

[Back to question](../questions/05-snowflake-dynamic-tables-vs-streams-tasks.md#q-sf-dt-001)

### 1. What this question is testing

This question tests whether the candidate can choose a transformation and orchestration model based on semantics, not product familiarity.

- **Dynamic Tables** are declarative, materialized results of a SELECT definition. Snowflake tracks dependencies and refreshes the result to pursue a target freshness lag.
- **Streams** expose change records between transactional offsets on a source object. They are a CDC mechanism, not a queue containing a separately copied payload.
- **Tasks** schedule or trigger SQL and stored-procedure work. They provide procedural orchestration, and can use serverless or warehouse compute.

These features overlap, and they can be combined. The right design may use Dynamic Tables for declarative relational transformations, then a Stream on an incrementally refreshed Dynamic Table to trigger procedural side effects.

A strong answer distinguishes current-state transformations from event-history requirements, declarative SQL from imperative logic, freshness goals from guarantees, and database transaction commits from external side effects.

### 2. Architecture decision for the scenario

A reasonable design is:

1. Land immutable source CDC events in a raw table, retaining source event ID, business key, source sequence/version, operation, event time, ingestion time, and payload.
2. Validate and normalize events into a typed, deduplicated relation. Use a Dynamic Table if the transformation is expressible in its supported SELECT model and a freshness target is appropriate.
3. Maintain current order state with deterministic ordering by source sequence/version. A Dynamic Table is suitable if its query can express the intended current-state result and the chosen refresh mode supports it. If complex MERGE, procedural rules, or exact event-by-event application semantics are required, use a Stream and Task pipeline instead.
4. Maintain the compliance history from the immutable raw event log or a separately consumed CDC Stream. Do not assume a current-state Dynamic Table retains every intermediate event.
5. Use a Stream on the completed-order relation or another durable outbox table to drive a triggered Task. The task writes notification intents to an outbox transactionally; a separate worker calls the external API with an idempotency key and records the result.
6. Define reconciliation between source offsets/event IDs, raw landing, current state, history, and notification delivery.

The design separates relational transformation from procedural effects and retains a replayable source of truth.

### 3. Dynamic Tables: declarative materialization

A Dynamic Table stores the result of a SELECT query and keeps it updated as its base objects change. Snowflake infers the dependency graph and schedules refreshes. Unlike a view, a Dynamic Table stores data. Unlike a materialized view, it supports multi-table transformation pipelines and broader relational query patterns.

Illustrative DDL:

~~~sql
CREATE OR ALTER DYNAMIC TABLE ANALYTICS.CLEAN_ORDERS
  TARGET_LAG = '5 minutes'
  WAREHOUSE = TRANSFORM_WH
  REFRESH_MODE = INCREMENTAL
AS
SELECT
    ORDER_ID,
    CUSTOMER_ID,
    ORDER_TS,
    ORDER_STATUS,
    ORDER_TOTAL
FROM RAW.ORDER_CURRENT
WHERE ORDER_ID IS NOT NULL;
~~~

This example assumes the base table already represents current order state. It does not solve source event ordering or CDC deduplication by itself. The upstream ingestion process must define those semantics.

A second Dynamic Table can aggregate the cleaned result:

~~~sql
CREATE OR ALTER DYNAMIC TABLE ANALYTICS.CUSTOMER_DAILY_ORDERS
  TARGET_LAG = '15 minutes'
  WAREHOUSE = TRANSFORM_WH
  REFRESH_MODE = ADAPTIVE
AS
SELECT
    CUSTOMER_ID,
    TO_DATE(ORDER_TS) AS ORDER_DATE,
    COUNT(*) AS ORDER_COUNT,
    SUM(ORDER_TOTAL) AS ORDER_AMOUNT
FROM ANALYTICS.CLEAN_ORDERS
WHERE ORDER_STATUS = 'COMPLETED'
GROUP BY CUSTOMER_ID, TO_DATE(ORDER_TS);
~~~

The actual query must be checked against the current incremental-refresh support matrix. A syntactically valid SELECT does not guarantee that an explicit INCREMENTAL or ADAPTIVE definition can be created.

### 4. TARGET_LAG is a freshness target, not a schedule or SLA

`TARGET_LAG = '15 minutes'` means Snowflake attempts to keep the materialized result within 15 minutes of changes at the root base tables. It does not mean the table refreshes exactly every 15 minutes, nor does it guarantee that queries always see data no older than 15 minutes.

The minimum target lag is currently one minute. Actual lag can exceed the configured target because of refresh duration, warehouse availability/size, data volume, query complexity, dependency depth, and upstream failures. A system with a hard contractual freshness bound needs alerting, capacity planning, and an explicit fallback or escalation path; setting a smaller target is not a guarantee.

In a pipeline, target lag is measured relative to the root base tables, not merely the immediately upstream Dynamic Table. Snowflake coordinates refreshes in dependency order and maintains a consistent point-in-time view across the pipeline refresh.

`TARGET_LAG = DOWNSTREAM` is useful for intermediate Dynamic Tables that should refresh only when downstream consumers need fresh data. A leaf table consumed directly by dashboards or applications needs an explicit target lag. A DOWNSTREAM table with no downstream consumer does not refresh automatically and can remain stale.

### 5. Refresh modes and production choices

| Mode | Behavior | Suitable use |
|---|---|---|
| INCREMENTAL | Processes changes since the prior refresh, when the definition supports incrementalization | Compatible queries with relatively small change volumes |
| FULL | Recomputes the complete result | Unsupported incremental operators or workloads where full recomputation is preferable |
| ADAPTIVE | Uses incremental refresh and can reinitialize when Snowflake determines a full reinitialization is more efficient | Incrementalizable definitions with occasional large upstream changes |
| AUTO | Evaluates the definition at creation and resolves to ADAPTIVE or FULL; the resolved choice is locked | Exploration, followed by explicit production configuration |

For new production definitions, prefer an explicit mode after validating the query and expected workload. Current Snowflake guidance recommends ADAPTIVE for incrementalizable workloads. AUTO is not a runtime optimizer that freely switches modes on every refresh: it resolves at creation. Check the actual mode and reason:

~~~sql
SHOW DYNAMIC TABLES LIKE 'CLEAN_ORDERS'
  IN SCHEMA ANALYTICS;

-- Inspect the returned refresh_mode and refresh_mode_reason columns.
~~~

Use the documented supported-query reference to check joins, aggregations, window functions, set operations, UDFs, and other constructs. If an explicit INCREMENTAL/ADAPTIVE definition fails at creation, decide whether to rewrite the transformation, split the pipeline, use FULL, or move procedural logic to Streams/Tasks. Do not hide an unexpected full refresh behind an unverified AUTO setting.

A change in upstream definitions or table properties can also affect refresh behavior. Treat query compatibility as something to validate during deployment, not only during initial creation.

### 6. Dynamic Tables versus Streams and Tasks

| Requirement | Dynamic Tables | Streams and Tasks |
|---|---|---|
| Declarative SQL transformation | Strong fit | Possible, but developer defines orchestration |
| Multi-step relational pipeline | Snowflake infers dependency graph | Task graph and explicit dependencies |
| Procedural IF/ELSE, loops, stored procedures | Not in Dynamic Table SELECT definition | Strong fit |
| Custom MERGE/upsert logic | Not arbitrary DML in the definition | Strong fit |
| External API calls or notifications | Not directly; no side effects in SELECT | Task can call a stored procedure/integration |
| Multiple writes in one transaction | Each Dynamic Table produces one output | A task procedure can coordinate transactional DML |
| Target freshness | Best-effort target lag; minimum one minute | Task schedules/triggers; actual runtime and queueing still matter |
| Explicit CDC consumption point | Not exposed as a user-managed stream offset | Stream offset is explicit and advances on committed DML consumption |
| Complex custom recovery | Reinitialize/recreate/backfill as appropriate | Replay and checkpoint design are explicit |

A materialized view is another option when the objective is query acceleration for a supported single-table query, rather than a multi-step transformation pipeline.

The choice is not an absolute either/or. Use Dynamic Tables for declarative relational transformations and Streams/Tasks for imperative processing, custom DML, external side effects, or explicit consumer control.

### 7. Dynamic Table refresh failures and operational recovery

Start by identifying whether the problem is local or inherited from an upstream dependency.

- Use `SHOW DYNAMIC TABLES` to inspect scheduling state, refresh mode, warehouse, and last data timestamp.
- Use `INFORMATION_SCHEMA.DYNAMIC_TABLES()` to inspect fleet health and lag metrics.
- Use `INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY()` for per-refresh state, error, action, duration, and trigger.
- Use `INFORMATION_SCHEMA.DYNAMIC_TABLE_GRAPH_HISTORY()` or Snowsight to inspect pipeline topology.
- Use the Account Usage refresh history view for longer-term trends; it has greater latency than Information Schema.

Example:

~~~sql
SELECT
    NAME,
    STATE,
    STATE_CODE,
    STATE_MESSAGE,
    REFRESH_ACTION,
    REFRESH_TRIGGER,
    DATA_TIMESTAMP,
    REFRESH_START_TIME,
    REFRESH_END_TIME
FROM TABLE(
    INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
        NAME_PREFIX => 'MY_DB.ANALYTICS',
        ERROR_ONLY => TRUE
    )
)
ORDER BY DATA_TIMESTAMP DESC;
~~~

A downstream table may report UPSTREAM_FAILED because an upstream Dynamic Table failed. Fix the root failure before repeatedly refreshing downstream objects.

A particularly important recovery case occurs when a Dynamic Table is suspended long enough that the required base-table change history is no longer available under the source retention settings. Incremental refresh can fail because the historical change data needed to calculate the delta has expired. Capture the definition with GET_DDL, understand the impact on downstream dependencies, then recreate or use a documented backfill/seed approach. Recreating a Dynamic Table can cause downstream reinitialization and a significant compute spike; test this path and estimate cost before using it in production.

Do not assume that a manual multi-table refresh is atomic. If some tables refresh successfully and another fails, successful refreshes remain committed. Inspect refresh history and retry only the failed portion.

### 8. Streams: a transactional offset, not a copied queue

A Stream records an offset on a source object and exposes the row-level changes between that offset and the current transactional version. It does not store a separate copy of all changed rows. It relies on source-table change tracking and retained table history.

For a standard stream, an UPDATE is represented as a DELETE and INSERT pair with `METADATA$ISUPDATE = TRUE`. A DELETE has `METADATA$ACTION = 'DELETE'` and `METADATA$ISUPDATE = FALSE`. A row inserted and then deleted between offsets may disappear from the net delta. This matters when the requirement is an immutable audit of every source event: a standard Stream is a table-delta mechanism, not necessarily a complete event log.

A stream advances only when change data is consumed in a DML transaction (including applicable CTAS/COPY operations) and that transaction commits. A plain SELECT from a Stream does not advance its offset. If the consuming transaction rolls back, the offset does not advance, so the changes can be read again.

This allows target DML and stream consumption to participate in the same transaction:

~~~sql
BEGIN;

MERGE INTO ANALYTICS.ORDER_CURRENT AS target
USING (
    SELECT
        ORDER_ID,
        CUSTOMER_ID,
        ORDER_TS,
        ORDER_STATUS,
        ORDER_TOTAL,
        METADATA$ACTION,
        METADATA$ISUPDATE
    FROM RAW.ORDER_CDC_STREAM
) AS source
ON target.ORDER_ID = source.ORDER_ID
WHEN MATCHED
     AND source.METADATA$ACTION = 'DELETE'
     AND source.METADATA$ISUPDATE = FALSE
  THEN DELETE
WHEN MATCHED
     AND source.METADATA$ACTION = 'INSERT'
  THEN UPDATE SET
       CUSTOMER_ID = source.CUSTOMER_ID,
       ORDER_TS = source.ORDER_TS,
       ORDER_STATUS = source.ORDER_STATUS,
       ORDER_TOTAL = source.ORDER_TOTAL
WHEN NOT MATCHED
     AND source.METADATA$ACTION = 'INSERT'
  THEN INSERT (
       ORDER_ID, CUSTOMER_ID, ORDER_TS, ORDER_STATUS, ORDER_TOTAL
  )
  VALUES (
       source.ORDER_ID, source.CUSTOMER_ID, source.ORDER_TS,
       source.ORDER_STATUS, source.ORDER_TOTAL
  );

COMMIT;
~~~

This is an illustrative shape, not a complete CDC implementation. Before using it, deduplicate the source to one deterministic action per business key, define source ordering/version rules, and test the exact stream row patterns. Multiple source rows matching one target key can make MERGE ambiguous or fail, and event ordering cannot be inferred from stream row order.

The important recovery property is that a failed transaction does not consume the Stream offset. The task can retry the same change set, provided the target mutation and consumption are correctly scoped in the same transaction.

### 9. Stream types, staleness, and multiple consumers

- **Standard Stream:** Tracks inserts, updates, and deletes, returning a net row-level delta.
- **Append-only Stream:** Tracks inserts only. It does not capture updates, deletes, or truncates; it can be more efficient for insert-only ELT.
- **Insert-only Stream:** Applies to supported external/Iceberg object types and has different semantics from a standard delta stream.

A Stream can become stale when its offset falls outside the source object's retained change history. Monitor `STALE_AFTER` with SHOW STREAMS or DESCRIBE STREAM. Consume changes within the retention window, and plan for a reinitialization/reconciliation if the stream becomes stale. SYSTEM$STREAM_HAS_DATA can help keep an empty stream from becoming stale when it returns FALSE, but it is not a substitute for consuming actual pending changes.

Create a separate Stream for each independent consumer. If two tasks share one Stream, the first committed consumer advances the offset; the second does not receive the same delta. Streams are lightweight offset objects, so separate consumer streams are generally the correct isolation boundary.

### 10. Tasks: scheduled and triggered procedural orchestration

A scheduled Task runs according to a schedule. A triggered Task can use `WHEN SYSTEM$STREAM_HAS_DATA(...)` to run when a Stream has data. Tasks can use a user-managed warehouse or Snowflake-managed serverless compute, depending on configuration and workload.

Example:

~~~sql
CREATE OR REPLACE TASK ANALYTICS.APPLY_ORDER_CDC
  WAREHOUSE = TRANSFORM_WH
  WHEN SYSTEM$STREAM_HAS_DATA('RAW.ORDER_CDC_STREAM')
AS
  MERGE INTO ANALYTICS.ORDER_CURRENT AS target
  USING (
      SELECT ORDER_ID, CUSTOMER_ID, ORDER_TS, ORDER_STATUS,
             ORDER_TOTAL, METADATA$ACTION, METADATA$ISUPDATE
      FROM RAW.ORDER_CDC_STREAM
  ) AS source
  ON target.ORDER_ID = source.ORDER_ID
  WHEN MATCHED AND source.METADATA$ACTION = 'DELETE'
       AND source.METADATA$ISUPDATE = FALSE THEN DELETE
  WHEN MATCHED AND source.METADATA$ACTION = 'INSERT' THEN UPDATE
       SET ORDER_STATUS = source.ORDER_STATUS,
           ORDER_TOTAL = source.ORDER_TOTAL
  WHEN NOT MATCHED AND source.METADATA$ACTION = 'INSERT' THEN
       INSERT (ORDER_ID, CUSTOMER_ID, ORDER_TS, ORDER_STATUS, ORDER_TOTAL)
       VALUES (source.ORDER_ID, source.CUSTOMER_ID, source.ORDER_TS,
               source.ORDER_STATUS, source.ORDER_TOTAL);
~~~

Resume the Task after validating its definition and privileges. Triggered tasks are not a promise of immediate execution; scheduling, warehouse availability, task graph dependencies, and execution time all affect end-to-end latency. A task that runs longer than expected or fails needs operational monitoring and retry policy.

Task auto-retry is configurable and disabled by default. Retries are safe only if the SQL/procedure is transactionally correct and external side effects are idempotent. Task history, error notifications, and task graph monitoring are part of the production design.

### 11. Hybrid pattern: Dynamic Table to Stream to Task

A Stream on a Dynamic Table requires the Dynamic Table to use incremental refresh; a FULL-refresh Dynamic Table is not supported because it replaces its output rather than exposing incremental change history. If REFRESH_MODE is AUTO, inspect the resolved mode with SHOW DYNAMIC TABLES rather than assuming it is incremental. ADAPTIVE uses incremental refresh by default but can reinitialize after large upstream changes, so downstream consumers must tolerate and reconcile a potentially much larger change set. Validate the selected mode and reinitialization behavior in a controlled environment before production.

This hybrid pattern is useful when a declarative Dynamic Table computes a cleaned or enriched relation, but the next step requires imperative behavior:

`Base tables → Dynamic Table → Stream → Triggered Task → Procedural target/action`

For example, the Dynamic Table can select completed high-value orders. A Stream on it can trigger a Task that writes notification intents to a durable outbox table. The external API call should happen outside the Snowflake transaction or through a supported integration mechanism with explicit retry/idempotency behavior.

### 12. External side effects and the outbox pattern

A database transaction cannot atomically commit a Snowflake table change and guarantee that an arbitrary external HTTP endpoint received a notification. Consider this failure:

1. Task calls external API.
2. API accepts notification.
3. Network response is lost.
4. Task reports failure and retries.
5. The same notification is sent again.

The opposite ordering is also unsafe: mark the notification sent in Snowflake, then crash before making the HTTP request; the notification is lost.

Use a transactional outbox:

- In one Snowflake transaction, apply the data change and insert an outbox row with a stable event/idempotency key.
- A separate dispatcher reads pending outbox rows and calls the external service.
- Send the stable idempotency key to the receiving API when supported.
- Record attempt count, response, and terminal state.
- Retry transient failures with bounded backoff; quarantine permanent failures.
- Reconcile pending/failed outbox entries and the receiver's accepted event IDs.

The receiver must support idempotency, or the integration must accept at-least-once delivery and deduplicate by event ID. A Task retry setting alone does not provide exactly-once external effects.

### 13. Monitoring freshness, failures, and cost

Monitor both the configured target and actual performance:

- `SHOW DYNAMIC TABLES`: current scheduling state, resolved refresh mode, warehouse, last data timestamp.
- `INFORMATION_SCHEMA.DYNAMIC_TABLES()`: current lag, target lag, time-within-target ratio, last refresh outcome.
- `INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY()`: refresh state, error, action (incremental/full/reinitialize/no data), trigger, duration, rows changed.
- `DYNAMIC_TABLE_REFRESH_HISTORY` Account Usage view: longer-term trends (with data latency).
- Task history and event-table alerts: task failures, retries, runtime, and notifications.
- Stream `STALE_AFTER` and pending change volume: consumer health and retention risk.

A high no-data refresh percentage can still incur cost when upstream changes cause refresh work but no rows change in the final result. Consider a longer target lag or DOWNSTREAM for intermediate tables. A frequent REINITIALIZE action may indicate bulk upstream changes or an inefficient incremental strategy. TRUNCATE followed by COPY INTO can create large delete/insert change volumes; choose upstream load patterns with downstream incrementalization in mind.

Dynamic Table cost includes warehouse compute, Cloud Services, and storage. Refresh mode, warehouse size, query complexity, number of refreshes, rows processed, and reinitializations all matter. For Streams/Tasks, include task compute, warehouse/serverless task usage, stored procedure work, and operational overhead. Compare cost per successfully processed business event and freshness achieved, not just number of task runs or Dynamic Tables.

### 14. Migration and testing strategy

Do not replace a Stream/Task pipeline with a Dynamic Table merely because the SQL appears equivalent. Compare the semantics:

- Does the old pipeline preserve every event, or only current state?
- Are deletes and update-before/after images handled identically?
- Does the old pipeline use source sequence numbers, deduplication, or custom conflict resolution?
- Are multiple consumers reading the same source changes?
- Does the new Dynamic Table query support the intended refresh mode?
- Does the required freshness fit the one-minute minimum and best-effort behavior?
- Are procedural side effects or multi-table transactions still needed?
- What happens to downstream dependencies during reinitialization or recreation?

A safe migration runs the new pipeline in parallel from a known source boundary, compares row counts and deterministic checksums/business aggregates, verifies deletes and late/out-of-order events, and reconciles event IDs and watermarks before switching consumers. Preserve the original event log and checkpoint until the new path is accepted. Test upstream failures, long suspension, retention expiry, schema changes, large backfills, and partial downstream failures.

### 15. Evaluation signals

- **Weak:** Calls Dynamic Tables scheduled views, says target lag guarantees refresh timing, or assumes Streams are durable queues containing copied events.
- **Competent:** Explains declarative Dynamic Tables, Streams offsets, Tasks, refresh modes, and basic use cases.
- **Strong:** Designs a hybrid pipeline, explains transactional stream consumption, stream staleness, independent consumers, target-lag monitoring, and failure recovery.
- **Exceptional:** Preserves event-history semantics, defines deterministic CDC ordering, builds an idempotent outbox for external effects, measures end-to-end freshness/cost, and plans a semantics-preserving migration with reconciliation.

**Red flags:** treating AUTO as a per-refresh mode switch; using DOWNSTREAM on a leaf with no consumer; assuming a Dynamic Table retains every intermediate CDC event; sharing one Stream across independent consumers; retrying external API calls without idempotency; and treating a successful refresh as proof that business-level reconciliation passed.

### 16. Authoritative references

- [Dynamic Tables overview](https://docs.snowflake.com/en/user-guide/dynamic-tables/overview)
- [Dynamic Table refresh modes](https://docs.snowflake.com/en/user-guide/dynamic-tables/refresh-modes)
- [Set target lag](https://docs.snowflake.com/en/user-guide/dynamic-tables-target-lag)
- [Decision guide: Dynamic Tables vs Streams and Tasks](https://docs.snowflake.com/en/user-guide/dynamic-tables-limitations)
- [Dynamic Table best practices](https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices)
- [Monitor Dynamic Tables](https://docs.snowflake.com/en/user-guide/dynamic-tables/monitoring)
- [Dynamic Table costs](https://docs.snowflake.com/en/user-guide/dynamic-tables/cost)
- [Troubleshoot Dynamic Table refreshes](https://docs.snowflake.com/en/user-guide/dynamic-tables/troubleshoot-refreshes)
- [Introduction to Streams](https://docs.snowflake.com/en/user-guide/streams-intro)
- [Introduction to Tasks](https://docs.snowflake.com/en/user-guide/tasks-intro)
- [Streams on Dynamic Tables](https://docs.snowflake.com/en/user-guide/dynamic-tables/streams-on-dts)

---

## Progressive follow-up answers

These answers follow the 16 prompts in the [Dynamic Tables, Streams, and Tasks question](../questions/05-snowflake-dynamic-tables-vs-streams-tasks.md).

<a id="q-sf-dt-001-follow-ups"></a>

### Q-SF-DT-001 — Follow-up answers

1. **Dynamic Table materialization:** A view stores a query definition and evaluates it at query time; a materialized view maintains a supported precomputed result; a Dynamic Table materializes a query result and refreshes it toward a target lag using Snowflake-managed refresh orchestration. Streams/Tasks instead expose change offsets and run explicit procedural/SQL work under user-defined task logic.
2. **TARGET_LAG:** It is a freshness target for the data, not a fixed refresh interval or hard SLA. Snowflake schedules refreshes based on dependencies, workload, and system conditions. The documented minimum target lag is 60 seconds; values below that fail validation. TARGET_LAG remains a best-effort freshness target, not a hard latency guarantee. Recheck the current service documentation if the platform changes this limit.
3. **Refresh modes:** INCREMENTAL refreshes supported changes incrementally; FULL recomputes the result; ADAPTIVE uses incremental refresh by default and can reinitialize after large upstream changes; it is not a generic per-refresh switch between incremental and full execution. AUTO resolves a mode at creation based on query eligibility; inspect the resolved mode with SHOW DYNAMIC TABLES. Inspect the Dynamic Table metadata/SHOW or DESCRIBE output and refresh history to confirm the selected/effective mode; do not infer it from the DDL alone.
4. **Valid SQL but not incrementally refreshable:** Incremental refresh supports a defined subset of SQL constructs and functions. A syntactically valid query may use unsupported constructs, joins, windows, nondeterministic functions, or patterns that prevent incremental maintenance. Check the current supported-query documentation, create/test the table with the intended refresh mode, inspect refresh mode/reason and event history, then simplify/rewrite or use FULL/Streams/Tasks where necessary.
5. **Dependency graph and DOWNSTREAM:** Snowflake coordinates refreshes across the Dynamic Table graph to meet downstream freshness targets efficiently. DOWNSTREAM lets an upstream table derive its refresh need from downstream consumers rather than impose its own independent target. A leaf with no downstream consumer may have no reason to refresh and can remain stale; give externally consumed leaves an explicit target lag.
6. **Dynamic Tables versus Streams/Tasks:** Dynamic Tables suit declarative, supported relational transformations and managed freshness. Streams/Tasks suit explicit MERGE logic, procedural branching, multi-step transaction design, side effects, and precise scheduling/triggering. Sub-minute orchestration or external API calls generally need another mechanism; do not use a Dynamic Table as an imperative workflow engine.
7. **Five-minute target but 25-minute lag:** Inspect refresh history/events, actual lag, last successful refresh, refresh duration, failures, skipped/suspended state, upstream lag, initialization/full refresh, unsupported incremental work, warehouse/serverless resource availability, and dependency graph. Check query profile and cost before changing warehouse size or target lag.
8. **Failures and retention:** A failed refresh leaves the last successfully materialized result available but stale; upstream failures and suspension can propagate lag. Long suspension, source retention limits, or lost change history can force reinitialization/full refresh. Decide based on refresh history and source availability; preserve a backfill/rebuild route.
9. **Preserve every CDC event:** A current-state Dynamic Table is not an event archive. Persist the immutable CDC log separately (including operation, source sequence, event ID, and event time), then derive current state/aggregates from it. Use append-only landing or a dedicated history table for compliance.
10. **Stream offset and rollback:** A Stream exposes changes from its offset. A transaction that consumes the stream and commits advances that offset; if the transaction rolls back, the offset advancement is rolled back as well. Keep stream consumption and target DML in the same transaction where possible.
11. **Independent consumers and staleness:** Each independent consumer should have its own Stream so one consumer cannot advance another's offset. Consume often enough to stay within source retention, monitor staleness/STALE_AFTER and task failures, and provide a rebuild/reconciliation path if the stream becomes stale.
12. **Triggered task:** Use a task with WHEN SYSTEM$STREAM_HAS_DATA('stream_name') and a body that processes the stream transactionally. The predicate is a scheduling hint, not a replacement for handling empty/no-op runs or concurrent changes. Make the body idempotent, handle a stream that becomes empty between check and execution, and ensure failures roll back stream consumption and target changes together.
13. **Stream on Dynamic Table:** A Stream on a Dynamic Table requires incremental refresh; FULL refresh is unsupported because it replaces the output and does not provide incremental change history. If REFRESH_MODE=AUTO, inspect the resolved mode with SHOW DYNAMIC TABLES before creating the Stream. ADAPTIVE uses incremental refresh by default but can reinitialize after large upstream changes, so the downstream task must handle a larger change set safely. This enables a declarative Dynamic Table transformation followed by a Stream and Task for procedural side effects.
14. **External notification duplicates:** Write a durable outbox row in the same Snowflake transaction as the business-state change, with a unique event/idempotency key. A separate dispatcher sends the API request and records delivery status; retries use the same idempotency key and reconcile ambiguous timeouts. A database commit and external HTTP call cannot be made one atomic transaction.
15. **Monitor health and cost:** Track target lag versus actual lag, refresh duration and action (incremental/full), refresh state/failures, upstream dependency status, rows inserted/updated/deleted, initialization/reinitialization, warehouse/serverless credits, and query profiles. Alert on lag breach, repeated failure, growing refresh duration, or unexpected full refresh.
16. **Migration without losing semantics:** Preserve the source CDC log and old checkpoint; run both paths from a common durable source boundary; compare current-state rows, event IDs/history, deletes, late events, counts, aggregates, and watermarks. Do not switch consumers until reconciliation passes; define rollback and checkpoint/retention handling.



**Current documentation correction (December 2026):** Streams on Dynamic Tables require incremental refresh; FULL refresh is not supported. AUTO resolves at creation to ADAPTIVE or FULL under current Snowflake behavior (the earlier AUTO resolution to INCREMENTAL applied to previously created tables). ADAPTIVE uses incremental refresh by default and may reinitialize after large upstream changes. Treat reinitialization as a potentially large downstream change set and make stream consumers idempotent. See [Streams on Dynamic Tables](https://docs.snowflake.com/en/user-guide/dynamic-tables/streams-on-dts), [Dynamic Table refresh modes](https://docs.snowflake.com/en/user-guide/dynamic-tables/refresh-modes), and [SHOW DYNAMIC TABLES verification](https://docs.snowflake.com/en/user-guide/dynamic-tables/create).
