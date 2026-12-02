# Snowflake Framework Engineering — Detailed Answers

<a id="q-sf-fwk-001"></a>

## Q-SF-FWK-001 — Design a Reliable Snowflake Workload for a Shared Data Framework

[Back to question](../questions/02-snowflake-framework-engineering.md#q-sf-fwk-001)

### 1. What this tests

The candidate must connect Snowflake features to an end-to-end correctness and operating model. Look for requirements, evidence, transaction boundaries, replay semantics, security, and cost attribution—not feature-name recitation.

### 2. Workload isolation

First establish team/entity count, peak concurrency, ingestion and transformation mix, data volume, freshness SLA, query patterns, security boundaries, budget, and recovery requirements.

A reasonable starting point may use separate warehouses for workload classes such as ingestion and transformation. One shared warehouse is simple but creates noisy-neighbor and attribution problems. A warehouse per team gives stronger isolation but adds administration and can waste capacity. Choose selectively using measured contention, required isolation, and chargeback needs.

Multi-cluster warehouses primarily address concurrency and queueing. They do not repair a poor query plan or automatically accelerate one query. Scaling up may help a compute- or memory-constrained query, but only after profile evidence.

### 3. Diagnose slow queries before tuning

Compare a slow execution with a known-good one:
1. Confirm SQL, bound values, role, session parameters, warehouse, and workload period.
2. Inspect Query Profile: partitions scanned/total, bytes scanned, scan operators, join input/output cardinality, spill, and operator time.
3. Inspect query history and warehouse load for queueing, execution time, concurrency, resizing, and overlapping work.
4. Compare table size and data distribution, not just row count.
5. Change one relevant variable and measure latency, bytes scanned, spill, credits, and impact on other workloads.

For example, a change from 300 of 40,000 partitions scanned to 30,000 suggests a pruning/data-layout investigation. Similar scan work but sharply increased queue time suggests contention. A join whose output cardinality explodes suggests duplicate join keys or a poor join condition. Increasing warehouse size is not a diagnosis.

### 4. Clustering is a measured physical-design choice

A frequently filtered column is not sufficient evidence. Inspect actual pruning, clustering information, table growth, cardinality, data arrival order, and query frequency/selectivity.

If data is naturally grouped by customer and pruning is already effective, explicit clustering may add little. If customer values are scattered across most micro-partitions and selective customer lookups dominate a large table, clustering may help. If most queries filter by date, clustering on customer may waste maintenance credits. Compare query savings with clustering/reclustering cost.

### 5. File ingestion must be observable and replayable

A defensible pattern:
1. Assign stable run and batch identifiers.
2. Register an expected manifest or define an immutable discovery boundary.
3. Track object identity, size, arrival time, and batch.
4. COPY into raw/staging with source-file and batch metadata.
5. Capture load results and rejected-file diagnostics.
6. Validate schema, required fields, counts, and domain constraints.
7. Deduplicate deterministically and apply target changes.
8. Persist per-file and per-batch outcomes for replay.

Illustrative SQL:

~~~sql
COPY INTO RAW.CUSTOMER_STAGE
FROM @INGEST_STAGE/customer/
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
ON_ERROR = 'CONTINUE';
~~~

CONTINUE permits partial acceptance. The framework must account for rejected records/files and define whether partial batches can be published. COPY load history is useful but is not a complete business-level idempotency ledger or long-term run metadata. Twenty thousand tiny files may create listing/load overhead; evaluate file sizing and upstream compaction.

### 6. MERGE alone does not guarantee idempotency

Suppose staging contains:

| order_id | line_id | source_version | amount | operation |
|---:|---:|---:|---:|---|
| 1001 | 1 | 10 | 50 | UPSERT |
| 1001 | 1 | 11 | 55 | UPSERT |
| 1002 | 1 | 7 | 20 | DELETE |

The business key is the pair (order_id, line_id), not order_id alone. Define a trustworthy ordering contract and stable tie-breaker before reducing multiple events per key.

~~~sql
SELECT order_id, line_id, source_version, amount, operation
FROM CUSTOMER_STAGE
WHERE batch_id = :batch_id
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY order_id, line_id
    ORDER BY source_version DESC, event_id DESC
) = 1;
~~~

Then apply explicit UPSERT/DELETE rules. MERGE can still corrupt data if the ON clause omits part of the key, multiple source rows match a target row, events arrive out of order, timestamps are unreliable, deletes are ignored, or a retry uses a different source boundary. Idempotency belongs to the complete operation: stable input boundary, business key, ordering, deduplication, delete semantics, and target mutation.

### 7. Target commit succeeds but audit update fails

This is a distributed workflow problem. A target transaction and an external Python audit write are not automatically atomic. Maintain durable states such as REGISTERED, STAGED, VALIDATED, APPLIED, RECONCILED, and COMPLETED. Store batch identity and evidence of target application.

On retry, inspect the ledger and target-side evidence. If target commit is proven, do not blindly reload; reconcile and repair the missing control-plane transition. If status is ambiguous, use deterministic idempotent target semantics and queryable commit evidence. If no commit occurred, safely apply the batch.

Where possible, write target changes and a target-side ledger row in the same Snowflake transaction. An external audit service remains separate and needs reconciliation/outbox-style handling. Do not claim cross-system atomicity without supported transaction semantics.

### 8. Streams and Tasks versus Python

Streams expose changes relative to an offset on a supported source object; they are not generic independent-consumer Kafka queues. A committed DML transaction consuming stream records advances the offset according to Snowflake transaction semantics; a rollback does not commit that advancement.

Streams and Tasks fit Snowflake-local CDC transformations and schedules. Python orchestration may fit workflows spanning APIs, object storage, multiple databases, approvals, or centralized cross-platform retry policy. Independent consumers generally need independent offsets, such as separate streams. Validate details against the stream type and current platform documentation.

### 9. Enforce security at the platform boundary

Use Snowflake roles, least-privilege grants, and where needed row access policies, masking policies, secure views, and controlled ownership. Python can validate a request but must not be the only authorization boundary. Team A's runtime role should not be able to query Team B's protected data directly.

Avoid arbitrary SQL from metadata. Use allow-listed operations, bind values, and safely validate/quote identifiers. Ordinary bind variables represent values, not table or column identifiers. Resolve secrets through approved secret management.

### 10. Attribute cost to a workload

Start with relevant cost categories and usage history. Use workload-specific warehouses where justified, and consistently populate query tags/session metadata with application, team, environment, run, and entity identifiers.

Diagnostic chain: monthly increase → warehouse/workload → team/application → query/run → schedule or code change.

A retry defect may multiply query executions without changing SQL. A new transformation may legitimately scan more data. Compare query count, runtime, bytes scanned, queueing, retries, warehouse size, and credits over equivalent periods. Tags aid attribution; they are not security controls.

### 10a. Concrete views for a cost investigation

Work from the bill to the statement:

| Question | Where to look (verify current view names and columns) |
|---|---|
| Which warehouse used more credits, and when? | `SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY`; billed credits by day in `METERING_DAILY_HISTORY` |
| Which statements and tags drove it? | `ACCOUNT_USAGE.QUERY_HISTORY` (query tag, counts, elapsed and queued time, bytes scanned, retries); per-query compute attribution for standard warehouses in `QUERY_ATTRIBUTION_HISTORY` |
| Did a serverless feature grow? | The history view for each feature, for example automatic clustering, Snowpipe, and serverless tasks have their own usage views |
| Is something running right now? | `INFORMATION_SCHEMA.QUERY_HISTORY` table function and the current warehouse state |

~~~sql
-- Credits per warehouse per day (illustrative; not executed against an account)
SELECT DATE_TRUNC('day', start_time) AS day, warehouse_name, SUM(credits_used) AS credits
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY 1, 2
ORDER BY 1, 3 DESC;

-- Statement volume and scan volume per query tag
SELECT query_tag, COUNT(*) AS statements,
       SUM(total_elapsed_time) / 1000 AS elapsed_seconds,
       SUM(bytes_scanned) AS bytes_scanned
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -7, CURRENT_TIMESTAMP())
GROUP BY 1
ORDER BY statements DESC;
~~~

**Why the two sources differ.** `ACCOUNT_USAGE` views include dropped objects and keep a year of history, but have a data latency that varies from about 45 minutes to a few hours by view (the query history view can lag by up to about 45 minutes). `INFORMATION_SCHEMA` views and table functions have no such latency but cover a much shorter window and, for query history, a limited number of rows. Use `INFORMATION_SCHEMA` for a runaway happening now and `ACCOUNT_USAGE` for yesterday's trend. A doubled bill often shows as a jump in statement *count* for one tag (a retry loop) rather than slower statements. Verify view names and latency against the current [Account Usage documentation](https://docs.snowflake.com/en/sql-reference/account-usage).

### 11. Production-readiness evidence

Capture run_id, batch_id, team/application, entity, framework version, environment, query tag, source watermark/snapshot, target, file identities, rows staged/accepted/rejected/applied, reconciliation results, query IDs, warehouse, timings, retries, error class, and per-stage status.

Alert on repeated retries, queue growth, unexpected scan/spill changes, cost anomalies, missing files, freshness breaches, reconciliation failures, and audit/target divergence. Do not log credentials or sensitive row payloads.

### 12. Evaluation signals

- **Weak:** “Use a large warehouse, cluster by customer, COPY, then MERGE. MERGE handles duplicates.”
- **Competent:** Knows Query Profile, COPY, staging, MERGE, roles, and basic retries.
- **Strong:** Uses profile evidence, defines deterministic keys/order, tracks files/batches, handles ambiguous commit/audit state, and separates query efficiency from concurrency.
- **Exceptional:** Defines correctness invariants, transaction boundaries, recovery evidence, least-privilege controls, workload attribution, and measurable cost/performance experiments.

**Red flags:** claiming exactly-once from COPY/MERGE/retry settings alone; treating a Stream as an independent-consumer queue; using Python filters as tenant security; tuning without evidence; declaring success without reconciliation.

### 13. Interviewer calibration

Do not require one warehouse topology or orchestration tool. Score assumptions, correctness model, evidence, and trade-off reasoning rather than guessing the interviewer's preferred configuration.

---

## Progressive interview sequence — direct answers

The numbering below maps to the 12-item sequence in the [framework engineering question](../questions/02-snowflake-framework-engineering.md).

<a id="q-sf-fwk-001-follow-ups"></a>

### Q-SF-FWK-001 — Follow-up answers

1. **Warehouse topology:** Start with workload-specific shared warehouses grouped by workload shape/SLA (for example, ingestion, transformation, BI), then isolate teams only where security, noisy-neighbor, cost attribution, or SLA evidence justifies it. One warehouse per team can create operational sprawl; one for everything creates contention and weak attribution. Measure queueing, concurrency, workload peaks, and cost before deciding.
2. **30 seconds becomes 10 minutes:** Compare query text/parameters, Query Profile, partitions and bytes scanned, row counts between operators, join strategy/cardinality, spill, warehouse queueing/load, cache conditions, data volume/distribution, and concurrent workloads. Check release/configuration changes and retries. Do not resize or recluster until the bottleneck is identified.
3. **Cluster on CUSTOMER_ID?** Not automatically. Measure pruning for representative customer filters, clustering depth/overlap, table size, query frequency/selectivity, load pattern, and automatic clustering credits. If values are scattered and repeated selective queries justify the maintenance, benchmark a candidate key; otherwise use another access pattern only where the workload fits, or leave the table as-is.
4. **Twenty thousand files:** Use a manifest/inventory with immutable file identity (path plus version/etag/checksum where available), batch/run ID, expected size/row count, and load status. Group files into controlled COPY batches; validate file format and schema; quarantine malformed files and preserve error details. Handle late files as new immutable versions or explicit corrections, not silent overwrites. Replay from durable file/batch state and reconcile staged, loaded, rejected, and target counts.
5. **70% loaded then failure:** Persist per-file/per-chunk states and target commit evidence. Load into staging with deterministic batch/file keys, validate, then apply idempotently to the target. On retry, inspect which units committed and replay only incomplete units; do not infer success/failure from the orchestrator exception alone.
6. **MERGE and idempotency:** MERGE is not inherently idempotent. The source must be deduplicated to one deterministic row per target key, with stable business keys, a total ordering/version rule, explicit delete semantics, and stable batch boundaries. Repeating the same source state must produce the same target state. Concurrent writers and nondeterministic source matches also need control.
7. **Target commits but Python crashes:** Record a durable run/batch ID in target-side audit or a transactionally related control table and query that evidence on restart. If target mutation and audit are both Snowflake DML in one explicit transaction, they can commit/rollback together; an external Python database/log cannot be part of that Snowflake transaction. Use reconciliation/outbox-style state across systems.
8. **Streams/Tasks versus Python:** Prefer Streams/Tasks for Snowflake-local, transactional CDC and scheduled/triggered SQL work. Use Python orchestration for cross-system dependencies, external APIs, multi-platform policy, and centralized workflows. Each independent consumer needs its own stream offset. Stream offsets advance transactionally when consumed by committed DML; do not treat a Stream as an independent queue.
9. **Team isolation:** Enforce with roles, grants, database/schema ownership, row access policies, masking policies, secure views, and controlled warehouse access as appropriate. Python filters are not a security boundary because users may query Snowflake outside the framework. Ensure runtime roles cannot directly read another team's protected objects.
10. **Spend doubles:** Attribute warehouse and serverless consumption by time, query tag, team, application, warehouse, and feature. Compare credits, query count, bytes scanned, queueing, retries, warehouse size, and successful business units against a comparable baseline. A retry loop may multiply statement count even if each query is unchanged.
11. **Production evidence:** Record run/batch/file/entity IDs, source watermark, framework version, query tag/IDs, warehouse, rows staged/accepted/rejected/applied, timing, retries, status transitions, reconciliation totals, and error class. Alert on freshness, missing files, retry loops, rejection spikes, scan/spill changes, credit anomalies, and target/audit divergence.
12. **Usage views:** Use SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY and METERING_DAILY_HISTORY for warehouse credit usage; ACCOUNT_USAGE.QUERY_HISTORY and QUERY_ATTRIBUTION_HISTORY for statement/tag and per-query attribution; and feature-specific views for serverless services such as Snowpipe or automatic clustering. Use INFORMATION_SCHEMA query-history functions for fresher, shorter-window operational investigation. Account Usage has longer retention but view-specific latency; INFORMATION_SCHEMA is more immediate but shorter-window/limited. Confirm current columns and latency in current Snowflake documentation before building dashboards.

### Challenge prompt answers

- **Poor pruning but reject clustering:** If the filtered column has low selectivity, queries are rare, the table is small, natural clustering is already adequate, or maintenance credits exceed saved compute, clustering is not justified. Also check whether the predicate or query shape prevents pruning and whether another design is better.
- **Three staging versions:** Choose the winner using an explicit source version/sequence and deterministic tie-breaker such as source event ID. Reject or quarantine unresolved ties; validate monotonicity/uniqueness of the source version contract and preserve losing records for audit.
- **Audit FAILED, target correct:** Reconcile target state against durable batch identity and expected control totals. If the target commit is proven, repair audit/run state rather than reloading. Reload only missing or incorrect target effects through an idempotent recovery path.
- **Warehouse queues:** Multi-cluster can address concurrency queueing, not make one expensive query faster. For a single query, inspect its plan, pruning, joins, spill, and warehouse sizing.
- **Arbitrary SQL in metadata:** Do not expose a generic SQL execution endpoint. Define a constrained operation model, allow-listed objects/columns/actions, typed parameters, identifier validation, least-privilege roles, and code-reviewed templates. Treat metadata as untrusted input and audit every operation.
