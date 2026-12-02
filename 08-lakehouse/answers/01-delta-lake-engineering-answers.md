# Delta Lake Engineering — Detailed Answers

<a id="q-lake-delta-001"></a>

## Q-LAKE-DELTA-001 — Design a Correct and Efficient Large-Scale CDC MERGE

[Back to question](../questions/01-delta-lake-engineering.md#q-lake-delta-001)

### 1. What the question is testing

This is not primarily a test of whether a candidate remembers MERGE syntax. It tests whether they can define the source-of-truth ordering for change events, make reprocessing safe, understand the physical cost of a table update, and demonstrate that the resulting target is correct.

Separate four concerns:

1. **Event correctness:** Which source event represents the latest valid state?
2. **Batch correctness:** Can the same input be replayed without changing the result incorrectly?
3. **Table transaction correctness:** Does the target commit as one valid table version?
4. **Physical efficiency:** How much data must be scanned, shuffled, and rewritten?

### 2. Establish the CDC contract

At minimum, establish:

- A stable business key, such as customer_id.
- A source ordering field, such as a monotonically increasing change sequence, log position, or source version. A timestamp alone may not totally order events.
- An event identity or source transaction identifier for duplicate detection.
- An operation type: insert, update, or delete.
- A defined policy for late and out-of-order events.
- A batch identity and durable source boundary.
- A schema and delete representation.

Do not assume the largest timestamp always wins. Two events can share a timestamp, clocks can differ, and a late event can have an older business timestamp but a newer source sequence. Prefer a source-defined sequence that reflects source change order. If no total order exists, define a deterministic tie-break rule and document its business meaning.

### 3. Normalize and deduplicate the source batch

Before the merge, validate the input and reduce it to the intended event per key when the target represents current state. If every intermediate transition matters, preserve and apply the ordered event sequence instead.

Illustrative PySpark pattern:

~~~python
from pyspark.sql import Window, functions as F

event_order = (
    Window
    .partitionBy("customer_id")
    .orderBy(
        F.col("source_sequence").desc(),
        F.col("event_id").desc(),
    )
)

latest_per_customer = (
    cdc_batch
    .withColumn("row_num", F.row_number().over(event_order))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)
~~~

This assumes event_id is a stable, deterministic tie-breaker. If two events have the same source sequence but conflicting payloads, selecting the larger event ID is valid only if the source contract defines that ordering. Otherwise, treat the conflict as a data-quality failure.

A MERGE should not be given multiple ambiguous source rows for the same target key. Depending on Delta version and operation, multiple source matches can fail as ambiguous; do not rely on runtime-specific behavior to choose a winner. Deduplication is an explicit correctness step, not just a performance optimization.

### 4. Apply changes with stale-event protection

Illustrative current-state merge:

~~~sql
MERGE INTO customer_current AS target
USING latest_customer_changes AS source
ON target.customer_id = source.customer_id

WHEN MATCHED
  AND (
    source.source_sequence > target.source_sequence
    OR (
      source.source_sequence = target.source_sequence
      AND source.event_id > target.last_event_id
    )
  )
  AND source.operation = 'DELETE'
THEN DELETE

WHEN MATCHED
  AND (
    source.source_sequence > target.source_sequence
    OR (
      source.source_sequence = target.source_sequence
      AND source.event_id > target.last_event_id
    )
  )
  AND source.operation IN ('INSERT', 'UPDATE')
THEN UPDATE SET
  target.first_name = source.first_name,
  target.last_name = source.last_name,
  target.email = source.email,
  target.source_sequence = source.source_sequence,
  target.last_event_id = source.event_id

WHEN NOT MATCHED
  AND source.operation IN ('INSERT', 'UPDATE')
THEN INSERT (
  customer_id, first_name, last_name, email, source_sequence, last_event_id
)
VALUES (
  source.customer_id, source.first_name, source.last_name,
  source.email, source.source_sequence, source.event_id
)
~~~

This is illustrative SQL; adapt syntax and qualification to the deployed engine. It assumes the source contract defines the lexicographic pair `(source_sequence, event_id)` as a total order per customer, and that the target stores the last applied event ID as well as its sequence. If event_id is not a meaningful ordering field, require a strictly increasing unique source sequence and quarantine conflicting ties instead of inventing an order. The composite predicate prevents an older event from overwriting newer target state. A production design must also decide how to represent deletes. Physically deleting a row means a later stale insert may appear unmatched and be reinserted unless delete ordering is retained elsewhere. A tombstone or separate key/version ledger can preserve the latest delete sequence and event ID.

For SCD Type 2, this current-state merge is insufficient. The design must close the active version and insert a new version with validity boundaries. Handle multiple changes for the same key in source order, and define how a late event changes already-recorded history. A carefully designed multi-step process may be clearer than forcing all history semantics into one simple merge.

### 5. Make retries and progress durable

A retry must not depend on a new random run identifier or in-memory state. Persist:

- Source batch identity and extraction lower/upper boundaries.
- Source offsets, log positions, or snapshot identifier.
- Input file manifest or immutable staging location.
- Schema/configuration version.
- Validation and reconciliation results.
- Target commit/version information where available.
- Final batch status.

A safe sequence is:

1. Capture a bounded source interval or source snapshot.
2. Land the input immutably and record its manifest.
3. Validate schema, keys, operation types, ordering, and duplicate policy.
4. Deduplicate and normalize deterministically.
5. Apply the merge.
6. Reconcile the committed target state or affected key set.
7. Mark the source boundary complete only after the target commit and required validation succeed.

If the job fails after the Delta transaction commits but before the orchestration system records success, the retry should inspect durable batch state and the target result. Reapplying the same deterministic events should be harmless because stale/equal source sequences do not overwrite already-applied state. Do not assume a Delta transaction automatically commits an external orchestration checkpoint or source offset in the same atomic transaction.

### 6. Diagnose the four-hour runtime before tuning

The fact that only 50,000 keys change does not prove that only 50,000 target rows or files are read. The merge may need to identify matching target rows across a large table. Physical cost depends on data layout, partition pruning, clustering, statistics, join strategy, file skipping, and runtime implementation.

Collect evidence such as:

- Input event count versus distinct changed keys.
- Number of target files scanned and files added/removed.
- Bytes read and written.
- Shuffle volume, spill, task-duration distribution, and skew.
- Merge operator metrics and execution plan.
- Target file-size distribution and partition cardinality.
- Whether the merge predicate enables effective pruning.
- Runtime/version, table properties, and relevant optimization features.

Potential improvements, only after measurement:

1. Reduce the source to one deterministic row per key when current-state semantics allow it.
2. Filter irrelevant source events before the merge.
3. Ensure the merge condition includes valid target-pruning predicates without changing key-match semantics.
4. Review table partitioning and clustering against real query and merge predicates. Do not partition by a high-cardinality customer key merely to make a merge appear selective.
5. Compact pathological small files and maintain useful data-skipping statistics.
6. Use runtime-supported data-layout features only after confirming behavior and measuring the effect.
7. Avoid rewriting unchanged rows; use predicates or change detection where correct.
8. Tune compute only after identifying whether the bottleneck is scan, shuffle, skew, I/O, or resource pressure.

Do not promise that clustering or partitioning makes a merge proportional only to the number of changed keys. A layout that helps one merge can hurt other queries or ingestion patterns.

### 7. Reconciliation and failure scenarios

For each bounded batch, reconcile at least:

- Input event count and distinct event IDs.
- Accepted, rejected, duplicate, stale, and quarantined event counts.
- Distinct affected business keys.
- Insert/update/delete counts where they can be derived reliably.
- Target state for affected keys against deterministic expected state.
- Source boundary and target commit status.

A count match alone is not proof of correctness. A missing update and an extra duplicate can cancel numerically. Use key-level comparisons, version/sequence checks, hashes over normalized business columns, or periodic broader reconciliation.

Test failures at meaningful boundaries: after landing, after validation, during merge, after merge commit but before orchestration acknowledgement, and during reconciliation. Verify that retries do not lose changes or create incorrect state.

### 8. Evaluation signals

- **Weak:** Writes a MERGE statement, assumes Delta makes the pipeline exactly-once, and increases cluster size when it is slow.
- **Competent:** Deduplicates source keys, understands merge matching, and mentions retries and target reconciliation.
- **Strong:** Defines source ordering, protects against stale events, persists batch boundaries, handles deletes and late arrivals, and uses merge metrics to identify physical cost.
- **Exceptional:** Explains the source-to-target correctness contract, handles ambiguous event order and SCD2 history, designs failure injection, and demonstrates measured improvements without weakening semantics.

### 9. Red flags

- Treating an event timestamp as a guaranteed total ordering field without checking the source contract.
- Allowing multiple ambiguous source records per target key.
- Advancing a watermark before the target commit and validation are durable.
- Assuming a Delta transaction also atomically commits an external source offset or orchestration state.
- Assuming a small change set guarantees a small target scan or rewrite.
- Repartitioning or changing table partitioning without plan and workload evidence.
- Claiming count equality proves reconciliation.

<a id="q-lake-delta-002"></a>

## Q-LAKE-DELTA-002 — Reason About Concurrent Writes, Small Files, and Retention

[Back to question](../questions/01-delta-lake-engineering.md#q-lake-delta-002)

### 1. High-level optimistic concurrency control

At a high level, a Delta writer:

1. Reads a consistent table snapshot at a particular version.
2. Determines the files and data relevant to its operation.
3. Writes new data files as needed.
4. Attempts to commit a new transaction-log version describing the change.
5. Validates whether transactions committed since its read snapshot conflict with its operation.
6. Commits if validation succeeds; otherwise reports a conflict or retries according to the engine/runtime and operation semantics.

The transaction log is the source of truth for table versions. A failed concurrent transaction does not by itself imply committed table data is corrupt. It means the writer could not safely commit based on the snapshot and assumptions it used.

Exact conflict rules depend on the operation, predicates, isolation configuration, Delta version, and execution platform. Do not claim that every concurrent append conflicts with every merge, or that every pair of disjoint-key updates is guaranteed to succeed, without checking the deployed implementation.

### 2. Diagnose before retrying

Inspect:

- The exact exception and operation type.
- The table version read by the failed transaction and the latest committed version.
- Concurrent job start/end times and their read/write predicates.
- Whether the operation was append, overwrite, delete, update, merge, or maintenance.
- Whether a retry would use the same deterministic source batch.
- Whether external side effects occurred before the table commit.

Retry only when the operation is safe to retry. A bounded retry with backoff can be appropriate for transient conflicts, but blind retries can create a loop and may repeatedly collide with a long-running writer. Re-read the current snapshot and recompute the operation when required; do not merely replay stale assumptions.

Keep source staging immutable and use idempotent event identities/version checks so a retried merge cannot regress the target.

### 3. Small files and compaction

Small files increase file listing and planning work, metadata volume, task scheduling overhead, and per-file I/O overhead. They can reduce scan efficiency. Compaction rewrites many small data files into fewer, larger files while preserving logical table contents.

Compaction is not free:

- It consumes compute and storage I/O.
- It can compete with ingestion and merges.
- It may rewrite files that another transaction has read or is trying to modify.
- Repeatedly compacting data that is already well-sized wastes resources.
- A large rewrite can increase transaction duration and conflict exposure.

Choose target file sizes and scheduling based on observed workload, table growth, reader parallelism, and runtime guidance. Avoid treating one target size as universally correct.

### 4. Clustering and data skipping

Data skipping uses file-level statistics to avoid reading files that cannot satisfy a predicate. Clustering attempts to place related values together so those statistics become more selective.

Z-ordering is a data-layout technique supported by some Delta runtimes. Its availability, syntax, and operational behavior are runtime/version dependent; it is not a universal guarantee across every Delta implementation. Use it only when supported and when query predicates justify the rewrite cost.

Select columns from measured filters and workload patterns. High-cardinality columns are not automatically good partition columns. Physical partitioning can create too many small directories/files and amplify write overhead. Compare query scan reduction against write amplification, maintenance cost, and concurrency effects.

### 5. VACUUM is not transaction-log cleanup

A critical distinction:

- **VACUUM** removes obsolete data files that are no longer referenced by the current table state, subject to retention and safety rules.
- **Transaction-log retention and checkpoint management** govern how transaction history and checkpoints are retained or cleaned up.
- **Time travel** requires both the relevant historical log state and the data files needed to reconstruct that state.

Retaining log entries does not help time travel if the old data files have already been vacuumed. Conversely, retaining old data files does not mean every historical table version remains queryable if the necessary log history is unavailable.

Verify exact cleanup behavior and configuration names for the deployed Delta version/runtime.

### 6. Retention and operational safety

Aggressive retention can make older versions unavailable and can break workloads that still depend on old files, including long-running readers or streaming jobs that have not progressed. It can also remove the ability to roll back or investigate historical data states.

Before reducing retention:

1. Identify the longest-running batch readers, streaming jobs, and maintenance operations.
2. Identify the required time-travel, audit, rollback, and recovery window.
3. Check the runtime's retention safety checks and supported configuration.
4. Confirm no active operation can still reference files selected for removal.
5. Test the cleanup policy in a non-production environment.
6. Document who can run destructive maintenance and how it is approved.
7. Monitor removed-file counts and verify downstream readers after maintenance.

Do not disable retention safety checks merely to force cleanup to complete. A storage-cost target must be balanced against recovery and audit requirements.

### 7. Scheduling the workloads

A sensible starting design is to reduce unnecessary overlap:

- Keep streaming ingestion append-oriented and avoid frequent broad rewrites of actively written data.
- Schedule large CDC merges in bounded windows, with deterministic source batches and explicit retry policy.
- Schedule compaction when it is least likely to collide with large merges or critical reads.
- Use workload-specific concurrency limits and observability.
- Avoid running broad maintenance continuously without measuring whether the table benefits.

The right schedule depends on freshness requirements and runtime capabilities. Some platforms support optimized maintenance coordination; do not assume such coordination exists unless configured and verified.

### 8. Evaluation signals

- **Weak:** Says Delta is ACID so concurrent writers cannot conflict, and recommends frequent VACUUM to delete old files.
- **Competent:** Understands optimistic concurrency at a high level and knows compaction reduces small-file overhead.
- **Strong:** Explains snapshot validation, operation-dependent conflicts, bounded safe retries, file rewrite cost, and the distinction between data-file and log retention.
- **Exceptional:** Designs workload coordination using actual conflict evidence, protects long-running readers and streaming recovery, and justifies retention from explicit recovery/audit requirements.

### 9. Red flags

- Retrying every failure without inspecting whether the source operation is idempotent.
- Assuming all concurrent operations either always conflict or never conflict.
- Treating compaction as a metadata-only operation.
- Assuming Z-ordering is available and beneficial in every Delta runtime.
- Treating VACUUM as transaction-log cleanup.
- Reducing retention without checking reader duration, streaming recovery, or time-travel requirements.

---

## Follow-up answers

These answers map to the numbered prompts in the [Delta Lake engineering questions](../questions/01-delta-lake-engineering.md).

<a id="q-lake-delta-001-follow-ups"></a>

### Q-LAKE-DELTA-001 — Follow-up answers

1. **Stable key and ordering:** Use the business key (customer ID) plus a source-defined monotonically ordered change sequence/log position and immutable event ID. Timestamp alone may not totally order events. The source contract must define precedence and tie behavior.
2. **Deduplicate before MERGE:** Delta MERGE can fail or behave ambiguously when multiple source rows match the same target row for an update/delete. Reduce the source to one deterministic effective row per target key for current-state loads, or apply a fully ordered event sequence if every transition must be retained. Validate duplicate keys before merge.
3. **New, stale, duplicate, correction:** Use immutable event IDs/source transaction identity to identify duplicates, source sequence/version to reject stale events, and an explicit correction/reversal operation or higher source version to distinguish legitimate corrections. Preserve lineage and compare payload/version, not timestamps alone.
4. **Idempotent retry:** Persist a batch ID and source boundary, deduplicate deterministically, and use version-aware MERGE/upsert or deterministic partition replacement. Reprocessing the same batch must not change the target after the first successful application. Resolve ambiguous commit by inspecting Delta history/target markers before retry.
5. **SCD Type 2:** Preserve ordered effective events rather than collapsing to one current row. Close the previous version and insert the new version with validity boundaries and a new surrogate key; late events require rebuilding affected key history and adjacent intervals. Validate no overlaps/gaps where the model requires continuity.
6. **Deletes and late events:** Represent deletes as tombstones/operations and apply them in source order. Retain late events and compare source sequence with committed target state; if an older event arrives late, it must not overwrite a newer state. Repair/recompute affected keys and update the watermark only after reconciliation.
7. **Why small source still scans/re-writes big table:** MERGE must identify matching target files and may rewrite files containing changed rows. Without partition/data skipping alignment, 50,000 keys can touch many files in a 5 TB table. File size, clustering, partition layout, deletion vectors/runtime support, and predicate shape influence cost.
8. **Metrics and plan evidence:** Inspect input and target bytes/files scanned, candidate files, shuffle, task distribution/skew, spill, join strategy, output file count/size, commit duration, and Delta operation metrics/history. Compare data skipping and partition pruning before changing layout or compute.
9. **Partial failure reconciliation:** Use the Delta transaction log/history and durable batch/source identity to determine whether the table commit occurred. Reconcile keys and versions from the source batch against target state; retry only when the effect is absent or safely idempotent. Never infer commit outcome solely from a client timeout.

<a id="q-lake-delta-002-follow-ups"></a>

### Q-LAKE-DELTA-002 — Follow-up answers

1. **Optimistic concurrency flow:** A writer reads a table snapshot, determines files/actions, stages new data files, then attempts to commit transaction-log actions against the version it read. At commit, Delta validates conflicts with intervening commits and either commits a new version or raises a concurrency exception.
2. **Conflict does not mean corruption:** Optimistic concurrency control rejects an operation whose assumptions are no longer valid; the table remains at a valid committed version. Inspect history and exception type, then recompute/retry from a fresh snapshot if the operation is safe.
3. **Overlapping conflicts:** Concurrent operations that read or modify overlapping files/partitions can conflict; metadata changes and protocol/schema changes can conflict more broadly. Exact conflict detection depends on isolation level, operation type, partition predicates, deletion vectors, and Delta/runtime version. Do not promise all disjoint-looking operations are conflict-free without testing.
4. **Conflict versus infrastructure failure:** A concurrency exception is explicit transaction validation evidence. Infrastructure failures include executor loss, storage/network errors, timeouts, or credential failures. Inspect exception class, driver logs, transaction history, and whether a commit was recorded; timeouts may be ambiguous.
5. **Compaction purpose and contention:** Compaction combines small files to reduce listing, planning, and scan overhead. It rewrites data files and can overlap with concurrent writers, causing conflicts and extra IO. Schedule it away from high-write windows and scope it to targeted partitions/files.
6. **Clustering/Z-order:** Z-order or other data clustering can improve data skipping for recurring selective predicates when supported by the deployed Delta runtime and table protocol. It rewrites files and costs compute; choose columns from query history and measured file statistics, not intuition.
7. **VACUUM versus log cleanup:** VACUUM removes obsolete/unreferenced data files older than the retention threshold. Transaction-log retention and checkpoint cleanup govern metadata/history files and are separate mechanisms. VACUUM is not a transaction-log cleanup command.
8. **Aggressive retention risks:** Removing old data files can make older versions unreadable and break time travel/rollback, long-running readers, or streaming jobs that need historical files. Retention safety checks protect against deleting files still needed by active readers; disabling them requires explicit risk review.
9. **Maintenance schedule:** Measure small-file growth and query benefits; run compaction/clustering in bounded off-peak windows, avoid overlap with CDC/streaming writes where possible, and monitor conflicts, IO, file counts, and runtime. Choose VACUUM retention from longest reader/recovery requirements and validate streaming restart behavior before shortening it.

