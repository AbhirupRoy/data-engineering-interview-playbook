# Delta Lake Engineering — Interview Questions

This collection focuses on transaction correctness, large-scale change application, concurrent writers, and table maintenance. Verify version- and runtime-specific behavior against the deployed Delta Lake implementation.

<a id="q-lake-delta-001"></a>

## Q-LAKE-DELTA-001 — Design a Correct and Efficient Large-Scale CDC MERGE

**Difficulty:** Senior  
**Category:** Delta Lake transactions and CDC  
**Question type:** Scenario + design + troubleshooting  
**Competencies:** Change ordering, idempotency, MERGE semantics, transaction behavior, scale, reconciliation

**Primary question**

A Delta Lake customer table contains 5 TB of data. A daily CDC feed contains approximately 2 million events, but only about 50,000 distinct customer keys are expected to have effective changes. A current implementation uses MERGE and takes four hours. The feed can contain duplicate events, out-of-order updates, late-arriving records, and deletes.

Design a correct and efficient processing strategy. Explain how you would prepare the CDC input, apply changes, handle retries and late events, and prove that the target is correct. Then explain how you would investigate and reduce the four-hour runtime without weakening correctness.

**Follow-up questions**

1. What stable key and ordering/version fields are required to decide which event wins for a customer?
2. Why must the source batch be deduplicated before a MERGE? What happens when multiple source rows match one target row?
3. How would you distinguish an event that is new, stale, duplicated, or a legitimate correction?
4. How would you make a retry of the same CDC batch idempotent?
5. How would your design change for SCD Type 2, where a change closes the old version and inserts a new version?
6. How would you handle deletes, late events, and events that arrive after a previously committed watermark?
7. Why can a MERGE that reads only 50,000 changed keys still scan or rewrite a large amount of data?
8. Which metrics and query-plan evidence would you collect before changing partitioning, file layout, or compute?
9. How would you reconcile source events and target state after a partial failure?

**Answer:** [Read the detailed answer](../answers/01-delta-lake-engineering-answers.md#q-lake-delta-001)

<a id="q-lake-delta-002"></a>

## Q-LAKE-DELTA-002 — Reason About Concurrent Writes, Small Files, and Retention

**Difficulty:** Senior  
**Category:** Table transactions and maintenance  
**Question type:** Failure analysis + operations  
**Competencies:** Optimistic concurrency, transaction conflicts, compaction, retention, time travel, operational safety

**Primary question**

A Delta table is updated by three workloads:

- A streaming ingestion job appends new events.
- A batch CDC job performs MERGE updates and deletes.
- A maintenance job compacts files and may reorder data for common filter predicates.

The table has accumulated many small files. Occasionally, a writer fails with a concurrent modification error. The team also wants to run VACUUM more aggressively to reduce storage cost.

Explain how you would reason about transaction conflicts, schedule maintenance, and choose safe retention settings. Include what you would inspect before retrying a failed operation and what could be lost if retention is configured carelessly.

**Follow-up questions**

1. Describe the high-level optimistic concurrency control flow used by Delta Lake writers.
2. Why does a concurrent modification error not automatically mean the table is corrupt?
3. Which overlapping reads and writes can cause conflicts, and why must exact behavior be checked against the runtime/version?
4. How would you distinguish a genuinely conflicting transaction from a transient infrastructure failure?
5. What is the purpose of compaction, and why can indiscriminate compaction create more contention?
6. When might data clustering or Z-ordering help, and why should it be driven by measured query predicates and runtime support?
7. What does VACUUM remove? How is that different from transaction-log retention and checkpoint cleanup?
8. How can aggressive file retention affect time travel, rollback, streaming readers, or long-running jobs?
9. How would you design a maintenance schedule that does not compete unnecessarily with ingestion and CDC workloads?

**Answer:** [Read the detailed answer](../answers/01-delta-lake-engineering-answers.md#q-lake-delta-002)
