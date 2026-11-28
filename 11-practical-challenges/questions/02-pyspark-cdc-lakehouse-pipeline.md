# End-to-End PySpark CDC Pipeline — Interview Question

<a id="q-practical-spark-001"></a>

## Q-PRACTICAL-SPARK-001 — Build a Restartable, Skew-Aware PySpark CDC Pipeline

**Difficulty:** Senior / Staff  
**Category:** PySpark, S3, Parquet, CDC, data quality, testing, and performance  
**Question type:** Practical implementation + distributed-system design  
**Suggested time:** 90–120 minutes

**Scenario**

A source system publishes transaction change events as Parquet files under an S3 prefix. A separate customer dimension is also stored in Parquet. The transaction feed is append-only CDC: a transaction can appear multiple times as it is inserted, updated, or deleted. Files arrive in multiple objects and may be replayed.

The production feed is several hundred gigabytes per run. A small number of customer IDs account for a large fraction of transaction records. The customer dimension is too large to assume that it always fits safely in executor memory.

Build a PySpark pipeline that reads the files, applies the CDC contract, validates data, joins the customer dimension, aggregates results, and publishes Parquet output.

**Input contract**

Transaction CDC columns:

| Column | Type | Meaning |
|---|---|---|
| event_id | STRING | Immutable source event identifier |
| transaction_id | BIGINT | Logical transaction key |
| customer_id | BIGINT | Customer foreign key |
| event_sequence | BIGINT | Monotonically increasing revision sequence per transaction |
| operation | STRING | I, U, or D |
| event_ts | TIMESTAMP | Source event timestamp |
| amount_raw | STRING | Amount as delivered by the source |

Customer dimension columns:

| Column | Type | Meaning |
|---|---|---|
| customer_id | BIGINT | Unique customer key |
| city | STRING | Customer city |

The source contract guarantees that event_sequence orders revisions for a transaction. Repeated records at the same transaction_id and event_sequence must have identical business payloads; conflicting payloads are invalid and must be quarantined. event_id is a stable final tie-breaker for identical replays, not a substitute for business ordering.

**Required behavior**

1. Read every Parquet object under a configurable S3 input prefix using an explicit schema.
2. Validate required identifiers, event sequence, timestamp, and operation.
3. Deduplicate replays and retain the latest event per transaction using deterministic ordering.
4. Apply deletes only after selecting the latest event. A latest D event removes the transaction from the active result.
5. Safely parse amount_raw as DECIMAL(18,2). Quarantine malformed or overflowing amounts instead of silently converting them to zero or failing the entire run.
6. Reject or quarantine transactions with unknown customer IDs. Validate that the customer dimension has one row per customer_id; do not silently multiply facts through a duplicate dimension key.
7. Join, then aggregate active transactions by event date and city, producing transaction_count and total_amount.
8. Write Parquet partitioned by event_date to a run-specific output location, and explain how downstream readers discover a successfully published run.
9. Include pytest tests for deduplication, deletes, malformed records, unknown customers, duplicate dimension keys, and expected aggregates.
10. Explain how to diagnose and mitigate skew, tune partitioning, and validate the physical execution plan at production scale.

**Sample CDC records**

| event_id | transaction_id | customer_id | event_sequence | operation | event_ts | amount_raw |
|---|---:|---:|---:|---|---|---:|
| e001 | 100 | 42 | 1 | I | 2026-01-01 10:00:00 | 10.00 |
| e002 | 100 | 42 | 2 | U | 2026-01-01 11:00:00 | 12.00 |
| e003 | 101 | 42 | 1 | I | 2026-01-01 12:00:00 | 5.00 |
| e004 | 102 | 7 | 1 | I | 2026-01-01 13:00:00 | 7.00 |
| e005 | 103 | 9 | 1 | I | 2026-01-02 09:00:00 | 8.00 |
| e006 | 103 | 9 | 2 | D | 2026-01-02 10:00:00 | |
| e007 | 104 | 7 | 1 | I | 2026-01-02 11:00:00 | invalid |
| e008 | 105 | 999 | 1 | I | 2026-01-02 12:00:00 | 4.00 |
| e009 | 106 | 9 | 1 | I | 2026-01-02 13:00:00 | 3.00 |

Customer dimension:

| customer_id | city |
|---:|---|
| 42 | Kolkata |
| 7 | Kolkata |
| 9 | Pune |

The sample contains an update, a delete, a malformed amount, and an unknown customer. Extend it with a null key, null operation, conflicting payloads at one sequence, and duplicate dimension key for negative tests.

**Expected aggregate output**

| event_date | city | transaction_count | total_amount |
|---|---|---:|---:|
| 2026-01-01 | Kolkata | 3 | 24.00 |
| 2026-01-02 | Pune | 1 | 3.00 |

Expected quarantine categories include the malformed amount for transaction 104 and unknown customer for transaction 105. The delete event for transaction 103 is a valid CDC instruction, not a rejected record. Add a structurally invalid event to verify required-key handling.

**Progressive follow-ups**

1. Why must deduplication happen before applying the delete operation and before validating amount_raw?
2. What should happen if two different payloads have the same transaction_id and event_sequence?
3. How do you ensure a duplicate customer dimension key cannot multiply transaction totals?
4. When would you broadcast the customer dimension, and what evidence is required before doing so?
5. How would you diagnose a hot customer key using Spark UI, task metrics, and the physical plan?
6. When is AQE skew-join handling sufficient, and when would manual salting be justified?
7. Why is repartitioning by customer_id not automatically a solution to skew?
8. How would you choose the number of shuffle partitions and output files?
9. What happens if the process writes output files but fails before publishing the run as complete?
10. How would you test locally and against an S3 integration environment?
11. Which metrics would you retain to compare runtime, shuffle, spill, file counts, and cost?

**Candidate deliverables**

- A readable transformation module with explicit schemas and deterministic logic.
- A small pytest suite with expected results and negative cases.
- An entry point that reads configurable input prefixes and writes a run-specific output.
- A diagnosis note covering join strategy, skew, physical plan, output file layout, and recovery contract.

**Answer:** [Read the detailed implementation and evaluation guide](../answers/02-pyspark-cdc-lakehouse-pipeline-answers.md#q-practical-spark-001)
