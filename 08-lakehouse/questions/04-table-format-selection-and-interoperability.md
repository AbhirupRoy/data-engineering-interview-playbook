# Lakehouse Table-Format Selection and Interoperability — Interview Questions

<a id="q-lake-format-001"></a>

## Q-LAKE-FORMAT-001 — Choose Between Apache Iceberg, Delta Lake, and Apache Hudi for a Multi-Engine CDC Platform

**Difficulty:** Senior–Staff  
**Category:** Lakehouse architecture, CDC, interoperability, and operational trade-offs  
**Question type:** Architecture decision + failure analysis

### Scenario

Your team is building a lakehouse on object storage for a transactional source that produces several billion records and continuous CDC events. The platform has these consumers and constraints:

- PySpark is the primary batch transformation engine.
- Flink is being evaluated for low-latency CDC ingestion.
- Trino is used by analysts for interactive SQL.
- Data must remain accessible as open files in object storage; the design must not depend on a single proprietary warehouse.
- Tables need inserts, updates, deletes, replay, time travel or historical inspection, and incremental downstream processing.
- Some tables are append-heavy; others receive frequent updates to existing records.
- Retention and physical deletion requirements must be handled deliberately.
- The organization can standardize on one table format, or justify more than one when the operational cost is worthwhile.

### Primary question

Design a decision framework for choosing **Apache Iceberg, Delta Lake, or Apache Hudi**. Recommend a format for the stated platform, or explain why different table classes justify different choices.

Do not answer with a feature checklist alone. Explain:

1. What a table format contributes beyond Parquet files and what a catalog does separately.
2. How each format tracks committed table state and supports atomic writes, snapshots, and concurrent writers.
3. How schema evolution, partition/layout evolution, updates, deletes, and CDC/incremental consumption differ.
4. How reader/writer engine compatibility and protocol or table-version features constrain interoperability.
5. Which maintenance operations are required and how retention, cleanup, and recovery affect correctness.
6. What workload evidence would change your recommendation.

State the versions of Spark, Flink, Trino, and the table-format libraries/connectors you would validate before approving the design. Do not assume that a format being “open” guarantees every engine can read and write every feature.

### Progressive follow-ups

1. Why is choosing Parquet alone insufficient when multiple engines write to and read the same logical table?
2. Compare Iceberg snapshots/manifests and catalog commits, Delta's transaction log and protocol, and Hudi's timeline and file groups. What is the operational consequence of each model?
3. Compare Iceberg position/equality deletes, Delta deletion vectors and file rewrites, and Hudi record-key-based updates with Copy-on-Write and Merge-on-Read. What does a query engine need to understand?
4. Are Iceberg incremental scans, Delta Change Data Feed, and Hudi incremental/CDC queries interchangeable? Explain their different contracts and retention dependencies.
5. How do concurrent writers behave, and what must an application do after a commit conflict? Distinguish table-level atomicity from end-to-end exactly-once ingestion.
6. What compatibility risks arise when enabling a newer table feature, changing a protocol/table version, or upgrading one engine before the others?
7. Which format would you choose for a read-heavy analytical table, a high-frequency upsert table, and a table queried by several independent engines? Explain why the answer may differ by workload.
8. How do compaction, clustering, snapshot expiration, log cleaning, and orphan-file cleanup differ? Which operations can make historical reads or downstream incremental consumers fail?
9. How would you prove interoperability before migration? Design a compatibility test matrix covering reads, writes, schema changes, deletes, time travel, CDC, and concurrent commits.
10. What measurements would you collect in a proof of concept to compare write latency, query latency, storage amplification, metadata planning, maintenance cost, and operational complexity?

### Challenge prompts

**Challenge A — Mixed-engine CDC platform**

Flink ingests CDC continuously, Spark performs hourly enrichment and backfills, and Trino serves analysts. Updates and deletes are frequent, and downstream consumers need row-level change events. Choose a format and design the write/read responsibilities, concurrency model, maintenance schedule, and replay strategy. Identify any requirement that cannot be met by the table format alone.

**Challenge B — Feature compatibility incident**

A team enables a new table feature to improve update performance. Spark can still read and write the table, but an older Trino deployment can no longer query it. Explain how you would identify the protocol or feature incompatibility, contain the rollout, restore service safely, and prevent recurrence. Do not assume that disabling a property or rolling back a library automatically reverses a table-format protocol change.

**Answer:** [Read the detailed answer](../answers/04-table-format-selection-and-interoperability-answers.md#q-lake-format-001)
