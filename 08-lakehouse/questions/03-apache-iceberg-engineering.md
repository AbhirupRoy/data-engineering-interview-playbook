# Apache Iceberg Engineering — Interview Questions

This collection focuses on table-format mechanics, multi-engine interoperability, CDC correctness, metadata evolution, and operational maintenance. Iceberg behavior and feature availability vary by table format version, engine, catalog implementation, and connector release; candidates should state and verify their compatibility assumptions.

<a id="q-lake-ice-001"></a>

## Q-LAKE-ICE-001 — Design a Multi-Engine Apache Iceberg CDC Table

**Difficulty:** Senior  
**Category:** Open table formats and lakehouse architecture  
**Question type:** Scenario + design + failure analysis  
**Competencies:** Iceberg metadata, catalog responsibilities, CDC correctness, schema and partition evolution, concurrency, interoperability

**Primary question**

A data platform stores approximately 5 TB of customer and transaction data in Parquet on object storage. PySpark performs batch ingestion and CDC application. Trino serves interactive analytics, and a second processing engine may be introduced later. The team wants to adopt Apache Iceberg rather than maintain directory-partitioned Parquet datasets with custom manifests.

Design the table and ingestion architecture. Explain what Iceberg adds beyond Parquet, how engines discover and commit table state, how you would model CDC updates and deletes, and how you would preserve correctness while the schema and partitioning evolve.

Your design must distinguish guarantees provided by the table format and catalog from guarantees that the ingestion application must implement.

**Follow-up questions**

1. What does Iceberg provide that a collection of Parquet files plus a Hive-style directory layout does not? Distinguish the file format, table format, and catalog.
2. Walk through the relationship between the table metadata JSON, snapshot, manifest list, manifest, and data/delete files. How does a reader identify the files belonging to one table state?
3. What role does the catalog play? Compare a REST catalog, Hive Metastore-backed catalog, and a filesystem-oriented Hadoop catalog at a conceptual level.
4. How does an Iceberg commit work, and what does optimistic concurrency mean when two writers start from the same snapshot?
5. Does an atomic table commit make an upstream CDC ingestion pipeline exactly-once? Explain the separate responsibilities for source offsets, batch identity, deduplication, and retries.
6. How would you represent updates and deletes? Explain copy-on-write versus merge-on-read at a high level and the role of position and equality delete files where supported.
7. How would you evolve a nested schema safely when Spark writes data and Trino reads it? Explain field IDs and why a rename is not equivalent to dropping and recreating a column.
8. The original table is partitioned by day, but query patterns change and require hourly filtering for recent data. How would hidden partitioning and partition evolution help? What happens to old files?
9. What must be tested before claiming Spark and Trino can interoperate on the table? Consider format version, delete semantics, data types, timestamp semantics, catalog integration, and connector versions.
10. How would you investigate a slow query when the table has only a few hundred logical partitions but thousands of files and a large metadata tree?

**Challenge prompts**

- A Spark MERGE succeeds, but Trino returns stale results for several minutes. List the layers you would inspect before blaming Iceberg commit atomicity.
- A column is renamed in the table schema, but an older reader returns values under the wrong field. Explain the likely compatibility mistake and a safe rollout approach.

**Answer:** [Read the detailed answer](../answers/03-apache-iceberg-engineering-answers.md#q-lake-ice-001)

<a id="q-lake-ice-002"></a>

## Q-LAKE-ICE-002 — Operate and Recover a High-Commit-Rate Iceberg Table

**Difficulty:** Senior  
**Category:** Lakehouse reliability and table maintenance  
**Question type:** Incident diagnosis + operational design  
**Competencies:** Snapshot lifecycle, small-file management, metadata maintenance, orphan cleanup, concurrent writers, recovery, observability

**Primary question**

A Structured Streaming job appends to an Iceberg table every minute. A separate batch job performs CDC MERGE operations, and analysts query the table through Trino. After several weeks:

- The table contains millions of small Parquet files.
- Query planning time has increased.
- Snapshot and manifest metadata have grown substantially.
- A maintenance job occasionally conflicts with ingestion.
- Storage costs are increasing, and the team proposes aggressively expiring snapshots and deleting orphan files.

Design a safe operating and recovery plan. Explain how you would diagnose the problem, choose maintenance operations, protect readers and writers, and prove that cleanup has not deleted live data or removed required recovery history.

**Follow-up questions**

1. Why can frequent small streaming commits degrade query planning and scan performance even when total data volume has not changed much?
2. Distinguish data-file compaction, manifest rewriting, snapshot expiration, metadata-file cleanup, and orphan-file deletion. What does each operation change?
3. How would you use Iceberg metadata tables and engine query plans to identify small files, skewed file sizes, excessive manifests, or poor pruning?
4. How would you choose a target file size and rewrite scope? Why is a single universal target size inappropriate?
5. What is the difference between expiring snapshots and deleting orphan files? Why can orphan cleanup be dangerous while writers are still running?
6. How would you choose a snapshot retention policy that balances time travel, rollback, legal/business recovery needs, and storage cost?
7. A compaction job conflicts with concurrent CDC writes. How would you classify the conflict and decide whether to retry, narrow the rewrite, reschedule, or change the write pattern?
8. How would you tune a streaming writer's commit frequency without violating the pipeline's latency objective?
9. An operator accidentally expires snapshots needed for a business rollback. What can and cannot be recovered from the remaining metadata and object-store files?
10. Define an operational dashboard and runbook for an Iceberg table. Which indicators should trigger maintenance, investigation, or an ingestion stop?

**Challenge prompts**

- A failed Spark task leaves data files in the table location that are not referenced by any committed snapshot. Explain how you would prove they are orphaned before deletion.
- A team proposes setting orphan-file retention to one hour to reduce storage cost. Explain why this may corrupt a table even if the cleanup procedure itself succeeds.

**Answer:** [Read the detailed answer](../answers/03-apache-iceberg-engineering-answers.md#q-lake-ice-002)
