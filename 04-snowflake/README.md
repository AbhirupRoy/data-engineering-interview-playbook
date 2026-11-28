# Snowflake

**Scope:** Snowflake architecture, ingestion, transformation, performance, governance, and operational cost management.

## Question collections

- [Snowflake architecture, ingestion, and CDC](questions/01-snowflake-architecture-ingestion-and-cdc.md) — micro-partition pruning, high-volume Snowflake-to-Oracle ingestion, Streams/Tasks/MERGE, semi-structured JSON/Avro/Parquet, EXPLAIN versus Query Profile, and stored-procedure design.
- [Snowflake framework engineering](questions/02-snowflake-framework-engineering.md) — shared warehouse strategy, query diagnosis, clustering trade-offs, file ingestion, replay safety, MERGE semantics, transaction/audit recovery, security, and cost attribution.
- [Snowflake data protection and recovery](questions/03-snowflake-data-protection-and-recovery.md) — Time Travel, UNDROP, Fail-safe boundaries, zero-copy cloning, retention, storage cost, and incident recovery.
- [Snowflake ingestion patterns](questions/04-snowflake-ingestion-patterns.md) — COPY INTO, Snowpipe auto-ingest, Snowpipe Streaming high-performance architecture, channels, checkpoints, replay, monitoring, and cost.
- [Dynamic Tables, Streams, and Tasks](questions/05-snowflake-dynamic-tables-vs-streams-tasks.md) — declarative refresh, target lag, incrementalization, CDC offsets, task orchestration, hybrid pipelines, recovery, and outbox patterns.

## Detailed answer collections

- [Snowflake architecture, ingestion, and CDC — detailed answers](answers/01-snowflake-architecture-ingestion-and-cdc-answers.md)
- [Snowflake framework engineering — detailed answers](answers/02-snowflake-framework-engineering-answers.md)
- [Snowflake data protection and recovery — detailed answers](answers/03-snowflake-data-protection-and-recovery-answers.md)
- [Snowflake ingestion patterns — detailed answers](answers/04-snowflake-ingestion-patterns-answers.md)
- [Dynamic Tables, Streams, and Tasks — detailed answers](answers/05-snowflake-dynamic-tables-vs-streams-tasks-answers.md)

## Planned coverage

- Virtual warehouses, micro-partitions, pruning, clustering, and query profiles.
- COPY INTO, stages, Snowpipe, Snowpipe Streaming, and file ingestion.
- Streams, Tasks, Dynamic Tables, MERGE, and CDC patterns.
- VARIANT, FLATTEN, semi-structured data, and schema evolution.
- Time Travel, Fail-safe, cloning, stored procedures (Snowflake Scripting, JavaScript, Python, Java, and Scala), execution rights, transaction scope, and Snowpark.
- RBAC, secure data sharing, workload isolation, concurrency, and cost.
- High-volume ingestion, resource sizing, troubleshooting, and reconciliation.

Version-sensitive platform behavior should be checked against current Snowflake documentation.
