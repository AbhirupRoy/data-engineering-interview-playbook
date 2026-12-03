# Snowflake

**Scope:** Developer-facing Snowflake engineering: SQL and transformations, Python/Snowpark integration, ingestion and CDC implementation, query performance, pipeline reliability, and application-level cost awareness.

**Audience boundary:** This collection targets experienced data engineers and developers who build and operate data pipelines. Include security and governance only where they affect application design, safe data access, or pipeline implementation. Do not expand into Snowflake account administration, user provisioning, organization-level configuration, or administrator certification topics.

## Question collections

- [Snowflake architecture, ingestion, and CDC](questions/01-snowflake-architecture-ingestion-and-cdc.md) — micro-partition pruning, high-volume Snowflake-to-Oracle ingestion, Streams/Tasks/MERGE, semi-structured JSON/Avro/Parquet, EXPLAIN versus Query Profile, and stored-procedure design.
- [Snowflake framework engineering](questions/02-snowflake-framework-engineering.md) — shared warehouse strategy, query diagnosis, clustering trade-offs, file ingestion, replay safety, MERGE semantics, transaction/audit recovery, security, and cost attribution.
- [Snowflake data protection and recovery](questions/03-snowflake-data-protection-and-recovery.md) — Time Travel, UNDROP, Fail-safe boundaries, zero-copy cloning, retention, storage cost, and incident recovery.
- [Snowflake ingestion patterns](questions/04-snowflake-ingestion-patterns.md) — COPY INTO, Snowpipe auto-ingest, Snowpipe Streaming high-performance architecture, channels, checkpoints, replay, monitoring, and cost.
- [Dynamic Tables, Streams, and Tasks](questions/05-snowflake-dynamic-tables-vs-streams-tasks.md) — declarative refresh, target lag, incrementalization, CDC offsets, task orchestration, hybrid pipelines, recovery, and outbox patterns.
- [Snowpark Python](questions/06-snowflake-snowpark-python.md) — lazy DataFrame execution, set-based transformations, generated SQL, UDF/UDTF/procedure choices, testing, deployment, performance, and safe pipeline writes.
- [Performance folklore, clustering, and caching](questions/07-snowflake-performance-and-caching.md) — natural clustering and clustering metrics, warehouse-sizing arithmetic, result and warehouse caches, auto-suspend trade-offs, and fair benchmarking.
- [Data integrity without enforced constraints](questions/08-snowflake-data-integrity-and-constraints.md) — which constraints are enforced, duplicate detection, deterministic MERGE rules, `ERROR_ON_NONDETERMINISTIC_MERGE`, and idempotent load design.
- [Schema deployment and environments](questions/09-snowflake-schema-deployment-and-environments.md) — `CREATE OR REPLACE` consequences, versioned migrations, expand and contract, realistic rollback, drift, and safe non-production data.
- [Python Connector integration](questions/10-snowflake-python-connector.md) — service authentication, connection lifecycle, binding versus identifiers, large results, ambiguous timeouts, retry layering, and query tags.

## Detailed answer collections

- [Snowflake architecture, ingestion, and CDC — detailed answers](answers/01-snowflake-architecture-ingestion-and-cdc-answers.md)
- [Snowflake framework engineering — detailed answers](answers/02-snowflake-framework-engineering-answers.md)
- [Snowflake data protection and recovery — detailed answers](answers/03-snowflake-data-protection-and-recovery-answers.md)
- [Snowflake ingestion patterns — detailed answers](answers/04-snowflake-ingestion-patterns-answers.md)
- [Dynamic Tables, Streams, and Tasks — detailed answers](answers/05-snowflake-dynamic-tables-vs-streams-tasks-answers.md)
- [Snowpark Python — detailed answers](answers/06-snowflake-snowpark-python-answers.md)
- [Performance folklore, clustering, and caching — detailed answers](answers/07-snowflake-performance-and-caching-answers.md)
- [Data integrity without enforced constraints — detailed answers](answers/08-snowflake-data-integrity-and-constraints-answers.md)
- [Schema deployment and environments — detailed answers](answers/09-snowflake-schema-deployment-and-environments-answers.md)
- [Python Connector integration — detailed answers](answers/10-snowflake-python-connector-answers.md)

## Developer-focused roadmap

The roadmap is deliberately ordered around implementation skills for experienced data engineers. It is not an administrator certification syllabus.

### Priority 1 — Snowpark Python

**Status:** Completed

Added Q-SF-SP-001 with a detailed answer covering:
- Snowpark DataFrame API, lazy evaluation, action boundaries, and generated SQL.
- Pushdown and execution in Snowflake versus local Python processing.
- When to use Snowpark DataFrames, SQL, Python UDFs, UDTFs, and stored procedures.
- Package/dependency handling and runtime constraints for Python handlers.
- Joins, aggregations, window operations, plan inspection, and performance diagnosis.
- Testing transformations locally where possible and validating behavior in Snowflake.
- Anti-patterns such as collecting large datasets to the client, row-wise Python work, and unnecessary UDF boundaries.

### Priority 2 — Advanced Snowflake SQL for pipeline developers

**Status:** Reviewed — existing coverage retained

A review of the existing SQL and Snowflake collections found that the core intended scenarios are already represented: deterministic window-based deduplication and tie handling (Q-SQL-WIN-002), analytical windows and ranking (Q-SQL-WIN-001), CDC/MERGE ordering and delete handling (Q-SF-CDC-001), semi-structured FLATTEN/type handling (Q-SF-SEM-001), and Query Profile-driven performance diagnosis (Q-SF-ARCH-001 and Q-SF-OPS-001). No extra question was added just to duplicate this material. Extend those entries if a concrete missing implementation case emerges.

The reviewed coverage includes:
- Deterministic `MERGE`, deduplication, late/out-of-order events, deletes, and SCD patterns.
- Window functions, top-N/latest-record logic, and tie/NULL behavior.
- `LATERAL FLATTEN`, nested `VARIANT` extraction, type conversion, and schema drift.
- Query Profile-driven tuning of joins, scans, pruning, spilling, and aggregation.
- Correctness and performance trade-offs for incremental versus full transformations.

### Priority 3 — Python application integration

**Status:** Completed as a user-directed session addition (Q-SF-PYCONN-001). The original scope is retained below for reference:

A focused Snowflake Connector for Python contribution covering:
- Connection/session lifecycle, parameter binding, transactions, and safe SQL construction.
- Large-result fetching, batching, query IDs, asynchronous execution, and cancellation.
- Retry classification, ambiguous commit handling, idempotency, and connection recovery.
- Unit/integration testing and observability in reusable ingestion frameworks.

### Priority 4 — Developer-level operational concerns

**Status:** Partially covered by Q-SF-PERF-001 (warehouse sizing, caches, clustering), Q-SF-DEPLOY-001 (deployment and environments), and an added cost-investigation follow-up in Q-SF-FWK-001. Masking and row-access policy behavior and secure sharing from a consumer perspective remain backlog.

Cover only what application developers need to make sound implementation decisions:
- Query tags, workload isolation concepts, warehouse selection, concurrency symptoms, and cost attribution.
- Least-privilege access patterns, masking/row-access policy behavior, and secure sharing from a consumer/developer perspective.
- Time Travel and cloning as recovery/testing tools, not account administration.

**Explicitly out of scope for this playbook's developer track:** user and role provisioning procedures, organization/account administration, account-level network/security configuration, resource-monitor administration, and administrator-only operational runbooks. Keep a narrow developer-facing explanation when a platform feature directly affects code or pipeline behavior.

## Current stopping milestone — Snowflake Developer Core v1

**Status:** Reached

This bounded milestone is complete:
1. Q-SF-SP-001 and its detailed answer have been added with reciprocal anchors and links.
2. Existing advanced SQL/Snowflake material has been reviewed. The core window/deduplication, CDC/MERGE, semi-structured FLATTEN, and Query Profile scenarios are already covered, so no duplicate question was created.
3. Snowflake topic navigation, master index, repository counts, and coverage notes have been updated.

**Stop Snowflake expansion here for now.** Return to the broader interview playbook rather than continuing to add Snowflake topics. The Python Connector contribution (Q-SF-PYCONN-001) is complete as recorded under Priority 3. Any genuinely missing developer-level operational/security scenarios remain future backlog, not prerequisites for this milestone. Do not try to make Snowflake exhaustive in this pass.

Version-sensitive platform behavior should be checked against current Snowflake documentation.
