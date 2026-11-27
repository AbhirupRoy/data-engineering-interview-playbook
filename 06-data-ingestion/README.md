# Data Ingestion and Frameworks

**Scope:** Reliable ingestion from APIs, databases, object stores, SaaS platforms, and enterprise sources into analytical data platforms.

## Question collections

- [API ingestion and framework design](questions/01-api-ingestion-reliability-and-framework-design.md) — multi-API extraction, incremental watermarks, metadata-driven frameworks, and full/incremental/CDC trade-offs.

## Detailed answer collections

- [API ingestion and framework design — detailed answers](answers/01-api-ingestion-reliability-and-framework-design-answers.md)

## Planned coverage

- REST APIs, pagination, authentication, rate limits, and incremental extraction.
- Full loads, watermarks, CDC, backfills, and late-arriving changes.
- Metadata-driven and configuration-driven ingestion frameworks.
- Schema inference, schema evolution, mappings, validation, and data quality.
- Retries, idempotency, checkpoints, recovery, and dead-letter handling.
- Database and file ingestion, reconciliation, observability, and operational controls.
- Testing external integrations and isolating source-system dependencies.

Practical questions should expose source-system constraints and require candidates to reason about correctness, restartability, and operational ownership.
