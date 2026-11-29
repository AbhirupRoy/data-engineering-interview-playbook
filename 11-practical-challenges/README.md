# Practical Coding and Design Challenges

**Scope:** Hands-on exercises that test implementation, debugging, SQL reasoning, distributed processing, and engineering judgment.

## Question collections

- [Practical data engineering exercises](questions/01-practical-data-engineering.md) — customer/transaction transformation, deterministic deduplication, top-N by city, PySpark code review, skew, and safe publication.
- [End-to-end PySpark CDC pipeline](questions/02-pyspark-cdc-lakehouse-pipeline.md) — multi-file Parquet/S3 input, CDC deduplication and deletes, quarantine, skew-aware joins, aggregation, safe publication, and tests.
- [End-to-end metadata-driven ingestion framework](questions/03-end-to-end-ingestion-framework.md) — Python orchestration, immutable object publication, Snowflake staging and CDC application, version/tombstone correctness, ambiguous-commit recovery, testing, and scale.
- [Review an AI-generated Snowflake loader](questions/04-ai-generated-snowflake-loader-review.md) — prioritized code review of a generated loader (credentials, injection, duplicate source rows, staging collisions, row-by-row writes), followed by a tested repair.

## Detailed answer collections

- [Practical data engineering exercises — detailed answers](answers/01-practical-data-engineering-answers.md)
- [End-to-end PySpark CDC pipeline — detailed answers](answers/02-pyspark-cdc-lakehouse-pipeline-answers.md)
- [End-to-end metadata-driven ingestion framework — detailed answers](answers/03-end-to-end-ingestion-framework-answers.md)
- [Review an AI-generated Snowflake loader — detailed answers](answers/04-ai-generated-snowflake-loader-review-answers.md)

## Planned coverage

- Python coding, API extraction, transformations, and robust clients.
- Unit, integration, contract, and end-to-end testing.
- SQL exercises with schemas, sample data, and expected output.
- PySpark transformations, correctness, performance, and skew.
- S3/object-store safe writes and restartable ingestion.
- Debugging, code review, refactoring, and failure analysis.
- End-to-end data pipeline and system design exercises.

Each exercise should specify inputs, outputs, constraints, assumptions, expected behavior, tests, and evaluation criteria. Keep detailed solutions in the corresponding answer files.
