# Topic Coverage Map

This map defines intended scope and current content status. Status refers to the presence and review of substantive question-answer pairs, not merely a topic README.

## Technical domains

| Domain | Intended coverage | Status |
|---|---|---|
| [Advanced Python](../01-python/README.md) | Language internals, data structures, concurrency, APIs, reliability, testing | In progress |
| [SQL and databases](../02-sql/README.md) | Query reasoning, windows, transactions, modeling, Hive, optimization | In progress |
| [PySpark and Apache Spark](../03-pyspark/README.md) | Execution model, serialization, optimization, memory, skew, Structured Streaming event time, watermarks, state, and recovery | In progress |
| [Snowflake](../04-snowflake/README.md) | Developer-focused SQL, Snowpark/Python, ingestion and CDC implementation, query performance, pipeline reliability, and application-level cost/security decisions; exclude administrator training | In progress |
| [AWS and cloud](../05-aws-cloud/README.md) | S3, IAM, EMR, Glue, DMS CDC, SQS, Kinesis, EventBridge, Lambda, Step Functions, operations, and cost | In progress |
| [Data ingestion](../06-data-ingestion/README.md) | APIs, databases, files, metadata-driven frameworks, recovery | In progress |
| [Streaming](../07-streaming/README.md) | Kafka, delivery semantics, event time, state, fault tolerance | Planned |
| [Lakehouse](../08-lakehouse/README.md) | File formats, XML, Parquet, Iceberg/Delta/Hudi, catalogs, metadata, evolution, CDC semantics, and multi-engine interoperability | In progress |
| [System design](../09-system-design/README.md) | Scalable data platforms, reliability, governance, architecture | Planned |
| [GenAI and agentic systems](../10-genai/README.md) | RAG, embeddings, vector databases, agents, evaluation, safety | In progress |
| [Practical challenges](../11-practical-challenges/README.md) | Coding, debugging, SQL, PySpark, ingestion, design exercises | In progress |
| [Evaluation framework](../12-evaluation-framework/README.md) | Rubrics, interview loops, evidence-based assessment | In progress |

## Current inventory

The maintained inventory contains **82 primary questions across ten counted domains**, each with a corresponding detailed answer section and reciprocal navigation. The domain distribution below is the current source of truth; contribution history and provenance are documented in the [source inventory](source-inventory.md).

## Repository integrity review

The current structural audit identifies 82 unique primary question IDs across 39 question files and 82 matching answer IDs across 39 answer files. No duplicate, missing, or orphaned IDs were found. This ID inventory check is separate from runtime validation of SQL/Python/Spark examples and from browser-level rendering checks for Markdown links.

This is a source-text and link-target check, not a claim that SQL/Python/Spark examples were executed, every external platform behavior was tested, or GitHub's rendered Markdown was browser-tested. No CI run is implied.

## Apache Iceberg engineering addition

Added Q-LAKE-ICE-001 and Q-LAKE-ICE-002 with matching detailed answers. The first addresses multi-engine Iceberg CDC table design, catalog and metadata mechanics, optimistic concurrency, delete semantics, schema/partition evolution, and Spark–Trino interoperability. The second addresses high-commit-rate operations, small files, maintenance safety, snapshot retention, orphan cleanup, and recovery. Both question entries link to their answer anchors, and both answer sections link back to their originating questions. The examples are instructional; they have not been executed against Spark, Trino, or an object-store environment.

## Current PySpark and AWS additions

Added Q-SPARK-STREAM-002 for stateful Structured Streaming design, event-time watermark semantics, bounded deduplication, multiple-input watermark policy, state observability, checkpoint compatibility, and late-event testing. Its answer explicitly distinguishes the one-sided watermark guarantee from a promise to drop every older event, and flags version-dependent API support.

Added Q-AWS-PIPE-001 for developer-facing event-driven ingestion architecture across SQS, Kinesis Data Streams, EventBridge, DMS CDC, S3 notifications, Lambda, Step Functions, Glue, and EMR. Added Q-AWS-LAKE-001 for Glue Data Catalog, Athena, Redshift Spectrum, Lake Formation, partition projection, Parquet pruning, schema deployment, and governed data access. Its answer focuses on delivery semantics, ordering scope, idempotency, partial batch failures, DLQs, backpressure, replay, and safe dataset publication—not account administration.

Both additions have dedicated question and answer files, matching stable IDs, explicit reciprocal anchors, and topic/master-index entries. Examples are instructional and have not been executed against an AWS account or Spark runtime.

## Focused PySpark quality pass

The PySpark collections received an initial technical-depth review and worked-example expansion. Existing question IDs and two-way links were preserved. The answer material now includes deterministic hot-key salting, effective AQE/shuffle configuration inspection, output-layout trade-offs, schema-aware pytest comparisons, replay-safe foreachBatch design, native-expression versus Python-UDF comparison, and closure-capture guidance.

PySpark remains **In progress**. The examples have been reviewed for conceptual consistency but have not been executed against a Spark runtime as part of this repository update. Remaining gaps are listed in the [PySpark topic README](../03-pyspark/README.md).

## End-to-end PySpark CDC pipeline exercise

Added Q-PRACTICAL-SPARK-001 under practical challenges with a linked detailed answer. The scenario covers multi-file Parquet/S3 input, deterministic CDC deduplication and delete handling, malformed-value and unknown-key quarantine, dimension uniqueness, skew-aware joins, aggregation, partitioned output, safe run publication, pytest, and Spark UI/physical-plan diagnosis. Question and answer use explicit reciprocal anchors. This is an instructional worked solution; the repository update did not execute it against a Spark runtime or S3 integration environment.

## Snowflake and Python framework engineering increment

Added Q-SF-FWK-001 and Q-PY-FWK-001 as separate progressive interview sequences with detailed worked answers and reciprocal explicit anchors. The Snowflake scenario covers workload isolation, Query Profile diagnosis, clustering decisions, file-level ingestion tracking, deterministic MERGE/replay semantics, transaction and audit recovery, Streams/Tasks, platform security, and cost attribution. The Python scenario covers package layout, dependency and artifact management, dependency inversion, metadata boundaries, bounded concurrency, retry classification, structured observability, unit versus integration testing, CI, and consumer deprecation. The contribution extends existing Snowflake and Python topic collections rather than duplicating the general senior ownership question. The examples are instructional; no Snowflake or external integration tests were executed as part of this repository update.

## End-to-end metadata-driven ingestion framework exercise

Added Q-PRACTICAL-FW-001 as an implementation-oriented interview exercise with a reciprocal detailed answer. It deliberately integrates existing Python, ingestion, object-storage publication, Snowflake, and testing material rather than restating their standalone questions. The scenario supplies a CDC event contract and expected current-state output, then probes metadata boundaries, immutable batch publication, deterministic version handling, delete tombstones, ambiguous commit recovery, concurrency limits, reconciliation, and failure-injection tests. The answer explicitly distinguishes platform guarantees from application-level protocols and calls out that a physical delete without retained version state can allow an older event to resurrect a row. The SQL/Python snippets are instructional and have not been executed against Snowflake or cloud infrastructure.

## Snowflake interview-session consolidation

Extended the existing Snowflake architecture/ingestion/CDC collection with Q-SF-PROC-001 on stored-procedure language selection, rights, transaction scope, safe dynamic SQL, testing, and operational boundaries. Existing Q-SF-ARCH-001, Q-SF-CDC-001, and Q-SF-SEM-001 now include deeper follow-ups and answer material for EXPLAIN versus actual Query Profile, standard-stream update/delete metadata, replay and staleness, and JSON/Avro/Parquet landing and schema handling. Existing IDs and reciprocal anchors were preserved. No Snowflake account was available to execute the illustrative SQL; platform claims were checked against current Snowflake documentation. **Historical checkpoint:** at this stage, Snowpipe/Snowpipe Streaming, Dynamic Tables, Snowpark, and secure sharing were still listed as gaps. Later increments added dedicated coverage for ingestion, Dynamic Tables/Streams/Tasks, and Snowpark. Snowflake remains In progress for remaining developer-facing gaps, including secure sharing and concrete version-specific implementation gaps; complete platform coverage is not the goal.

## Progress rules

- **Planned:** scope is defined; substantive content has not yet been added.
- **In progress:** useful question-and-answer pairs exist, but the domain is not yet comprehensively consolidated or fully reviewed.
- **Established:** the topic has a navigable question collection, linked detailed answers, reviewed examples, and adequate coverage for its intended scope.
- **Needs review:** content exists but needs technical, version, or link validation.

Do not mark a topic established based on a README or empty directory alone.

## Cross-topic themes

As the playbook grows, ensure that relevant topics collectively cover:
- Correctness, data quality, and reconciliation.
- Testing, observability, debugging, and operational ownership.
- Reliability, retries, idempotency, and recovery.
- Scale, performance, resource management, and cost.
- Security, access control, governance, and privacy.
- Trade-offs, alternatives, and responsible use of GenAI.


## Snowflake data protection and recovery increment

Added Q-SF-REC-001 with a separate detailed answer covering Time Travel query boundaries, statement-based recovery, UNDROP and name collisions, retention inheritance and object-type differences, Fail-safe limitations, zero-copy clone storage/dependency behavior, storage monitoring, and a non-production recovery exercise. The new question and answer use reciprocal explicit anchors. The SQL is instructional and has not been executed against a Snowflake account; platform behavior was checked against Snowflake's current documentation. Snowflake remains In progress because ingestion services, Dynamic Tables, Snowpark, secure sharing, and other operational areas still need dedicated coverage.


## Snowflake ingestion architecture increment

Added Q-SF-LOAD-001 with a separate detailed answer comparing bulk COPY INTO, Snowpipe file auto-ingest, and Snowpipe Streaming high-performance architecture. The answer covers file-load metadata and replay windows, backfill overlap, pipe recreation, Named versus Elastic Channels, offset-token coordination, rejected-row/checkpoint semantics, monitoring, cost, and safe migration. The question and answer use matching explicit anchors and reciprocal relative links. Technical behavior was checked against Snowflake documentation; SQL examples are instructional and were not executed against a Snowflake account. Snowflake remains In progress.


## Snowflake Dynamic Tables, Streams, and Tasks increment

Added Q-SF-DT-001 with a detailed answer comparing declarative Dynamic Tables with explicit Streams/Tasks orchestration. It covers target-lag semantics, refresh modes and incrementalization, dependency graphs, refresh monitoring and recovery, stream offsets/staleness/multiple consumers, triggered tasks, streams on incrementally refreshed Dynamic Tables, and transactional outbox design for external side effects. The question and answer use matching explicit anchors and reciprocal relative links. SQL is illustrative and has not been executed against a Snowflake account; version-sensitive platform details should be rechecked against the linked current Snowflake documentation before production use. Snowflake remains In progress.


## Snowflake developer-track scope decision

The Snowflake collection is explicitly scoped to experienced developers and data engineers who implement data pipelines, transformations, and Python integrations. Administrator-oriented topics such as account/user provisioning and organization-level configuration are not roadmap goals. Security, governance, and operational topics remain only where they materially affect application implementation.

The bounded next milestone is **Snowflake Developer Core v1**: add a substantive Snowpark Python question-and-answer pair, review and close only genuine Snowflake-specific advanced SQL gaps by extending existing material where possible, and update navigation/coverage. Then pause Snowflake expansion. The Python Connector and developer-level operational/security topics remain later backlog rather than prerequisites for this milestone.


## Snowflake Developer Core v1 milestone

Added Q-SF-SP-001 with a detailed answer on Snowpark Python execution boundaries, lazy DataFrame evaluation, set-based transformation design, UDF/UDTF/stored-procedure selection, dependency deployment, testing, Query Profile diagnosis, and retry-safe writes. The question and answer use matching explicit anchors and reciprocal relative links. The SQL examples are instructional and were not executed against a Snowflake account.

A focused review of the existing advanced SQL/Snowflake material found coverage for deterministic window-based deduplication and tie handling (Q-SQL-WIN-002), analytical ranking (Q-SQL-WIN-001), CDC/MERGE ordering and delete semantics (Q-SF-CDC-001), semi-structured FLATTEN and type handling (Q-SF-SEM-001), and Query Profile diagnosis (Q-SF-ARCH-001 and Q-SF-OPS-001). No duplicate standalone question was added. The developer-focused Snowflake Core v1 stopping milestone is reached; further Snowflake expansion is deferred.

## Current session consolidation — Python, Pandas, SQL, and Spark

Extended existing Python coverage for mutable defaults, instance initialization, object aliasing/copying, and generators rather than duplicating existing questions. Added Q-PY-DATA-001 for intermediate Pandas. Added Q-SQL-WIN-003 for running totals, LAG/LEAD, and frequency ranking; Q-SQL-AGG-001 covers ROLLUP, GROUPING, genuine NULLs, and large-data performance. Added Q-SPARK-MEM-001 for driver/executor memory and GC troubleshooting. The new question/answer pairs use explicit matching anchors and reciprocal links. Examples are instructional and require validation against the target SQL dialect and Spark/Pandas versions before execution.

## AWS Glue developer coverage

Added Q-AWS-GLUE-001 for developer-facing Glue ETL design: DynamicFrame/DataFrame boundaries, schema ambiguity and drift, bookmarks versus sink idempotency, IAM/KMS/TLS/logging security, testing, and worker/performance trade-offs. This is implementation and pipeline engineering coverage, not an AWS administrator question.


## Latest cross-domain additions

The current session adds five primary question-answer pairs: Q-PY-DATA-001 (Pandas), Q-SQL-WIN-003 (running totals/LAG/LEAD/frequency), Q-SQL-AGG-001 (ROLLUP/GROUPING), Q-SPARK-MEM-001 (driver/executor memory and GC), and Q-AWS-GLUE-001 (Glue developer engineering). Existing Python questions Q-PY-ADV-001/002/003 were reused rather than duplicated. Reciprocal anchors and topic navigation were added for the new pairs. **Historical checkpoint:** repository-wide link validation was still pending immediately after this addition. The later repository-integrity review above records the source-text ID and link-target checks; GitHub rendered-page/browser validation remains unverified.

## SQL window aggregation extension

Added Q-SQL-WIN-004 for daily sales, month-to-date cumulative sales, and each order's percentage of its full calendar-month total. The answer defines the order-grain output, aggregates to daily grain before the MTD window, includes sample data and expected output, and addresses partial-month filters, NULLs, refunds, decimal precision, and zero denominators. The 500-million-row follow-up covers pruning, early aggregation, output grain, CTE materialization, maintained summaries, and actual-plan validation. SQL is illustrative; date-truncation and bind syntax must be adapted to the target engine.


## Cross-engine SQL tuning addition

Added Q-SQL-TUNE-001 as a new SQL question-and-answer pair. It uses one shared query for Spark SQL and Snowflake, with a monthly product/category revenue scenario, threshold-before-ranking semantics, deterministic tie handling, sample data, expected output, join-cardinality and SCD2 caveats, and engine-specific plan diagnosis. The answer distinguishes logical query portability from physical execution differences. SQL is instructional and has not been executed against Spark or Snowflake in this contribution.

## Snowflake and Python interview-guide integration

Eleven primary question-and-answer pairs were added from an experienced-level interview guide for Snowflake and Python data engineering, after checking each candidate question against existing entries: Q-SF-PERF-001, Q-SF-INTEG-001, Q-SF-DEPLOY-001, Q-SF-PYCONN-001, Q-PY-TIME-001, Q-PY-TEST-004, Q-PY-TEST-005, Q-PY-FWK-002, Q-PRACTICAL-SF-001, Q-EVAL-FLOW-001, and Q-EVAL-AI-001. A cost-investigation follow-up was added to Q-SF-FWK-001. Guide questions already covered by existing entries were not re-added; the [source inventory](source-inventory.md) maps each one.

Verification performed: Snowflake behaviors that change by version (constraint enforcement, deterministic MERGE rules, result-cache conditions, `CREATE OR REPLACE` and grants, connector binding and authentication, usage-view latency) were checked against Snowflake's published documentation during this increment. Python examples in the answers (time utilities, connector wrapper, ephemeral-schema helpers, coverage and property-test demonstration, configuration registry, and the repaired loader) were executed as unit tests with `pytest` against fake connections and, for SQL logic, DuckDB. No Snowflake account was available, so Snowflake-specific SQL and runtime behavior are documentation-based and flagged as such in each answer. Subsequent technical-audit edits added validation cases to the Python time utility and CI schema janitor; those expanded examples have not yet been rerun as complete suites. That earlier checkpoint counted 77 primary questions and 77 answers. It is superseded by the current 80-ID structural inventory documented in the Repository integrity review above. This is not a claim that GitHub's rendered Markdown was browser-tested.
