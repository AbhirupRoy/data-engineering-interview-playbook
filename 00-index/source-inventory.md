# Source Inventory and Migration Notes

## Purpose

Track which interview material has been recovered from Project chat sessions, consolidated, extended, or newly added. The source of this playbook is the user's prior interview-question conversations in the **Data engineering interview playbook Project**—not uploaded files.

## Project chat sessions used so far

| Prior chat session | Recoverable material | Repository destination |
|---|---|---|
| Current session — Python, SQL, PySpark, ingestion, and observability consolidation | Production JSON logging and correlation IDs; dependency conflicts and reproducible environments; GIL, threads, processes, and asyncio; unit/integration testing and boto3 mocking; SCD Type 2 with out-of-order events; deterministic deduplication; Spark UDF overhead; Structured Streaming replay/checkpoint/sink semantics; S3 publication consistency; API watermarks, retries, idempotency, and recovery | Python (Q-PY-OBS-001, Q-PY-DEP-001, Q-PY-CONC-001); SQL (Q-SQL-SCD-001); PySpark (Q-SPARK-PERF-003, Q-SPARK-STREAM-001); existing ingestion and S3 questions extended |
| Senior Data Engineer interview framework — PySpark, Python, EMR, Delta Lake, file formats, ingestion, and GenAI/agentic AI | Large-scale Spark processing and skew; metadata-driven ingestion; EMR/EMR Serverless operations and cost; Delta Lake CDC MERGE, optimistic concurrency, small files, compaction, VACUUM/time travel; Parquet internals and format trade-offs; large-scale reconciliation; GenAI-assisted engineering and agent guardrails; practical exercises; evaluation signals | AWS: Q-AWS-EMR-001; Lakehouse: Q-LAKE-DELTA-001/002 and Q-LAKE-FORMAT-001/002/003; GenAI: Q-GENAI-DATA-001/002/003; practical challenges: Q-PRACTICAL-DE-001/002; evaluation: Q-EVAL-SENIOR-001. Existing PySpark, ingestion, and AWS questions cover overlapping scenarios |
| Python internals discussion | Duck typing and the use of structural contracts for pluggable ingestion adapters | Python: Q-PY-ADV-004 |
| PySpark internals discussion | Pickle/serialization, Py4J, Python/JVM boundaries, Scala trade-offs, and schema-on-read versus schema-on-write | PySpark: Q-SPARK-INT-001 |
| Hive and warehouse engineering discussion | Hive data model design, partitioning, bucketing, ORC/Parquet, statistics, MapReduce versus Tez, query optimization, security, and Tez DAG failure diagnosis | SQL: Q-SQL-HIVE-001/002 (including authorization follow-up); dimensional modeling: Q-SQL-MODEL-001; service-specific HA depth remains a gap |
| Python data engineering questions | Five-API extraction and transformation; unit/integration testing; S3/GCS safe writes; boto3 client patching; database-fetch tests; PySpark and SQL interview prompts | Python, SQL, PySpark, AWS/S3, and ingestion |
| Advanced Python Interview Qs | Mutable default arguments; follow-up comparing function defaults with instance initialization; top-three products per category with a 10% category-revenue threshold | Python and SQL |
| Snowflake Python Interview Questions | Experienced-level, subtle questions that reveal whether candidates understand their implementation or blindly follow GenAI; request for progressive answers and examples | Snowflake: Q-SF-FWK-001; Python: Q-PY-FWK-001; detailed answer collections in both topics. Extended by the later session below |
| Current session — Snowflake Interview Questions | Stored procedures, execution plans/Query Profile, CDC, semi-structured JSON/Avro/Parquet, data recovery, file/row ingestion, and declarative transformation orchestration, plus Snowpark Python developer implementation | Snowflake: Q-SF-PROC-001, Q-SF-REC-001, Q-SF-LOAD-001, Q-SF-DT-001, and Q-SF-SP-001 added; Q-SF-ARCH-001, Q-SF-CDC-001, and Q-SF-SEM-001 extended with detailed answers and reciprocal links |
| Current session — end-to-end ingestion framework interview exercise | Cross-topic practical exercise integrating Python orchestration, metadata contracts, object-store publication, Snowflake staging/CDC, replay, failure recovery, testing, and GenAI validation | Practical challenges: Q-PRACTICAL-FW-001; detailed answer in the paired answer collection |
| Current session — Snowflake and Python interview guide, staged flow (user-directed upload) | An interviewer's guide of 27 staged questions (project anchor, framework setup, Snowflake scenarios, Python, testing, CI/CD, a code-review exercise, and AI-usage probes) with premise traps and a genuine-versus-recitation scoring sheet | Consolidated against existing entries first; only non-duplicate material was added: Snowflake Q-SF-PERF-001, Q-SF-INTEG-001, Q-SF-DEPLOY-001, Q-SF-PYCONN-001; Python Q-PY-TIME-001, Q-PY-TEST-004, Q-PY-TEST-005, Q-PY-FWK-002; practical Q-PRACTICAL-SF-001; evaluation Q-EVAL-FLOW-001, Q-EVAL-AI-001. Also a cost-investigation follow-up added to Q-SF-FWK-001. Question intent is **Recovered**; the answers, examples, and code are **New** and written for this repository |

The accessible context includes summaries of some older chats rather than every complete transcript. Do not claim verbatim recovery where only a summary is available. Preserve exact prompts and follow-ups whenever their original chat content is available; otherwise identify additions as consolidated, reconstructed, or extended.



## 2026-12-09 technology-level consolidation checkpoint

- AWS Glue: recovered all five original question sources and three answer sources from Git history; consolidated candidate prompts and interviewer guidance are separated into one question file and one answer file. Structural link/anchor checks passed. Full semantic and technical review remains pending.
- Amazon S3: recovered the original question and answer sources from Git history; consolidated pair retains all three primary question IDs, all three answer sections and all three follow-up answer anchors. Structural link/anchor checks passed. Full technical review remains pending.
- EMR, event-driven ingestion, data lake/catalog, and Step Functions/Lambda: technology-specific pairs exist, but original-source lossless comparisons have not yet been completed. Do not label these migrations verified.
- PySpark: still has multiple question and answer files; consolidation into one question file and one answer file remains outstanding.

## Current inventory

The current maintained inventory contains **83 primary questions**, each represented by a unique question anchor and a matching detailed answer anchor. The domain distribution below is the authoritative count. Earlier contribution totals in historical notes are retained for provenance only and should not be treated as a running count. The current structural audit found 83 question IDs and 83 matching answer IDs across 40 question files and 40 answer files, with no duplicate, missing, or orphaned IDs.

| Domain | Questions |
|---|---:|
| Python and testing | 17 |
| SQL, Hive, and dimensional modeling | 11 |
| PySpark | 10 |
| Snowflake | 15 |
| AWS/S3, Glue, and EMR | 7 |
| Data ingestion | 4 |
| Lakehouse / Delta / file formats / XML | 8 |
| GenAI and agentic engineering | 3 |
| Practical challenges | 5 |
| Interview evaluation | 3 |
| **Total** | **83** |

## Provenance labels

- **Recovered:** prompt or core scenario is explicitly available in a Project chat.
- **Consolidated:** related chat prompts are combined while preserving their distinct intent.
- **Extended:** new follow-ups or examples deepen a recovered prompt.
- **New:** added to fill a documented coverage gap; do not present as historical user content.

## Remaining consolidation and review work

The following areas from the interview discussion still need deeper coverage or review; their existence in topic READMEs does not mean all prompts have been fully consolidated:

- EMR/EMR Serverless: additional detailed scenarios for autoscaling, bootstrap/dependency lifecycle, IAM/networking, and failure recovery.
- Lakehouse: Iceberg and Hudi architecture comparison, catalogs, metadata/manifest internals, schema and partition evolution, and table-format commit protocols.
- Hive: deeper service-specific HA/split-brain scenarios tied to a concrete metastore, catalog, and coordination architecture; authorization concepts are covered at an introductory level.
- GenAI: deeper Qdrant/vector retrieval, evaluation datasets, agent workflow orchestration, and security threat models.
- Practical exercises: complete runnable PySpark/SQL test fixtures and a larger skewed-data exercise. Q-PRACTICAL-FW-001 adds an integrated design/implementation/recovery exercise; its illustrative SQL and Python snippets still need executable reference fixtures and environment-backed validation.
- Further Snowflake depth remains: masking and row-access policy behavior and secure sharing from a developer perspective, and any concrete version-specific implementation gaps. Snowpark Python now has a dedicated developer question. Dynamic Tables versus Streams/Tasks and COPY INTO/Snowpipe/Snowpipe Streaming also have dedicated questions. Stored-procedure language selection, rights, transaction boundaries, Time Travel/Fail-safe recovery, zero-copy cloning, query profiling, CDC, and semi-structured formats have dedicated or extended coverage. Snowflake Developer Core v1 is the current stopping point; do not treat complete platform coverage as a goal.
- Any additional historical Python, SQL, Snowflake, or system-design questions not represented in the accessible summaries.

### Mapping of the staged interview guide to repository entries

Every question from the staged guide is accounted for. Questions that duplicated existing material were not re-added; they point to the existing entry.

| Guide stage and question | Repository entry |
|---|---|
| 1. Anchor in a real project | Existing: Q-EVAL-SENIOR-001; technique summarized in Q-EVAL-FLOW-001 |
| 2. Day-one framework setup (Q1) | Existing: Q-PY-FWK-001 |
| 2. Config-driven versus code-driven (Q2); over-abstraction and connector wrapper (Q3) | New: Q-PY-FWK-002 |
| 3. Clustering trap (Q4), warehouse sizing (Q5), caching (Q6) | New: Q-SF-PERF-001 |
| 3. Primary key not enforced (Q7), MERGE failure (Q8) | New: Q-SF-INTEG-001 |
| 3. `CREATE OR REPLACE` deployment landmine (Q9) | New: Q-SF-DEPLOY-001 |
| 3. Loading design (Q10) | Existing: Q-SF-LOAD-001 |
| 3. Streams and `SELECT` (Q11) | Existing: Q-SF-CDC-001 and Q-SF-DT-001 |
| 3. RBAC and pipeline role (Q12); connector authentication (Q14); identifier binding (Q15); retries and ambiguous timeouts (Q16); large-result handling (Q17) | New: Q-SF-PYCONN-001 (with the shared-framework angle in existing Q-SF-FWK-001) |
| 3. Cost investigation (Q13) | Extended: Q-SF-FWK-001 follow-up 12 and answer section 10a |
| 4. Logging and observability (Q18) | Existing: Q-PY-OBS-001 |
| 4. Mutable defaults (Q19, first half) | Existing: Q-PY-ADV-001 |
| 4. Naive versus aware datetimes (Q19, second half); time-dependent tests (Q24) | New: Q-PY-TIME-001 |
| 5. Mock versus real (Q20) | Existing: Q-PY-TEST-002 and Q-PY-TEST-003 |
| 5. Ephemeral integration environments (Q21); scenario matrix (Q22) | New: Q-PY-TEST-004 |
| 5. 90% coverage (Q23) | New: Q-PY-TEST-005 |
| 6. Schema promotion (Q25); production-like data (Q27) | New: Q-SF-DEPLOY-001 |
| 6. Three days of bad data (Q26) | Existing: Q-SF-REC-001 |
| 7. Code-review exercise | New: Q-PRACTICAL-SF-001 |
| 8. AI usage questions; premise traps; scoring sheet | New: Q-EVAL-AI-001 and Q-EVAL-FLOW-001 |

### Corrections made in this increment

- Constraint enforcement: an early draft of the interview guide said Snowflake enforces only NOT NULL. Current documentation shows NOT NULL and CHECK are enforced on standard tables, and hybrid tables enforce primary, unique, and foreign keys. The repository entry reflects the documentation.
- The previous inventory text said an audit "found 65" and later states 66; the structural check of the pre-increment tree counted 66 primary questions (SQL has 11), consistent with the 66 total.
- Two cross-links between the dimensional-modeling question and answer files pointed to non-existent file names (`02-dimensional-modeling*.md`); they now point to the existing `03-dimensional-modeling` files.

## Latest PySpark and AWS additions

| Current session — PySpark Structured Streaming follow-up | Event-time windows, watermark guarantees and limitations, bounded deduplication, state cleanup, stream-stream joins, multiple-watermark policy, checkpoint compatibility, state metrics, and late-event tests | Added Q-SPARK-STREAM-002 with a dedicated detailed answer. The answer is version-aware and explicitly avoids treating watermark delay as a hard guarantee to discard all older events. Examples are instructional and were not executed against a Spark runtime. |
| Current session — AWS event-driven ingestion follow-up | Choosing between SQS, Kinesis Data Streams, and EventBridge; DMS CDC; S3 event notifications; Lambda versus Glue/EMR; Step Functions; retries, DLQs, backpressure, idempotency, and publication | Added Q-AWS-PIPE-001 with a dedicated detailed answer. The focus is data-engineering implementation and delivery semantics, not AWS administration. No AWS account integration tests were run. |

| Current session — AWS analytics and data lake follow-up | Glue Data Catalog versus S3 storage, crawler versus explicit schema management, Athena partition projection and scan-cost diagnosis, Redshift Spectrum, Lake Formation governance, and Iceberg interoperability | Added Q-AWS-LAKE-001 with a dedicated detailed answer. The material is developer-focused and distinguishes catalog metadata, storage, query execution, and layered authorization. Service-specific permissions and engine support must be validated for the deployed integration; no AWS account tests were run. |

## Migration integrity

- The Project's prior chat sessions are the source material.
- Keep each primary question and its follow-ups together in question files.
- Keep detailed answers in separate files, linked in both directions.
- Preserve examples, schemas, sample data, expected outputs, and interviewer evaluation signals.
- Add new material only when it improves coverage; do not disguise it as recovered history.
- Keep topic status **In progress** until the domain is comprehensively consolidated and reviewed.

| Current session — Python, SQL, Pandas, PySpark, and platform interview discussion | Mutable defaults and __init__ behavior; shallow/deep copy; generators; Pandas practical operations; running totals, frequency ranking, LEAD/LAG, ROLLUP/GROUPING; Spark driver/executor OOM, GC, caching and optimization; Glue DynamicFrame/DataFrame, Glue security, data modeling, JSON parsing, Scala/Java concepts | Existing Q-PY-ADV-001/002/003 reused; new Pandas Q-PY-DATA-001, SQL Q-SQL-WIN-003 and Q-SQL-AGG-001, and Spark Q-SPARK-MEM-001 added. Remaining prompts require relevance and duplication review. This row records session provenance; it does not claim every historical prompt has been added.

| Current session — AWS Glue prompts | DynamicFrame versus Spark DataFrame; encryption and security in Glue processing pipelines | Added Q-AWS-GLUE-001 with detailed developer-oriented answer covering schema resolution, bookmark limitations, IAM/KMS/TLS, logging, replay safety, tests, and performance. |

| Current session — SQL window aggregation follow-up | Daily sales, month-to-date running total, and per-order percentage contribution to monthly sales; optimization for 500 million rows | Added Q-SQL-WIN-004 to the analytical SQL question/answer collection with sample data, expected output, grain clarification, edge cases, and large-scale optimization reasoning. |


| Current session — cross-cloud object publication follow-up | Provider-aware safe publication of multi-object Parquet datasets across S3 and GCS; conditional writes, manifests, generation/version preconditions, stale writers, and failure recovery | Q-AWS-OBJ-001 is paired with a detailed answer section in the existing S3/object-storage answer collection. |


### Inventory correction after link audit

A later structural review identified Q-AWS-OBJ-001 (S3/GCS object publication) and Q-PRACTICAL-SPARK-001 (PySpark CDC lakehouse pipeline), both of which have matching detailed answer sections. The earlier intermediate count of 65 is superseded by the current inventory of 83 primary questions shown above.


| Current session — cross-engine SQL tuning interview question | Monthly product/category revenue; threshold-before-ranking; deterministic top-N; shared Spark SQL and Snowflake query; physical-plan tuning, SCD2 correctness, join fan-out, and late-data handling | Added Q-SQL-TUNE-001 with a separate detailed answer and reciprocal explicit anchors. The sample SQL is instructional and was not executed against Spark or Snowflake in this contribution. |
| Current session — lakehouse table-format selection | Compare Iceberg, Delta Lake, and Hudi for multi-engine CDC workloads; metadata/commit models, delete representations, incremental/CDC semantics, protocol compatibility, maintenance, and interoperability testing | Added Q-LAKE-FORMAT-001 with a separate detailed answer and reciprocal explicit anchors. The comparison is version-sensitive and instructional; no Spark, Flink, Trino, Iceberg, Delta, or Hudi runtime was executed in this contribution. |

## AWS / Cloud consolidation — 9 December 2026

The AWS / Cloud topic has been consolidated into two primary navigation files:

- `05-aws-cloud/questions/aws-cloud-interview-questions.md` — candidate-facing content moved from all 10 original AWS question files.
- `05-aws-cloud/answers/aws-cloud-interview-answers.md` — detailed content moved from all 8 original answer files, plus the interviewer-only answer key and scoring rubric formerly embedded in the Glue video-call question file.

The migration preserves the original primary question IDs and answer-section anchors, progressive follow-ups, code/YAML/JSON examples, tables, scoring rubrics, red flags, references, and cross-topic references. The original 10 question paths and 8 answer paths remain as compatibility pointer files with legacy anchors so existing repository links and bookmarks continue to resolve.

The AWS topic README and master index now point to the consolidated collections. This was a structural move only: technical content was not intentionally rewritten as part of the consolidation. The new consolidated question and answer files were created on `main`; compatibility pointers and indexes were updated directly on `main`. Link and ID validation remains a final verification step before this topic is marked complete.


## AWS technology-level consolidation — 9 December 2026

The AWS-wide question and answer collections were too broad for the required navigation model. The user clarified that every technology must have one candidate-facing question file and one separate interviewer-answer file, with related questions grouped into sections inside those files.

Completed and verified as present on `main`:
- AWS Glue: `05-aws-cloud/questions/aws-glue-questions.md` and `05-aws-cloud/answers/aws-glue-answers.md`. Includes Glue fundamentals, service-agnostic PySpark migration, senior production grilling, five video-call elimination scenarios, seven job-type/runtime/CloudFormation/CI/CD questions, and the VPC/ENI lifecycle incident.
- Amazon S3: `05-aws-cloud/questions/s3-questions.md` and `05-aws-cloud/answers/s3-answers.md`. Includes three primary questions and their follow-up answer sections.

The Glue question and answer anchors were cross-checked after correcting the five video-call answer IDs. The S3 question/answer anchor links were also checked. Legacy Glue and S3 paths now redirect to the technology-specific collections.

Not yet complete:
- EMR/EMR Serverless, event-driven ingestion, data lake/catalog/query engineering, and Step Functions/Lambda still need their own technology-level question/answer pairs.
- The broad AWS files remain as retained archive/recovery sources and are not the preferred navigation entry point.
- A repository-wide link audit and content-by-content source/target losslessness audit has not yet been completed. Do not describe the entire AWS migration as complete.


## PySpark technology-level consolidation — 9 December 2026

The four original PySpark question files and three original answer files have been combined into:
- `03-pyspark/questions/pyspark-questions.md` — all candidate-facing questions, including the 10–15-year video-call elimination round.
- `03-pyspark/answers/pyspark-answers.md` — detailed answers, progressive follow-ups, interviewer guidance, scoring, red flags, worked examples and references.

Original question and answer anchors were retained. The consolidated files were re-fetched after updates: all 15 question anchors and 25 answer/follow-up anchors are unique, and all internal question↔answer links resolve. The candidate question file contains no interviewer answer key, scoring rubric or interviewer-only instruction sections. The PySpark README and master index point to the consolidated files. Legacy source files remain untouched as recovery copies. Technical accuracy review remains separate from this structural consolidation.
