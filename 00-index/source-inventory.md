# Source Inventory and Migration Notes

## Purpose

Track which interview material has been recovered from Project chat sessions, consolidated, extended, or newly added. The source of this playbook is the user's prior interview-question conversations in the **Data engineering interview playbook Project**—not uploaded files.

## Project chat sessions used so far

| Prior chat session | Recoverable material | Repository destination |
|---|---|---|
| Current session — Python, SQL, PySpark, ingestion, and observability consolidation | Production JSON logging and correlation IDs; dependency conflicts and reproducible environments; GIL, threads, processes, and asyncio; unit/integration testing and boto3 mocking; SCD Type 2 with out-of-order events; deterministic deduplication; Spark UDF overhead; Structured Streaming replay/checkpoint/sink semantics; S3 publication consistency; API watermarks, retries, idempotency, and recovery | Python (Q-PY-OBS-001, Q-PY-DEP-001, Q-PY-CONC-001); SQL (Q-SQL-SCD-001); PySpark (Q-SPARK-PERF-003, Q-SPARK-STREAM-001); existing ingestion and S3 questions extended |
| Python data engineering questions | Five-API extraction and transformation; unit/integration testing; S3/GCS safe writes; boto3 client patching; database-fetch tests; PySpark and SQL interview prompts | Python, SQL, PySpark, AWS/S3, and ingestion |
| Advanced Python Interview Qs | Mutable default arguments; follow-up comparing function defaults with instance initialization; top-three products per category with a 10% category-revenue threshold | Python and SQL |
| Snowflake Python Interview Questions | Experienced-level, subtle questions that reveal whether candidates understand their implementation or blindly follow GenAI; request for progressive answers and examples | Evaluation approach and Snowflake question development |
| Snowflake Interview Questions | Stored procedures, query execution plans/profiles, CDC, and semi-structured data | Snowflake |

The accessible context includes summaries of some older chats rather than every complete transcript. Do not claim verbatim recovery where only a summary is available. Preserve exact prompts and follow-ups whenever their original chat content is available; otherwise identify additions as consolidated, reconstructed, or extended.

## First consolidated tranche

The initial tranche contained 26 primary questions; the repository now contains **32 primary questions** after adding Q-PY-OBS-001 and five further questions consolidated from this session:

| Domain | Questions |
|---|---:|
| Python and testing | 10 |
| SQL | 4 |
| PySpark | 7 |
| Snowflake | 5 |
| AWS/S3 | 2 |
| Data ingestion | 4 |
| **Total** | **32** |

## Provenance labels

- **Recovered:** prompt or core scenario is explicitly available in a Project chat.
- **Consolidated:** related chat prompts are combined while preserving their distinct intent.
- **Extended:** new follow-ups or examples deepen a recovered question.
- **New:** added to fill a documented coverage gap; do not present as historical user content.

## Known chat-history gaps

Some Project conversations are currently represented in accessible context only by title or summary. Revisit those sessions when their full content is available, especially:

- The complete Snowflake experienced-level question set and its original progressive answers.
- The exact PySpark and SQL follow-ups from the Python data engineering questions session.
- Any additional historical Python, SQL, Snowflake, or system-design questions not represented in the current summaries.

## Migration integrity

- The Project's prior chat sessions are the source material.
- Keep each primary question and its follow-ups together in question files.
- Keep detailed answers in separate files, linked in both directions.
- Preserve examples, schemas, sample data, expected outputs, and interviewer evaluation signals.
- Add new material only when it improves coverage; do not disguise it as recovered history.
- Keep topic status **In progress** until the domain is comprehensively consolidated and reviewed.
