# Source Inventory and Migration Notes

## Purpose

This record distinguishes material recovered from prior interview discussions from newly structured extensions. It prevents the playbook from presenting a partial retrieval as a complete archival migration.

## Sources inspected

### Current Project conversation files

The current conversation surface was listed. It contained no uploaded files.

### Personal Library

The available Library was listed and searched. It contained GenAI/Agentic AI learning roadmaps, a mind map, workflow-development material, and an unrelated Apache Iceberg repository archive. These are not primary interview-question banks for this playbook. They were not copied wholesale into the interview repository.

### Prior interview discussions available in conversation history/context

| Prior discussion | Recoverable material | Treatment |
|---|---|---|
| Python data engineering questions | Five-API extract/transform/load scenario; unit vs integration testing; S3/GCS safe writes; boto3 patching; database-fetch testing; PySpark questions; tough SQL/PySpark questions | Consolidated into Python/testing, ingestion, S3, PySpark, and SQL collections |
| Advanced Python Interview Qs | Mutable default argument behavior; follow-up about initialization inside `__init__`; top-three products per category with a 10% category-revenue threshold | Preserved as primary questions and grouped follow-ups |
| Snowflake Python Interview Questions | Experienced-level, subtle questions to test understanding versus blindly following GenAI suggestions; request for progressive answers with examples | Reflected in evaluation philosophy and scenario-based answer style; original full question list is not present in retrievable context |
| Snowflake Interview Questions | Stored procedures, query execution plan/profile, CDC, and semi-structured data | Consolidated into Snowflake question collection |

Some prior conversations are represented by titles and summaries rather than complete transcripts. Exact wording and every historical follow-up cannot therefore be guaranteed. Where original wording was available in context, it was preserved closely; otherwise, prompts are structured reconstructions or extensions.

## First consolidated tranche

The first tranche contains **26 primary questions**:

| Domain | Primary questions | Main themes |
|---|---:|---|
| Python and testing | 7 | Mutable defaults, references/copying, generators, API pipeline testing, database testing, boto3 mocking, client design |
| SQL | 3 | Top-N with threshold, deterministic deduplication, NULL-safe anti-joins |
| PySpark | 5 | Execution model, skewed joins, small files/partitioning, transformation tests, distributed windows |
| Snowflake | 5 | Micro-partitions, high-volume Snowflake-to-Oracle ingestion, Streams/Tasks/MERGE, VARIANT/FLATTEN, query profile |
| AWS/S3 | 2 | Object-store rename semantics, safe publication, idempotent restart |
| Data ingestion | 4 | Multi-API extraction, incremental watermarks, metadata-driven framework, full/incremental/CDC |
| **Total** | **26** | |

## Provenance labels for future work

- **Recovered:** the question or core scenario is explicitly present in a prior discussion.
- **Consolidated:** related prior prompts were combined without losing distinct intent.
- **Extended:** a new follow-up or scenario was added to test the same competency more deeply.
- **New:** added to fill an important coverage gap; not represented as historical user content.

Use provenance labels where traceability matters, not for every small wording edit.

## Known gaps to revisit

- Full historical Snowflake question set and its original progressive answer sequence.
- Additional Python questions on decorators, closures, context managers, concurrency, packaging, and API retry design if present in earlier discussions.
- Additional SQL exercises beyond the recovered top-N/window-function problem.
- Exact PySpark questions from the earlier discussion, summarized only as a request for similar/tough questions.
- Interview material in prior conversations not surfaced by current context or Library retrieval.

## Migration integrity

- No unrelated GenAI curriculum or workflow documentation was copied into the interview question bank.
- Existing topic structure and stable-ID rules were retained.
- Every question in the first tranche links to a separate answer section.
- Every answer section links back to its question.
- The coverage map reflects these domains as **In progress**, not complete.
- Update this inventory when further historical material is recovered or new question sets are added.
