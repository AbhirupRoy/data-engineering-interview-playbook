# End-to-End Metadata-Driven Ingestion Framework — Interview Exercise

<a id="q-practical-fw-001"></a>

## Q-PRACTICAL-FW-001 — Design, Implement, Test, and Recover an End-to-End Data Ingestion Framework

**Difficulty:** Senior / Staff  
**Category:** Python, metadata-driven ingestion, object storage, Snowflake, reliability, and testing  
**Question type:** End-to-end system design + implementation + failure injection

### Scenario

You are part of a central data engineering team. One Python framework is used by 100 application teams to ingest data from relational databases and APIs into object storage and Snowflake. Each team owns its source data and supplies approved metadata; the framework team owns the runtime, adapters, execution policy, validation, audit, and release process.

For this exercise, implement one entity called `orders`. The source provides change events. The framework must land immutable files in object storage, load a Snowflake staging area, validate and deduplicate events, apply changes to a target table, and expose an auditable run outcome.

The exercise is deliberately smaller than the production platform. Your design must explain how it would scale to thousands of entities without assuming unlimited workers, connections, or warehouse capacity.

### Input contract

Each source event contains:

| Field | Type | Meaning |
|---|---|---|
| order_id | string | Logical order key |
| source_version | integer | Monotonically increasing version for that order |
| event_id | string | Stable unique event identifier |
| event_ts | timestamp | Source event time |
| operation | string | UPSERT or DELETE |
| customer_id | string, nullable | Customer reference |
| amount | decimal(12,2), nullable | Order amount for UPSERT |

Sample events:

~~~json
[
  {"order_id":"O-100","source_version":1,"event_id":"E-1","event_ts":"2026-10-01T10:00:00Z","operation":"UPSERT","customer_id":"C-10","amount":"125.00"},
  {"order_id":"O-101","source_version":1,"event_id":"E-2","event_ts":"2026-10-01T10:01:00Z","operation":"UPSERT","customer_id":"C-11","amount":"80.00"},
  {"order_id":"O-100","source_version":2,"event_id":"E-3","event_ts":"2026-10-01T10:05:00Z","operation":"UPSERT","customer_id":"C-10","amount":"135.00"},
  {"order_id":"O-102","source_version":1,"event_id":"E-4","event_ts":"2026-10-01T10:06:00Z","operation":"UPSERT","customer_id":"C-12","amount":"45.00"},
  {"order_id":"O-101","source_version":2,"event_id":"E-5","event_ts":"2026-10-01T10:07:00Z","operation":"DELETE","customer_id":null,"amount":null}
]
~~~

Assume the source contract guarantees that `source_version` increases for each order and `event_id` is globally unique within this entity. If two different payloads have the same order_id and source_version, treat them as a data-quality conflict; do not choose an arbitrary winner.

After processing this sample, the logical target state must be:

| order_id | customer_id | amount | source_version |
|---|---|---:|---:|
| O-100 | C-10 | 135.00 | 2 |
| O-102 | C-12 | 45.00 | 1 |

O-101 is deleted. O-100's older version must not overwrite version 2.

### Primary assignment

Design the framework and implement a vertical slice for this entity. Your solution must address all of the following:

1. **Metadata contract:** Define the configuration that describes source, target, key, version field, operation mapping, schema, validation rules, and load mode. Explain which behavior is configurable and which remains controlled framework code.
2. **Python architecture:** Separate metadata validation, orchestration, source extraction, object storage, Snowflake access, transformation/validation, and audit. Show the interfaces and dependency direction.
3. **Extraction and file publication:** Define a stable batch identity and immutable object naming scheme. Explain how readers distinguish uploaded files from a committed batch.
4. **Snowflake ingestion:** Load files to a run-scoped staging area. Preserve source file, batch, and event identity. Explain rejected-record handling.
5. **Deterministic event application:** Detect conflicting versions, select the newest valid event per order, apply UPSERT and DELETE semantics, and prevent an older replay from overwriting newer target state.
6. **Run state and recovery:** Model run and attempt states. Explain what happens if the process crashes after upload, after COPY, after target DML, or before an external audit acknowledgement.
7. **Concurrency and scale:** Explain how you bound workers, connections, in-flight batches, source API/database pressure, and Snowflake workload concurrency.
8. **Observability and reconciliation:** Define the run-level and entity-level audit fields, metrics, alerts, and checks needed to prove completeness.
9. **Testing and delivery:** Provide unit, adapter-contract, integration, failure-injection, and CI tests. Explain what each test proves and does not prove.

### Progressive interviewer follow-ups

Ask these in order, adding each constraint only after the candidate has proposed an initial design:

1. The process crashes after uploading three of five files. What is durable, what is committed, and what does a retry do?
2. COPY loads the files, but Python times out before receiving the response. How do you determine whether loading occurred?
3. The target MERGE commits, but the process crashes before the external audit service records SUCCESS. Do you replay the batch?
4. A retry reprocesses O-100 version 1 after version 2 is already in the target. How do you prevent regression?
5. Two workers receive the same logical batch at nearly the same time. How do you prevent conflicting publication or duplicate state transitions?
6. A malformed event has a missing order_id. Do you fail the whole batch, quarantine the event, or publish partial data? Who decides?
7. One application team submits metadata containing arbitrary SQL. What do you accept, reject, and validate?
8. Throughput falls when concurrency increases from 20 to 100 workers. What measurements distinguish source throttling, Python saturation, object-store pressure, Snowflake queueing, and audit contention?
9. The framework upgrade changes the metadata schema. How do you support old and new consumers safely?
10. A candidate uses GenAI to generate the orchestration and SQL. What evidence would convince you the result is correct and safe?

### Required candidate deliverables

- Architecture diagram and explicit assumptions.
- Example versioned metadata document and its validation rules.
- Python package/module structure and representative interfaces.
- SQL or equivalent implementation for staging, conflict detection, deduplication, and target application.
- Run-state transition model and recovery decision table.
- Test plan with at least one concrete unit test and one integration/failure scenario.
- Explanation of scale limits, security boundaries, and operational trade-offs.

**Interviewer instruction:** Do not award full credit for a diagram or a list of services. Ask the candidate to trace one event from source to target, show the state at each boundary, and explain what happens when the acknowledgement is lost.

**Answer:** [Read the detailed answer](../answers/03-end-to-end-ingestion-framework-answers.md#q-practical-fw-001)
