# API Ingestion and Framework Design — Detailed Answers

<a id="q-ing-api-001"></a>

## Q-ING-API-001 — Build a Reliable Multi-API Extractor

[Back to question](../questions/01-api-ingestion-reliability-and-framework-design.md#q-ing-api-001)

### Architecture

Separate source-specific adapters from common orchestration:

- Each adapter owns authentication, endpoint parameters, pagination protocol, response parsing, and source-specific error mapping.
- A shared HTTP layer owns timeouts, connection pooling, telemetry, and bounded retry mechanics.
- A transformation layer maps source payloads into a versioned canonical schema.
- A validation layer checks required fields, types, constraints, and quality rules.
- A sink layer writes data using a documented idempotency/publication contract.
- An orchestrator owns concurrency, run state, checkpoints, and partial-failure policy.

### Retry and rate limits

Use bounded exponential backoff with jitter for transient failures, respect `Retry-After` when supplied, and enforce an overall deadline. A 429 is a rate-limit signal; retrying immediately worsens the condition. Many 4xx responses are permanent until input or credentials change. Do not retry non-idempotent operations without an idempotency key or reconciliation.

### Partial failure

Choose the contract explicitly:
- **All-or-nothing logical batch:** publish only when every required source succeeds.
- **Independent source batches:** publish successful sources with per-source status, then retry failed sources independently.
- **Degraded publication:** publish partial data only when downstream consumers can see and accept completeness metadata.

Never report success if required sources failed silently. Emit source-level row counts, latency, retry count, page count, error class, and freshness.

### Evaluation

A strong candidate defines boundaries, bounded concurrency, source isolation, and the publication contract. They should not put five API loops into one monolithic function.

<a id="q-ing-api-002"></a>

## Q-ING-API-002 — Incremental API Extraction Without Losing or Duplicating Data

[Back to question](../questions/01-api-ingestion-reliability-and-framework-design.md#q-ing-api-002)

### Watermark strategy

A naive strategy reads records where `updated_at > last_watermark` and then sets the watermark to the maximum timestamp seen. This can lose records if updates arrive late, timestamps have coarse precision, or pagination is not stable.

A safer pattern uses an overlap window:

`lower_bound = last_successful_watermark - overlap`

Read a bounded interval up to a captured upper bound, deduplicate by stable source ID and source version/update sequence, and make sink writes idempotent. Advance the durable watermark only after the extracted interval is successfully published and reconciled.

### Cursor and ordering

Use the API's documented cursor/snapshot semantics. If the API does not guarantee stable ordering or snapshot pagination, concurrent changes can shift page boundaries. Prefer server-issued continuation tokens tied to a consistent result set. If unavailable, use overlapping extraction plus deduplication and periodic reconciliation, while documenting residual guarantees.

### A safe run-state sequence

The important ordering is: capture the extraction interval, read all pages, write the interval idempotently to durable staging, validate it, publish it, and only then advance the committed watermark. Do not advance the watermark when a page has merely been fetched into process memory.

Illustrative orchestration pseudocode:

~~~python
def run_incremental(adapter, sink, state, overlap, now):
    previous = state.read_committed_watermark()
    lower = previous - overlap
    upper = now  # freeze the upper bound for this run
    run_id = state.start_run(lower=lower, upper=upper)

    try:
        records = adapter.fetch_all_pages(lower=lower, upper=upper)
        normalized = normalize_and_validate(records)
        deduplicated = deduplicate_by_source_key_and_version(normalized)

        # Must be idempotent for this run/window and stable source keys.
        sink.write_staging(run_id, deduplicated)
        sink.validate_staging(run_id)
        sink.publish(run_id)

        # Advance only after durable publication has been confirmed.
        state.commit_watermark(upper, run_id=run_id)
        state.mark_success(run_id)
    except Exception as exc:
        state.mark_failed(run_id, error_class=type(exc).__name__)
        raise
~~~

This is an orchestration sketch, not drop-in production code. The sink's publish operation and state update need a recoverable protocol. If they cannot participate in one transaction, persist a publication record/outbox or make the watermark commit safely repeatable after checking the published run. A crash between publication and watermark advancement should cause a safe replay, not data loss.

### Recovery and backfill

Persist run metadata: lower/upper bounds, cursor, page status, schema version, source request IDs, and output manifest. Resume only when the API's cursor is durable and valid; otherwise restart the bounded interval with idempotent sink behavior. Backfills should use isolated run IDs and the same publication/reconciliation controls as regular runs.

### Evaluation

Strong candidates know the watermark is a committed progress marker, not merely the largest timestamp observed in memory.

<a id="q-ing-fw-001"></a>

## Q-ING-FW-001 — Design a Metadata-Driven Ingestion Framework

[Back to question](../questions/01-api-ingestion-reliability-and-framework-design.md#q-ing-fw-001)

### Separate declarative metadata from executable behavior

Good metadata describes source/target identifiers, connection references, extraction mode, selected columns, mappings, watermark fields, validation rules, and operational limits. It should not become an unrestricted programming language.

Keep complex transformations, custom pagination, source-specific CDC interpretation, and security-sensitive behavior in reviewed code adapters/plugins.

### Framework components

1. Configuration schema and versioning.
2. Source adapter interfaces.
3. Extraction planner and bounded execution.
4. Transformation and validation pipeline.
5. Durable staging and target writer.
6. Checkpoint/run-state store.
7. Retry, quarantine, and recovery policy.
8. Logging, metrics, lineage, and audit metadata.

Validate configuration before launching expensive work. Treat configuration changes as code changes: review, test, version, and make their effect observable.

### Extensibility and testing

Use explicit adapter contracts and capability declarations rather than many `if source_type == ...` branches. Unit-test pure transformations and planning logic; contract-test adapters; integration-test actual source/sink semantics. Use representative configuration fixtures and reject unknown fields or unsupported combinations.

### Evaluation

Strong candidates can explain which decisions are declarative and which require code, how config is versioned, and how a bad metadata change is prevented from corrupting a large run.

<a id="q-ing-db-001"></a>

## Q-ING-DB-001 — Full Load Versus Incremental Load and CDC

[Back to question](../questions/01-api-ingestion-reliability-and-framework-design.md#q-ing-db-001)

### Trade-offs

- **Full load:** simplest completeness model, but potentially expensive and disruptive for large sources. Requires a consistent snapshot if source changes during extraction.
- **Timestamp incremental:** operationally accessible, but depends on reliable timestamps, overlap, deduplication, and delete handling.
- **Log-based CDC:** can capture inserts, updates, and deletes with ordering/position metadata, but requires log access, retention management, schema-change handling, and connector operations.
- **Snapshot/diff:** compares source states or snapshots; useful when logs are unavailable, but can be expensive and may not preserve every intermediate change.

### Correctness contract

Define the source consistency point, stable key, ordering/version field, delete representation, and sink idempotency. Reconcile counts and key-level changes; use periodic full or sampled comparison to detect drift.

### Evaluation

A strong candidate does not call timestamp extraction CDC without explaining its limitations. They compare source impact, latency, completeness, recovery, and operational complexity.

---

## Progressive follow-up answers

These answers follow the four question IDs and numbered prompts in the [API ingestion and framework design collection](../questions/01-api-ingestion-reliability-and-framework-design.md).

<a id="q-ing-api-001-follow-ups"></a>

### Q-ING-API-001 — Follow-up answers

1. **Source-specific versus common behavior:** Put authentication, endpoint parameters, pagination, response parsing, source-specific cursor semantics, and error mapping in adapters. Keep deadlines, retries, concurrency, run state, telemetry, canonical mapping interfaces, and sink publication in common orchestration. Adapters should expose capabilities and a stable contract rather than leak vendor-specific details into the orchestrator.
2. **Retry policy:** Retry 429 according to Retry-After (with bounded exponential backoff/jitter); retry transient 5xx and network timeouts within an overall deadline. Treat most 4xx as permanent until input/credentials/permissions change, with explicit exceptions such as 408/429. Do not retry non-idempotent requests without an idempotency key or outcome reconciliation.
3. **Prevent one slow source blocking others:** Use independent bounded concurrency pools, per-source deadlines/circuit breakers, connection pools, and separate source-level state. Publish source outcomes independently where the contract permits; avoid one global sequential loop or unbounded thread creation.
4. **Checkpoint meaning:** A checkpoint records durable progress according to a source-specific contract (cursor, offset, page token, timestamp interval, or snapshot ID). It is not merely the last item held in memory. Persist it only after the corresponding output is durably published and reconciled.
5. **Schema drift and malformed records:** Validate against a versioned canonical schema, distinguish additive compatible changes from breaking type/meaning changes, and quarantine malformed/unmapped records with source identity and error context. Never silently drop fields or coerce ambiguous values without a documented rule.
6. **Four sources succeed, one fails:** Choose and document all-or-nothing, independent source publication, or explicitly marked degraded publication. Record per-source completeness and run status. Do not report the whole logical batch as successful if a required source failed; retry only the failed source when independent publication is safe.

<a id="q-ing-api-002-follow-ups"></a>

### Q-ING-API-002 — Follow-up answers

1. **Maximum timestamp risk:** Late updates, timestamp precision, backdated values, pagination races, and delayed visibility can cause records to appear behind the last maximum. Advancing directly to the maximum observed timestamp can permanently skip such records.
2. **Overlap window:** Re-read a bounded interval before the last committed watermark, deduplicate by stable record ID and source version, and use an idempotent sink. Choose overlap from measured source lateness/consistency behavior and supplement with periodic reconciliation.
3. **Unstable sort order:** Prefer a server-issued cursor tied to a consistent snapshot and stable sort. If unavailable, use overlap, stable-key deduplication, a fixed upper bound, and repeated reconciliation; document that pagination may not provide a consistent snapshot.
4. **Idempotent sink:** Use stable business/source keys and version-aware upsert/merge or deterministic batch replacement. Deduplicate the source first, define delete behavior, and persist batch identity so a retry cannot append duplicate logical records.
5. **Advance watermark safely:** Capture a fixed extraction upper bound, fetch all pages, stage durably, validate and publish, then commit the watermark. If publication and checkpoint state are not in one transaction, use a durable publication marker/outbox and make checkpoint advancement repeatable after reconciliation.
6. **Historical backfill:** Give the backfill its own run/batch identity and bounded time/key ranges, rate-limit source requests, and use the same staging, idempotency, validation, and publication protocol. Avoid moving the regular incremental watermark until the backfill is reconciled.

<a id="q-ing-fw-001-follow-ups"></a>

### Q-ING-FW-001 — Follow-up answers

1. **Metadata versus code:** Metadata should express validated declarative choices such as source/target references, extraction mode, selected fields, mappings, watermark field, and operational limits. Complex source-specific logic, arbitrary transformations, credential handling, and security-sensitive behavior belong in reviewed code.
2. **Version and validate configuration:** Use a versioned schema, strict parsing, required/allowed field validation, compatibility checks, environment promotion, and migration rules. Store immutable configuration revisions with run metadata so every batch can be traced to the exact config.
3. **Prevent silent semantic change:** Require code review and a diff of effective configuration; run contract tests and representative dry runs; version business rules and schema mappings; compare output schema/counts/control totals before promotion. A syntactically valid config change can still alter meaning.
4. **Source-specific exceptions:** Use adapter interfaces and explicit capability declarations/extension points. Keep exceptions isolated and tested in adapters; reject unsupported combinations rather than adding broad nested conditionals throughout common orchestration.
5. **Test independently:** Unit-test pure planning, mapping, validation, and retry logic with fakes; contract-test adapters against recorded fixtures; test sinks with deterministic staging; and reserve live integration tests for actual API/database semantics, authentication, pagination, and commit behavior.
6. **Backfills and schema evolution:** Use explicit backfill run IDs and source boundaries, isolate historical output, apply the same idempotent publication protocol, and reconcile before advancing normal watermarks. Evolve schemas through versioned compatibility rules, quarantine breaking changes, and test old/new readers.

<a id="q-ing-db-001-follow-ups"></a>

### Q-ING-DB-001 — Follow-up answers

1. **Backdated update timestamp:** Timestamp extraction can miss a changed row whose update timestamp is set earlier than the current watermark. Use source change sequence/log CDC where possible; otherwise use overlap plus periodic full/key-level reconciliation and document the residual risk.
2. **Delete propagation:** Use explicit tombstones/soft-delete flags, source CDC delete events, or periodic snapshot comparison. Timestamp extraction alone cannot detect hard deletes unless the source provides a deletion marker or a separate audit/change feed.
3. **Consistent extraction boundary:** Prefer a database snapshot/transaction boundary or CDC log position. For timestamp extraction, freeze an upper bound and use a stable ordering/key with overlap; understand isolation and concurrent-write behavior.
4. **Detect missing changes:** Compare source/target counts and key/version ranges, track CDC positions and gaps, reconcile hashes/aggregates or sampled keys, and periodically perform a full snapshot comparison. Monitor source log retention and consumer lag.
5. **Backfill reconciliation:** Compare expected source interval with staged and target records; verify key uniqueness, deletes, version ordering, counts and business aggregates. Reconcile overlaps with regular incremental runs and advance watermarks only after the backfill's publication is proven.

