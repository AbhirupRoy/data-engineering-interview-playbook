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
