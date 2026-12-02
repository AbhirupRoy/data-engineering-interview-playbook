# End-to-End Metadata-Driven Ingestion Framework — Detailed Answer

<a id="q-practical-fw-001"></a>

## Q-PRACTICAL-FW-001 — Design, Implement, Test, and Recover an End-to-End Data Ingestion Framework

[Back to question](../questions/03-end-to-end-ingestion-framework.md#q-practical-fw-001)

### 1. What this exercise is testing

This is not a test of whether a candidate can draw Python → S3 → Snowflake. It tests whether they can define a data contract, isolate responsibilities, make multi-step processing restartable, preserve ordering, prevent duplicate logical effects, control resources, validate behavior, and explain the limits of their guarantees.

A strong candidate begins by clarifying the contract:
- Is the source a change-event feed or a current-state snapshot?
- Is source_version monotonic per order, and can events arrive late or out of order?
- What constitutes one logical batch and how is its input boundary frozen?
- Are malformed records quarantined or batch-fatal?
- Is partial publication allowed?
- What freshness, recovery-time, and retention requirements apply?

For this exercise, use the assumptions stated in the question. Do not silently invent semantics when a production source does not provide them.

### 2. End-to-end architecture and ownership

One reasonable design:

~~~text
Scheduler / API
      |
      v
Python CLI and orchestration
      |
      +---- Metadata registry + schema validation
      |
      +---- Source adapter (bounded extraction)
      |
      v
Immutable object-storage batch prefix
      |
      +---- manifest / publication record
      |
      v
Snowflake COPY into run-scoped raw staging
      |
      v
Validation + conflict detection + deterministic deduplication
      |
      v
Target DML + Snowflake-side application ledger
      |
      v
External audit acknowledgement / reconciliation
~~~

Keep responsibilities explicit:

| Component | Responsibility |
|---|---|
| Metadata validator | Schema/version checks, allowed values, identifier and capability validation |
| Orchestrator | Run lifecycle, deadlines, concurrency, retries, state transitions |
| Source adapter | Authentication, extraction boundary, pagination/CDC semantics |
| Object-store adapter | Immutable writes, manifest publication, object verification |
| Snowflake adapter | COPY, SQL execution, transaction handling, query IDs |
| Validation layer | Schema, required fields, domain rules, duplicate/conflict detection |
| Audit/reconciliation | Durable evidence, counters, discrepancy repair |
| Observability | Structured logs, metrics, traces, alerts |

The orchestration layer should depend on interfaces, not on connector cursor details. Adapters implement those interfaces. Avoid creating an abstraction for every trivial function; each boundary should isolate a real external dependency or policy.

### 3. Metadata: declarative configuration with a controlled execution model

An illustrative versioned configuration:

~~~yaml
metadata_version: 1
entity: orders
source:
  adapter: relational_cdc
  connection_ref: orders-source-readonly
  object: sales.orders_changes
  extraction_mode: change_events
target:
  platform: snowflake
  database: ANALYTICS
  schema: RAW
  table: ORDERS
  load_mode: merge_cdc
contract:
  key: [order_id]
  sequence: source_version
  event_id: event_id
  operation_field: operation
  operations: [UPSERT, DELETE]
  schema_version: 1
  required_fields: [order_id, source_version, event_id, event_ts, operation]
  conflict_policy: quarantine
execution:
  max_in_flight_batches: 4
  max_attempts: 3
  batch_size: 50000
~~~

This is illustrative, not a universal production schema. The framework validates types, required/unknown fields, allowed adapters, supported load modes, key fields, and policy combinations before starting expensive work.

Metadata may select an approved adapter, identify source/target objects, choose a supported load mode, define keys and mappings, and set bounded operational parameters within centrally enforced limits.

Do not allow metadata to execute arbitrary Python, shell commands, unrestricted SQL, or supply raw credentials. SQL values should be bound. Identifiers need a separate allow-list/quoting strategy because ordinary SQL bind variables represent values, not table or column names. Secrets are resolved by a secret manager or workload identity, not stored in metadata. The runtime role must still enforce least privilege.

A configuration change can change data semantics. Version the metadata schema, validate it in CI, record the exact metadata version/hash used for every run, and make changes reviewable.

### 4. Stable batch identity and object publication

A batch identity must describe the logical source input, not merely a process start time. For a CDC source it could include entity, source partition, and a frozen source offset range or log sequence interval. For a snapshot API it could include a stable extraction window and snapshot/cursor token.

Example logical identity:

`orders | source_partition=3 | start_lsn=8000 | end_lsn=8999`

An attempt ID is separate. Several attempts may try to publish the same logical batch.

Use immutable attempt prefixes, for example:

~~~text
s3://company-data/orders/
  batch_id=orders-p3-8000-8999/
    attempt_id=attempt-01/
      part-00000.parquet
      part-00001.parquet
      manifest.json
~~~

The manifest records the logical batch ID, attempt ID, source boundary, schema/metadata version, exact object keys, sizes, checksums where available, record counts, and creation metadata.

Publication sequence:
1. Freeze the source boundary.
2. Extract and write to a unique attempt prefix.
3. Verify completed uploads and expected object metadata.
4. Validate file/schema/count information.
5. Publish a manifest or commit record last, using conditional creation or a durable coordinator to arbitrate competing attempts.
6. Mark the logical batch published only when the manifest is accepted by the publication protocol.

Readers must consume only objects referenced by a valid committed manifest. They must not list a broad prefix and assume every object present is committed. A partially uploaded attempt without a committed manifest is abandoned/unpublished, not successful data.

An object store does not provide a transaction across all objects in the batch. A manifest protocol is an application-level publication contract. For multiple writers, conditional operations or a transactional coordinator are needed; “last writer wins” is not a correctness strategy.

### 5. Snowflake staging and deterministic event processing

Load into a run/batch-scoped raw staging table and retain lineage columns such as:

- batch_id and attempt_id
- source_partition and source offset/version
- event_id
- source object key
- ingestion timestamp
- metadata/schema version

A conceptual COPY statement:

~~~sql
COPY INTO RAW.ORDERS_STAGE
FROM @RAW.ORDERS_STAGE_LOCATION/batch_id=orders-p3-8000-8999/
FILE_FORMAT = (FORMAT_NAME = 'RAW.PARQUET_FORMAT')
ON_ERROR = 'ABORT_STATEMENT';
~~~

The exact stage, path, file format, and COPY options depend on the deployment. ABORT_STATEMENT is a reasonable starting policy when the contract requires an all-valid batch. If the business permits record-level quarantine, the load/validation design must explicitly capture rejected rows and prove that accepted and rejected counts reconcile. Do not silently discard errors.

First detect conflicting payloads at the same logical key and source version. A conflict must not be resolved by arbitrary file order:

~~~sql
SELECT DISTINCT a.order_id, a.source_version
FROM RAW.ORDERS_STAGE AS a
JOIN RAW.ORDERS_STAGE AS b
  ON a.order_id = b.order_id
 AND a.source_version = b.source_version
 AND a.batch_id = b.batch_id
 AND a.event_id < b.event_id
WHERE a.batch_id = :batch_id
  AND (
       a.event_ts IS DISTINCT FROM b.event_ts
    OR a.operation IS DISTINCT FROM b.operation
    OR a.customer_id IS DISTINCT FROM b.customer_id
    OR a.amount IS DISTINCT FROM b.amount
  );
~~~

This query compares the business payload columns with NULL-safe comparisons. It deliberately does not treat a different event_id by itself as a conflict: two deliveries with different identifiers but identical business content at the same key/version are semantically equivalent under this exercise's stated rule. Also validate the inverse condition: the same event_id must never be associated with different payloads or keys. In production, include every source-defined payload field in this comparison and define canonicalization for decimals, timestamps, and JSON before comparing or hashing. A hash can accelerate comparison, but do not make correctness depend on an undocumented collision-free assumption.

After conflicts are excluded or the batch is failed according to policy, choose the newest event per order deterministically:

~~~sql
SELECT order_id, source_version, event_id, event_ts,
       operation, customer_id, amount
FROM RAW.ORDERS_STAGE
WHERE batch_id = :batch_id
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY order_id
    ORDER BY source_version DESC, event_id DESC
) = 1;
~~~

Because the source contract states source_version is monotonic per order and conflicts at equal versions are rejected, event_id is a deterministic tie-breaker only for identical/replayed events—not a substitute for source ordering. If equal versions have different payloads, quarantine/fail before this selection.

Apply the selected events without allowing old replays to regress the target. Conceptual Snowflake SQL:

~~~sql
MERGE INTO ANALYTICS.RAW.ORDER_KEY_STATE AS target
USING (
    SELECT order_id, source_version, event_id, operation,
           customer_id, amount
    FROM RAW.ORDERS_DEDUPED
    WHERE batch_id = :batch_id
) AS source
ON target.order_id = source.order_id

WHEN MATCHED
 AND source.source_version > target.source_version
THEN UPDATE SET
    customer_id = IFF(source.operation = 'DELETE', NULL, source.customer_id),
    amount = IFF(source.operation = 'DELETE', NULL, source.amount),
    source_version = source.source_version,
    last_event_id = source.event_id,
    is_deleted = (source.operation = 'DELETE')

WHEN NOT MATCHED
THEN INSERT (
    order_id, customer_id, amount, source_version,
    last_event_id, is_deleted
) VALUES (
    source.order_id,
    IFF(source.operation = 'DELETE', NULL, source.customer_id),
    IFF(source.operation = 'DELETE', NULL, source.amount),
    source.source_version, source.event_id,
    (source.operation = 'DELETE')
);
~~~

This is a teaching pattern, not a complete executable deployment script. It deliberately merges into a key-state table that retains a row for every key, including deleted keys. A DELETE for a key that has never been seen inserts a tombstone row; a later-arriving older UPSERT cannot match as a new key and cannot pass the source_version comparison. A consumer-facing view exposes only active rows:

~~~sql
CREATE VIEW ANALYTICS.CURATED.ORDERS AS
SELECT order_id, customer_id, amount, source_version
FROM ANALYTICS.RAW.ORDER_KEY_STATE
WHERE is_deleted = FALSE;
~~~

The key-state table must have one logical row per order_id, and concurrent writers for the same key range must be serialized or coordinated. Snowflake standard-table uniqueness constraints should not be treated as an enforced concurrency lock. For high-contention keys, use a controlled single-writer/partition ownership model or an explicit coordination mechanism. Apply the target-state MERGE and the Snowflake-side batch-application ledger update in the same transaction where supported, so the data mutation and its application evidence commit together.

The consumer-facing view hides tombstones but the retained key-state table preserves their version watermark. Explain this explicitly in the interview; it is a valuable discriminator.

### 6. Run state, transactions, and ambiguous outcomes

Track logical run state separately from attempt state. For example:

- Logical batch: DISCOVERED → PUBLISHED → LOADED → VALIDATED → APPLIED → RECONCILED → COMPLETED.
- Attempt: STARTED → EXTRACTING → UPLOADING → VERIFYING → SUCCEEDED/FAILED/ABANDONED.

Store transition timestamps, attempt number, error class, input boundary, manifest ID, COPY/query IDs, counts, metadata version, and target application evidence. Keep an append-only event history or equivalent durable transition record so a later retry does not erase what happened.

Recovery decision table:

| Crash point | What may have committed? | Recovery |
|---|---|---|
| During object upload | Some attempt objects | Treat attempt as unpublished unless valid manifest exists; verify/resume or create a new attempt |
| After manifest publication | Logical input batch is published | Reuse the accepted manifest; do not re-extract a different source boundary |
| During/after COPY with lost response | COPY may have loaded files | Inspect query/load history and batch/file ledger; verify staging contents before retry |
| After validation | Staging is validated | Re-run deterministic validation or reuse versioned validation evidence |
| After target DML commit | Target may be updated | Check target-side application ledger and key-version state before applying again |
| Before external audit acknowledgement | Snowflake may be correct while external audit is stale | Reconcile and repair audit state; do not blindly reload |

Where supported, commit target DML and a Snowflake-side application-ledger update in the same Snowflake transaction. This makes those Snowflake changes atomic together. It does not make object storage, Python state, and an external audit database part of that transaction.

For external audit delivery, use an outbox/reconciliation pattern: commit a durable event/ledger record with the target change, then deliver it to the external audit service idempotently. A background reconciler retries delivery. If an outbox cannot be committed with the target mutation, make the target application ledger queryable and use it as evidence to repair the external status.

Do not claim end-to-end exactly-once execution. A more defensible goal is at-least-once delivery with idempotent, version-aware application and reconciliation, producing effectively-once business outcomes under the stated source and key contracts.

### 7. Concurrency and resource management

Do not map thousands of entities to thousands of simultaneous workers. Establish independent limits for:
- Source connections and API requests.
- In-flight extraction batches and memory buffers.
- Object-store multipart uploads and request rate.
- Snowflake sessions, concurrent queries, and warehouse workload.
- Audit writes and state-store transactions.

Use bounded queues/backpressure so a slow sink slows extraction instead of allowing unbounded memory growth. Separate workload classes where needed. Scale concurrency from measurements: throughput, queue depth, connection utilization, source throttles, file sizes, COPY latency, warehouse queue time, query profile, and audit latency.

Parallelize independent entities or source partitions only when their consistency contracts permit it. Serialize or coordinate concurrent attempts for the same logical batch/key range. Preserve source ordering/version semantics; completion order across workers is not source order.

### 8. Audit, observability, and reconciliation

At minimum, record:
- run_id, logical batch_id, attempt_id, entity, application/team, environment
- source identity and frozen offset/window
- metadata and schema versions
- source record count, file count, bytes, staged count, accepted/rejected count
- inserted/updated/deleted/unchanged counts where accurately measurable
- manifest ID, object identities, COPY/query IDs, target table
- start/end times, stage durations, retries, error class, final status

Useful invariants:
- Every discovered source event is accounted for as accepted, rejected, or explicitly excluded by contract.
- Every accepted event is represented in the committed manifest and staging batch.
- Conflicting key/version payloads are quarantined or fail the batch.
- The applied key state never moves to a lower source_version.
- A logical batch has one accepted publication record, even if it has multiple attempts.
- Audit status is reconcilable with target-side application evidence.

Counts alone do not prove correctness. Add key/version comparisons, payload hashes where appropriate, freshness checks, source-offset continuity checks, and sampled or full reconciliation according to volume and risk. Alert on stale batches, unexplained count differences, repeated retries, conflicting events, uncommitted prefixes, COPY failures, target/audit divergence, and unexpected queue/cost growth.

Never log credentials or unrestricted sensitive row payloads. Use structured logs with run, batch, attempt, entity, stage, and correlation identifiers.

### 9. Testing strategy: prove each boundary

**Unit tests**
- Metadata schema accepts valid config and rejects unsupported adapters, unknown load modes, unsafe identifiers, and invalid limits.
- Deduplication chooses the highest source_version deterministically.
- Conflicting payloads for the same key/version are rejected.
- DELETE tombstones prevent an older UPSERT from resurrecting a key.
- Retry classification distinguishes transient, permanent, and ambiguous outcomes.
- State transitions reject illegal moves.
- Log output contains correlation fields but no secrets.

Example pure-Python ordering test:

~~~python
def latest_event(events):
    payload_by_key_version = {}
    payload_by_event_id = {}
    latest_by_order = {}

    for event in events:
        order_id = event["order_id"]
        version = event["source_version"]
        event_id = event["event_id"]

        # Include every business payload field defined by this contract.
        payload = (
            event["event_ts"],
            event["operation"],
            event.get("customer_id"),
            event.get("amount"),
        )
        key_version = (order_id, version)

        previous_payload = payload_by_key_version.setdefault(
            key_version, payload
        )
        if previous_payload != payload:
            raise ValueError(f"conflicting payload for {key_version}")

        previous_event = payload_by_event_id.setdefault(event_id, (key_version, payload))
        if previous_event != (key_version, payload):
            raise ValueError(f"event_id reused with different content: {event_id}")

        current = latest_by_order.get(order_id)
        # event_id is only a deterministic tie-breaker after equal-version
        # payload conflicts have been rejected.
        if current is None or (version, event_id) > (
            current["source_version"], current["event_id"]
        ):
            latest_by_order[order_id] = event

    return latest_by_order
~~~

This is a small illustrative function. It raises on the first conflict for clarity; a production implementation should collect structured reject records, validate types and canonical representations, and decide whether the entity/batch fails or quarantines records according to its declared policy.

**Adapter contract tests**
- Source adapter respects frozen extraction boundaries and pagination.
- Object-store adapter writes immutable keys and verifies manifest references.
- Warehouse adapter reports query IDs and translates connector errors without swallowing them.
- Fake adapters and real adapters obey the same interface contract.

**Integration tests**
Use isolated object-storage prefixes and a dedicated Snowflake database/schema/role. Upload deterministic test input, run the real extraction-to-target path, then assert exact current-state rows, tombstones/version state, manifest, audit counts, and run status. Replay the same logical batch and assert no duplicate logical effects. Use unique run IDs and cleanup only test-owned resources.

**Failure-injection tests**
1. Kill the worker during multipart upload: no committed manifest must be visible.
2. Kill after manifest publication: retry must reuse the published batch.
3. Simulate COPY response timeout after server-side completion: retry must inspect durable load evidence and avoid blind duplicate work.
4. Kill after target DML and ledger commit but before external audit delivery: reconciliation must repair the external audit without reapplying older events.
5. Run two attempts for the same batch concurrently: only one publication/commit decision should win, or the conflict must be detected and resolved.
6. Send an older UPSERT after a newer DELETE: the key must remain logically deleted.

**CI and artifact checks**
Run formatting/lint/static checks, unit and contract tests, build the package, install the built artifact into a clean supported Python environment, and run smoke tests. Run cloud integration tests only against controlled resources and report them as skipped—not passed—when credentials or infrastructure are unavailable.

A mock proves how the orchestrator reacts to a programmed response. It does not prove COPY, Snowflake SQL, grants, transaction boundaries, object-store conditional-write behavior, or the real adapter's error semantics.

### 10. How to assess a candidate's GenAI use

Do not try to identify AI use from writing style. Instead, test whether the candidate can validate the generated work:
- Ask them to explain one SQL predicate and one transaction boundary.
- Change the scenario: deliver version 1 after version 2, then deliver an older UPSERT after a DELETE.
- Ask them to demonstrate the failure test that proves recovery.
- Ask which platform guarantee supports each assumption and what the application must implement itself.
- Ask them to identify limitations in their own code and revise it.

A candidate who uses GenAI responsibly can still be excellent. A candidate who cannot explain or test generated code has not demonstrated ownership.

### 11. Evaluation rubric

| Dimension | Weak | Competent | Strong / exceptional |
|---|---|---|---|
| Contracts | Assumes keys and ordering | States basic keys/schema | Clarifies source boundary, versioning, conflict and delete semantics |
| Architecture | Monolithic script | Separates some adapters | Clear ownership, dependency direction, versioned metadata contract |
| Publication | Lists uploaded files | Uses a manifest | Stable batch identity, immutable attempts, competing-writer protection |
| Correctness | Says MERGE/retry is enough | Deduplicates before MERGE | Version-aware state including tombstones; prevents stale replay/resurrection |
| Recovery | Restarts whole job | Tracks run status | Handles ambiguous commits using durable evidence and reconciliation |
| Testing | Mocks all services | Has unit and integration tests | Failure injection at commit boundaries and explicit guarantee limits |
| Scale | Adds more threads | Bounds worker count | Measures each bottleneck and applies backpressure |
| Ownership / GenAI | Repeats generated design | Can explain main components | Challenges assumptions, tests generated code, and revises design under changed constraints |

**Strong red flags**
- Claims that S3 directory rename or a manifest makes multiple object writes transactional.
- Claims that COPY or MERGE alone guarantees exactly-once processing.
- Physically deletes a row but has no retained version/tombstone state, then cannot explain how an older event is prevented from resurrecting it.
- Advances a source checkpoint before durable publication.
- Treats a timeout as proof that the operation failed.
- Retries every exception without classifying ambiguous or permanent failures.
- Stores raw credentials or arbitrary executable SQL in metadata.
- Uses unbounded futures/connections and calls that scalability.
- Calls mocked service interactions an end-to-end integration test.
- Reports success without reconciliation evidence.

### 12. Interviewer calibration and expected outcome

Do not insist on a particular cloud provider, framework library, folder layout, or orchestration product. A candidate may choose a different architecture and still score highly if they preserve the correctness invariants and explain trade-offs.

A practical interview can be run in stages:
1. 15 minutes: clarify contract and draw architecture.
2. 20 minutes: trace one event and design metadata/interfaces.
3. 20 minutes: work through deduplication, delete semantics, and target application.
4. 15 minutes: inject crashes and ambiguous outcomes.
5. 15 minutes: testing, concurrency, observability, and review of generated code.

The final signal is not whether the candidate names Python, S3, and Snowflake. It is whether they can explain what is durable at each step, what constitutes a commit, how a retry behaves, how correctness is proven, and which guarantees are supplied by the platform versus implemented by the framework.

---

## Progressive interviewer follow-up answers

These answers follow the 10-step interviewer sequence in the [end-to-end framework exercise](../questions/03-end-to-end-ingestion-framework.md).

<a id="q-practical-fw-001-follow-ups"></a>

### Q-PRACTICAL-FW-001 — Follow-up answers

1. **Crash after three of five files:** The uploaded objects and attempt metadata may be durable, but the batch is not committed. Readers must ignore the attempt until a manifest/commit marker is published. Retry checks the batch/attempt ledger and resumes or creates a new attempt without publishing incomplete output.
2. **COPY completes but response is lost:** Treat the outcome as ambiguous. Query Snowflake load history/query history and the durable run/file ledger using batch/file identity; inspect staging counts and file statuses. Do not blindly reload.
3. **MERGE commits, external audit fails:** Do not replay automatically. Reconcile target state using batch ID/source version and expected counts; if committed, repair the external audit state. Target DML and an external audit service cannot be one atomic transaction; use an outbox/reconciliation protocol.
4. **Replay older version 1 after version 2:** Use a version-aware MERGE predicate so only a strictly newer source_version updates the target. Retain tombstone/version state for deletes so old events cannot resurrect deleted orders.
5. **Two workers same batch:** Use a durable lease/claim with fencing token or conditional create for batch ownership, immutable attempt IDs, and conditional manifest publication. Target application must also be idempotent and handle concurrent key updates.
6. **Malformed event missing order_id:** Define policy by contract and severity. If key absence prevents safe attribution/application, quarantine the record and mark the batch degraded or failed according to completeness SLA; never silently discard it. The data owner defines business acceptability, while framework policy enforces it.
7. **Arbitrary SQL in metadata:** Reject unrestricted SQL. Accept allow-listed operations, typed values, approved templates, and validated identifiers; keep transformations in reviewed code. Treat metadata as untrusted input and enforce least privilege at the database boundary.
8. **Concurrency 20 to 100 reduces throughput:** Measure source latency/throttling, request rates, Python CPU/thread contention, memory, S3 request/throughput/errors, Snowflake queue/load/warehouse credits, connection counts, audit DB locks, retries, and end-to-end batch time. Find the saturated dependency and apply per-system concurrency limits/backpressure.
9. **Metadata schema upgrade:** Version the metadata contract, support a compatibility window/reader for old and new versions, migrate configurations through validation, and deploy backward-compatible expand/contract changes. Record exact config version per run and reject unsupported combinations.
10. **GenAI-generated orchestration/SQL:** Require provenance, code review, schema/SQL validation, unit/contract/integration tests, security checks, deterministic fixture outputs, failure injection, and reconciliation. Independently verify APIs and guarantees against current documentation. Passing model-generated tests alone is not evidence.

