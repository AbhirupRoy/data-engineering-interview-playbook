# Snowflake Ingestion Patterns — Detailed Answers

<a id="q-sf-load-001"></a>

## Q-SF-LOAD-001 — Choose Between COPY INTO, Snowpipe, and Snowpipe Streaming

[Back to question](../questions/04-snowflake-ingestion-patterns.md#q-sf-load-001)

### 1. What this question is testing

The candidate must map workload shape and delivery requirements to the correct Snowflake ingestion mechanism. The key distinction is not simply batch versus streaming:

- **COPY INTO** loads staged files on demand using a virtual warehouse. It is appropriate for scheduled bulk ingestion, large controlled batches, and backfills.
- **Snowpipe** continuously loads files from cloud storage after event notifications or explicit REST requests. Snowflake manages the ingestion compute.
- **Snowpipe Streaming** accepts rows from applications or event producers directly, without requiring intermediate staged files. Its high-performance architecture supports both Named Channels and Elastic Channels with different guarantees.

A strong candidate explains file and event identity, retries, ordering, checkpoints, rejected records, operational recovery, and end-to-end correctness. None of these services alone guarantees that a business entity is applied exactly once across source, ingestion, transformation, and downstream systems.

### 2. Decision matrix

| Requirement | COPY INTO | Snowpipe | Snowpipe Streaming (high-performance) |
|---|---|---|---|
| Input | Files already staged | Files in cloud storage | Rows from SDK/REST producers |
| Trigger | Explicit SQL command | Storage event notification or REST insertFiles | Producer appends rows |
| Compute | User-managed virtual warehouse | Snowflake-managed serverless ingestion compute | Snowflake-managed ingestion service |
| Typical fit | Scheduled bulk loads and backfills | Continuous file arrival | Low-latency row/event ingestion |
| Input organization | Files | Files | Rows through a pipe/channel |
| Ordering | Depends on orchestration and file contents | File load order is not guaranteed | Named Channel preserves order within that channel; Elastic Channels do not guarantee ordering |
| Replay | Orchestrator plus file metadata and application ledger | Pipe load metadata and controlled refresh/reload | Producer replay plus channel/offset strategy |
| Cost model | Warehouse credits and storage/network effects | Serverless Snowpipe usage plus related cloud notification costs | Ingestion throughput-based billing for high-performance architecture |
| Best starting point | Large periodic loads | Event-driven file loads | Real-time producers that need row-level ingestion |

Choose based on freshness SLA, data shape, source capabilities, throughput, ordering, recovery, operational complexity, and total cost—not on latency alone.

### 3. COPY INTO: explicit bulk file loading

COPY INTO reads files from an internal or external stage and loads them into a table. A warehouse performs the work. A typical pattern is:

~~~sql
COPY INTO RAW.ORDERS
FROM @RAW.ORDERS_STAGE/2026/11/28/
FILE_FORMAT = (FORMAT_NAME = RAW.PARQUET_FORMAT)
ON_ERROR = 'ABORT_STATEMENT';
~~~

For production ingestion, explicitly decide:

- Whether the load is atomic at statement level or partial acceptance is allowed.
- Whether malformed files/rows abort, skip a file, or continue with rejected rows recorded.
- How source file identity and batch identity are stored in the target.
- How the orchestration ledger records attempted, loaded, rejected, validated, and published states.
- How the same immutable input set is replayed after a client or orchestration failure.

A bulk COPY statement runs as a transaction. Load metadata on the target table records files processed by bulk loading for 64 days. Unless FORCE is enabled, already-loaded files are generally skipped within the applicable metadata window. FORCE is not a repair strategy: it deliberately bypasses duplicate protection and can insert duplicate rows.

For a large backfill, enumerate or partition the source file set deterministically, run bounded parallel COPY operations where appropriate, and reconcile each batch. A very large warehouse is not automatically faster: parallel file processing, file sizing, query complexity, and the amount of concurrent load work determine useful scale.

Validation example:

~~~sql
COPY INTO RAW.ORDERS
FROM @RAW.ORDERS_STAGE/backfill/
FILE_FORMAT = (FORMAT_NAME = RAW.PARQUET_FORMAT)
VALIDATION_MODE = 'RETURN_ERRORS';
~~~

VALIDATION_MODE validates files without loading them. Its supported options and limitations depend on the load shape; for example, it does not support COPY statements that transform data during loading. For diagnostics after a supported load, use VALIDATE where applicable. Validation is not a replacement for business-level constraints, reconciliation, or schema contract tests.

### 4. Snowpipe: event-driven continuous file loading

Snowpipe is designed for files that arrive over time in cloud storage. A typical flow is:

1. The producer writes a completed object to S3, Azure Blob Storage, or Google Cloud Storage.
2. The cloud provider emits an object-created event to its notification service.
3. The notification is delivered to Snowflake's ingestion notification channel/integration.
4. Snowflake queues the file for the pipe.
5. Snowflake-managed serverless compute executes the pipe's COPY statement.
6. Rows become available in the target table after processing and commit.

A pipe stores the COPY statement and its load configuration. Example shape:

~~~sql
CREATE PIPE RAW.ORDERS_PIPE
  AUTO_INGEST = TRUE
AS
COPY INTO RAW.ORDERS
FROM @RAW.ORDERS_STAGE
FILE_FORMAT = (FORMAT_NAME = RAW.PARQUET_FORMAT)
ON_ERROR = 'SKIP_FILE';
~~~

This is illustrative. Auto-ingest requires a correctly configured cloud notification integration and provider-side event subscription/permissions. The exact setup differs by cloud provider. A pipe can also be invoked through the Snowpipe REST API rather than relying on automatic storage notifications.

Snowpipe is not a row-level stream processor. It loads files after they are staged and notified. End-to-end latency depends on object arrival, event delivery, queueing, file size/format, COPY transformations, and service processing. Do not promise a fixed latency from the fact that AUTO_INGEST is enabled.

Snowpipe generally does not preserve file arrival order. A pipe has a queue, but multiple processes can load files concurrently. If records from multiple files update the same business key, the downstream transformation must use source sequence/version metadata rather than relying on file load order.

### 5. Snowpipe file metadata is not a permanent idempotency ledger

Snowpipe maintains per-pipe load metadata for files it processed in the previous 14 days. The identity is based on staged path and file name; changing the object's ETag or content while reusing the same name does not make it a new file for this metadata check. Failed files can also be recorded as processed. After the metadata expires, restaging the same path/name can result in another load.

Important consequences:

- Truncating the target table does not clear the pipe's load metadata.
- Correcting a rejected file and uploading it under the same path/name may be ignored while its pipe metadata exists.
- Recreating a pipe drops its load metadata.
- Bulk COPY and Snowpipe maintain separate load metadata. Loading the same files with both mechanisms can duplicate data.
- A file-level load record does not prove that every business row was valid or that downstream transformations committed.

For reliable replay, use immutable/versioned object names, include source file and batch identifiers in the landing table, maintain an application-level ingestion ledger, and reconcile expected files against loaded files and row outcomes.

Do not treat file-name deduplication as business-key deduplication. A file can contain duplicate events, and the same logical event can arrive in two differently named files.

### 6. Backfill and recovery while Snowpipe is active

Use a controlled handoff between bulk and continuous loading.

For recently staged files that were missed by event notifications, ALTER PIPE … REFRESH can queue eligible files. REFRESH is intended for occasional recovery, not as a replacement for the notification integration. It only covers a bounded recent window (currently documented as the last seven days).

For older missed files, use COPY INTO with an explicit file list/pattern and compare against Snowpipe history first. Be careful: COPY's load metadata and Snowpipe's pipe metadata are separate, so a bulk COPY can load files that Snowpipe already loaded. Query COPY_HISTORY and your own file ledger, and restrict the backfill to files proven missing.

Safe backfill procedure:

1. Freeze or define a bounded file-arrival watermark for the backfill range.
2. List expected object keys and immutable object identities.
3. Compare that manifest with pipe and target load history.
4. Load only files confirmed missing; avoid a broad prefix COPY against a live pipe prefix.
5. Record file name, size/ETag or immutable version, batch ID, load query ID, row counts, and error counts.
6. Reconcile the backfill range against the source manifest.
7. Resume normal event-driven ingestion and verify there is no gap or overlap.

A particularly dangerous operation is CREATE OR REPLACE PIPE followed by an unrestricted REFRESH. Recreating a pipe drops its load metadata; refreshing without a suitable MODIFIED_AFTER boundary can enqueue files already loaded by the previous pipe. Record the old pipe's last-ingested timestamp, pause/replace it through a controlled procedure, and follow Snowflake's documented safe-recreation guidance.

### 7. Snowpipe Streaming high-performance architecture

Snowpipe Streaming is for row-based ingestion from applications, devices, CDC producers, or connectors. It writes rows through a Snowflake PIPE object and does not require the application to first write a batch of files to object storage.

The high-performance architecture supports SDKs for Java, Python, and Node.js, as well as a REST API and Snowflake's Kafka connector. SDKs buffer and batch appends internally. The producer should append as records arrive rather than waiting to construct large artificial batches; configure bounded outstanding work and allow the SDK to batch.

The service acknowledges durable buffering before the data is necessarily queryable. Distinguish these milestones:

1. The producer submitted an append.
2. Snowflake durably acknowledged the append.
3. The pipe processed and committed the rows into the target table.
4. The rows became visible to queries.

An acknowledgement is not a claim that the target table is already queryable. Monitor both append outcomes and downstream processing/error status.

### 8. Named Channels versus Elastic Channels

High-performance Snowpipe Streaming offers two channel modes with materially different semantics.

| Capability | Named Channels | Elastic Channels |
|---|---|---|
| Channel lifecycle | Application names, opens, and manages channels | Snowflake manages an implicit elastic channel |
| Ordering | Preserved within a channel | Not guaranteed |
| Delivery | Supports ordered, exactly-once recovery when the producer coordinates committed offsets and replay correctly | At-least-once; retries after ambiguous failures can create duplicates |
| Offset tokens | Yes, application-supplied source offset token | No |
| Concurrency | Multiple channels can scale; no ordering guarantee across channels | Multiple producers can append concurrently |
| Use case | Kafka partitions or CDC partitions with ordered replay requirements | High-throughput ingestion when ordering/exactly-once recovery is not required |

Choose Named Channels when per-source-partition ordering and offset-based recovery are business requirements. A common mapping is one source partition to one named channel, with stable channel identity across producer restarts.

Choose Elastic Channels when the application values managed scaling and simple concurrent ingestion, and can tolerate at-least-once delivery and unordered arrival. The application must deduplicate using durable event identity or downstream merge logic where duplicates matter.

Do not confuse append tokens used by Elastic Channels to correlate client callbacks with Named Channel offset tokens. Elastic append tokens are not server-side deduplication or replay checkpoints.

### 9. Named Channel recovery: the offset token is a coordination contract

For a partitioned source such as Kafka:

1. Read records from a source partition in order.
2. Append records to the corresponding Named Channel, attaching an offset token that represents the source position.
3. Allow asynchronous appends, but bound outstanding rows/bytes and periodically wait for a committed checkpoint.
4. Advance the source consumer checkpoint only after the Snowflake channel confirms the corresponding offset is committed.
5. On restart, reopen the same channel and retrieve the last committed offset token.
6. Resume the source after that committed position, preserving original offsets and ordering.

The offset token is metadata stored by Snowflake. Snowflake does not independently consume Kafka offsets or stop a client from resending an already committed source record. The producer must compare the committed token and replay only the records after it. Retain source records or a durable application-managed replay log until the checkpoint is safely advanced.

The exactly-once property is conditional on this coordination protocol and the channel's guarantees. It does not make downstream transformations, external side effects, or multiple independently managed systems exactly once.

A Named Channel also has lifecycle constraints. Reuse stable channel names across process restarts and monitor channel status. Inactive channels and offset metadata can be cleared after a period of inactivity (currently documented as 30 days), so do not treat the channel as the only permanent source checkpoint. Keep a separate durable source checkpoint and a recovery procedure.

### 10. A committed offset can include rejected rows

This is a subtle but important operational trap.

Snowpipe Streaming high-performance architecture uses an error-handling mode where valid rows can be committed while invalid rows are rejected. A checkpoint can advance for a rowset containing some or even all rejected rows. Therefore:

- A committed offset proves progress through the rowset, not successful insertion of every record.
- Monitor row error counts and channel status separately from committed offsets.
- Enable supported error logging before ingestion if rejected payloads must be recoverable.
- Retain rejected source records in the source or durable replay store.
- Define an error-rate threshold that pauses or throttles the producer.
- Correct and replay rejected records through a controlled process without reintroducing valid rows as duplicates.

Never advance an upstream retention/deletion policy solely because a channel offset advanced if rejected records still need repair.

### 11. Malformed data, schema evolution, and poison records

For file ingestion, choose ON_ERROR deliberately:

- ABORT_STATEMENT is appropriate when the batch must be all-or-nothing.
- SKIP_FILE can reject a problematic file while allowing others to proceed.
- CONTINUE can accept valid rows and reject bad rows, but requires explicit error capture and partial-load reconciliation.

The precise behavior depends on the file format and load options. Do not silently discard errors.

For streaming ingestion, validate required fields and types at the producer boundary, define a versioned event contract, and monitor server-side schema validation. Send poison records to a durable quarantine/dead-letter path with source identity and error details. Avoid unbounded retries of deterministic schema errors.

For both patterns, distinguish:
- Transport/notification failures.
- Authentication or permission failures.
- File parse and type-conversion errors.
- Schema contract violations.
- Business validation failures.
- Duplicate or out-of-order events.
- Target-side processing failures.

A successful transport acknowledgement is not proof of business validity.

### 12. Monitoring and troubleshooting

Use multiple evidence sources because no single history view provides a complete end-to-end timeline.

**Snowpipe and file loads**

- SYSTEM$PIPE_STATUS for pipe state and queued file information.
- COPY_HISTORY table function for recent COPY and Snowpipe load events (14-day function window).
- SNOWFLAKE.ACCOUNT_USAGE.COPY_HISTORY for longer-term history (up to 365 days, with latency).
- LOAD_HISTORY for bulk COPY history; it does not include Snowpipe loads.
- Event notifications and cloud-provider queue metrics for delivery/queue delays.
- Pipe error notifications, event tables, and target-level rejected-row logging where configured.

Example:

~~~sql
SELECT
    FILE_NAME,
    PIPE_NAME,
    LAST_LOAD_TIME,
    ROW_COUNT,
    ROW_PARSED,
    STATUS,
    FIRST_ERROR_MESSAGE
FROM TABLE(
    INFORMATION_SCHEMA.COPY_HISTORY(
        TABLE_NAME => 'RAW.ORDERS',
        START_TIME => DATEADD('hour', -6, CURRENT_TIMESTAMP())
    )
)
ORDER BY LAST_LOAD_TIME DESC;
~~~

Confirm the exact columns and function signature for the account's Snowflake release and role. Account Usage history has latency and should not be the only signal for real-time alerting.

**Snowpipe Streaming**

- Append success/failure and acknowledgement latency.
- Channel status, last committed offset token for Named Channels, and rows_error_count.
- Producer lag and oldest uncommitted source offset.
- Error-table/rejected-row counts and replay backlog.
- Ingest-to-queryable latency, not just append acknowledgement latency.
- SDK logs and supported Prometheus metrics.

Diagnose by timestamping each stage: source event time, producer send time, Snowflake durable acknowledgement, server processing/commit, and first successful query visibility. This separates source delay from ingestion and materialization delay.

### 13. Cost and capacity reasoning

Avoid comparing only nominal latency.

- **COPY INTO:** Warehouse credits are driven by warehouse size and runtime. It is often efficient for large batches because work is consolidated and warehouse usage can be controlled around a load window. File sizing and parallelism matter.
- **Snowpipe:** Uses Snowflake-managed serverless compute and is billed based on ingestion resource consumption under Snowpipe's pricing model. Cloud notification services can introduce separate provider charges. File count, file size, format, and COPY transformations affect efficiency.
- **Snowpipe Streaming high-performance:** Billing is based on uncompressed data volume ingested under its throughput-based model. Include SDK/producer compute, network, retries, and any downstream transformation compute in total cost.

Measure representative workload volume and row width, arrival pattern, file sizes, transformation complexity, required freshness, rejected data, and retry rate. Run a controlled pilot and compare total credits/cost per successfully applied business record, not merely cost per raw ingested GB.

Tiny files can increase notification and per-file processing overhead. For file-based ingestion, compact upstream outputs into practical file sizes while respecting freshness requirements. For streaming, allow the SDK to batch automatically and avoid excessive open/close cycles or per-row synchronous commit waits.

### 14. Migration and safe operational changes

For a pipe change, first understand which changes require CREATE OR REPLACE PIPE and which can use ALTER PIPE. Recreating a pipe resets its load metadata; treat this as a replay-risk event. Use Snowflake's safe-recreation procedure and a bounded file watermark.

For Snowpipe Streaming, do not migrate the source checkpoint and client channel in an uncoordinated cutover. Establish a source partition/offset boundary, drain or account for outstanding appends, record committed Named Channel offsets, start the replacement producer from the next uncommitted position, and reconcile source event IDs against the target.

Snowflake's documentation identifies the high-performance architecture as the recommended choice for new Snowpipe Streaming implementations. The classic architecture remains documented as supported while Snowflake provides advance notice of planned deprecation; check the current migration notice and account-specific connector support before planning a migration. Do not build a new long-lived dependency on the classic API without an explicit compatibility reason.

### 15. Evaluation signals

- **Weak:** Says Snowpipe is simply streaming COPY, assumes file order, and claims every Snowpipe Streaming mode guarantees exactly once.
- **Competent:** Correctly distinguishes bulk COPY, event-driven Snowpipe, and row-based Snowpipe Streaming; understands warehouse versus serverless ingestion compute.
- **Strong:** Explains file metadata windows, safe backfill/reload, pipe recreation risks, Named versus Elastic Channels, offset coordination, and rejected-row recovery.
- **Exceptional:** Designs an end-to-end ingestion contract with immutable source identity, durable replay, bounded concurrency, observability, cost measurement, safe migration, and reconciliation across source, Snowflake, and downstream consumers.

**Red flags:** using FORCE casually; assuming Snowpipe loads files in arrival order; mixing COPY and Snowpipe without a shared file ledger; using a committed streaming offset as proof that every row was inserted; treating Elastic append tokens as deduplication; or deleting source records before rejected rows are recoverable.

### 16. Authoritative references

- [Snowpipe overview and file load metadata](https://docs.snowflake.com/en/user-guide/data-load-snowpipe-intro)
- [Manage Snowpipe, refresh, reload, and safe pipe recreation](https://docs.snowflake.com/en/user-guide/data-load-snowpipe-manage)
- [COPY INTO table reference](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table)
- [Planning a data load](https://docs.snowflake.com/en/user-guide/data-load-considerations-plan)
- [COPY_HISTORY table function](https://docs.snowflake.com/en/sql-reference/functions/copy_history)
- [COPY_HISTORY Account Usage view](https://docs.snowflake.com/en/sql-reference/account-usage/copy_history)
- [LOAD_HISTORY Account Usage view](https://docs.snowflake.com/en/sql-reference/account-usage/load_history)
- [Snowpipe Streaming high-performance overview](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/data-load-snowpipe-streaming-overview)
- [Named Channels and exactly-once delivery](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-channels)
- [Elastic Channels overview and guarantees](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-elastic-channels-overview)
- [Snowpipe Streaming best practices](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-best-practices)
- [Snowpipe Streaming migration guide](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-migration)
- [Classic architecture planned-deprecation notice](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-classic-deprecation)

---

## Progressive follow-up answers

These answers follow the numbering in the [ingestion patterns question](../questions/04-snowflake-ingestion-patterns.md).

<a id="q-sf-load-001-follow-ups"></a>

### Q-SF-LOAD-001 — Follow-up answers

1. **COPY INTO:** It reads staged files, validates/parses them according to file format and load options, and loads them into a target table with load history and error handling. It is well suited to controlled bulk loads and backfills because the caller controls the file set, batch boundaries, warehouse, validation, and recovery process.
2. **Snowpipe auto-ingest:** Cloud storage events are delivered through the configured notification integration/queue; the pipe defines the COPY transformation/load; Snowflake-managed serverless compute performs ingestion. Event notifications trigger work but do not themselves guarantee ordering or exactly-once business processing.
3. **Ordering and metadata:** Snowpipe does not promise file arrival/processing order. Load metadata helps avoid reloading the same staged file identity within a retention window, but it is not a permanent business deduplication ledger and does not establish row-level event ordering.
4. **Corrected same path/name:** Overwriting a file at the same path can be treated as already loaded because load metadata tracks file identity/path and related metadata. Use immutable/versioned object names for corrections or deliberately manage load metadata and reprocessing with a controlled target deduplication strategy. Recreating a pipe does not turn file history into a reliable permanent idempotency mechanism; validate current metadata/reset behavior before reprocessing.
5. **Backfill while Snowpipe runs:** Establish disjoint file prefixes/manifests or a clear high-watermark boundary, pause or coordinate ingestion if needed, and record which process owns each file. Avoid bulk COPY and Snowpipe independently consuming the same files. If overlap is unavoidable, use immutable file IDs, a durable ingestion ledger, and target-side idempotency/reconciliation.
6. **Classic versus high-performance:** Classic uses the original client/channel architecture; high-performance is the newer architecture with a different ingestion service/SDK model and is the recommended choice for new implementations in current Snowflake guidance. Confirm supported SDKs, account/region availability, table/pipe limits, and migration requirements before selecting it. Do not treat classic and high-performance channel semantics as interchangeable.
7. **Named versus Elastic Channels:** Named Channels are long-lived, ordered per channel, and support offset-token-based recovery/exactly-once delivery when the producer coordinates its source offsets correctly. Ordering is not guaranteed across different channels. Elastic Channels are designed for scalable parallel ingestion with different acknowledgement/retry semantics and do not provide the same named-channel offset-token contract; follow current SDK/architecture guidance for their recovery model.
8. **Timeout after append:** Treat the outcome as ambiguous. Do not blindly resend. Reopen/recover the same Named Channel, inspect the last committed offset token and channel status, then resume from the first uncommitted source offset. Keep source records durably retained until their ingestion result is known. For Elastic Channels, use the request-ID/retry-count protocol for the same rowset and retain application-level deduplication/reconciliation; they have no committed source-offset token to resume from.
9. **Kafka offsets and tokens:** Map each Kafka partition to a stable Named Channel; append records in partition order with their Kafka offsets as offset tokens. Periodically read the channel's last committed offset and advance the Kafka consumer checkpoint only after Snowflake has durably committed at least that offset. Retain uncommitted records and their original offsets for replay; never commit the Kafka offset ahead of Snowflake.
10. **Checkpoint versus row success:** High-performance ingestion can use ON_ERROR=CONTINUE; a rowset checkpoint may advance even when some or all rows are rejected. Enable supported error logging, inspect channel status/error counts and captured rejected payloads, and maintain a separate rejected-record recovery path. A committed offset is progress evidence, not proof every row landed.
11. **Schema evolution and poison records:** Validate schema at producer and ingestion boundaries, version contracts, quarantine malformed/poison rows with original payload and source offset, and make rejection observable. Preserve enough source data to correct/replay rejects; do not advance external source retention/checkpoints in a way that loses rejected records.
12. **Metrics and history:** Separate cloud event/notification delay, pipe/Snowpipe ingestion history, Snowpipe Streaming channel status/offset/error counts, target table visibility/query latency, and downstream transformation delay. Correlate source object timestamps, event queue metrics, COPY/load history, channel metrics, query history, and pipeline run IDs.
13. **Cost comparison:** COPY uses warehouse compute for controlled batch loading; Snowpipe uses serverless ingestion charges suited to event-driven file arrival; Snowpipe Streaming has ingestion/service costs and client/operational costs that depend on architecture, throughput, and latency. Benchmark representative volume, file sizes, event rates, latency, reprocessing, and rejected rows; compare total cost per successfully committed row, not headline service pricing alone.
14. **Safe migration:** Define an explicit cutover boundary (file manifest or source offset), stop or fence the old producer at that boundary, drain/commit in-flight work, persist the final checkpoint, start the new client after that position, and reconcile counts/control totals across the boundary. Keep rollback capability and do not drop Named Channels before offset metadata is no longer needed.


**Current high-performance channel semantics (verified against Snowflake documentation, December 2026):** Elastic Channels are at-least-once and unordered, with no offset tokens or server-side deduplication. Named Channels provide per-channel ordering and offset-token-based exactly-once delivery when the producer correctly coordinates source offsets and recovery. Elastic append retries use the request ID/retry-count protocol; ambiguous retries can otherwise duplicate rows. See [channel type comparison](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-choosing-channel-type), [Elastic Channel limitations](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-elastic-channels-limitations), and [high-performance REST API](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-rest-api).
