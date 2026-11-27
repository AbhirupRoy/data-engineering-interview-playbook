# S3, Object Storage, and Safe Publication — Detailed Answers

## Q-AWS-S3-001 — Why Object Storage Does Not Behave Like a POSIX Filesystem

[Back to question](../questions/01-s3-object-storage-and-safe-publication.md#q-aws-s3-001)

### Object model versus filesystem model

S3 exposes objects identified by keys in a bucket. Prefixes can look like directories, but they are not necessarily directories with filesystem rename semantics. A filesystem rename can be an atomic namespace operation within the filesystem. An object-store “rename” is commonly implemented as copying an object to a new key and deleting the old key.

For a dataset containing many objects, copy/delete is not one atomic operation across all keys. A reader can observe a mixture of old and new objects, and a failure can leave both copies or only part of the intended destination.

Multipart upload is a separate upload protocol: parts are not the completed object until the multipart upload is completed. Incomplete multipart uploads can incur storage charges and should be cleaned up through lifecycle/abort policies. Multipart completion does not create an atomic transaction spanning multiple objects.

### Safe publication with immutable data and a commit marker

A common application-level pattern:

1. Assign a unique batch/run ID.
2. Write data objects under a run-specific staging prefix.
3. Validate object count, sizes, checksums, schema, and business-level totals.
4. Write a manifest describing the exact data objects and metadata.
5. Publish a small commit marker or update a well-defined pointer only after validation succeeds.
6. Make readers consume only batches whose commit marker/manifest is valid.

Example layout:

```text
s3://warehouse/orders/
  batches/run_id=2026-11-27T010000Z/
    part-00000.parquet
    part-00001.parquet
    manifest.json
    _SUCCESS
```

The manifest is the contract for the committed batch; the marker is written last. Readers must be designed to honor that contract and ignore uncommitted prefixes. A marker alone is not sufficient if readers still list and consume every object under a broad prefix.

### Remaining concerns

- Two writers must not publish conflicting versions without coordination.
- A stale writer must not overwrite a newer pointer.
- A retry should use a stable batch identity and verify whether that batch is already committed.
- Consumers need a clear policy for late corrections, replacement batches, and deletions.
- Validation must cover business correctness, not merely that files exist.

For more complex concurrent table updates, use a table format/catalog with a supported commit protocol rather than inventing a transaction layer. Even then, understand the catalog and object-store guarantees.

### Evaluation

A strong candidate distinguishes single-object atomic visibility from multi-object atomicity, explains why rename is not a transaction, and designs reader-visible commit semantics.

## Q-AWS-S3-002 — Design an Idempotent, Restartable File Ingestion

[Back to question](../questions/01-s3-object-storage-and-safe-publication.md#q-aws-s3-002)

### A robust batch state machine

Model the batch explicitly, for example:

`DISCOVERED -> WRITING -> VALIDATING -> COMMITTED`

Failures should leave a batch in a non-committed state. A retry should inspect the existing run record and either resume safely, clean up an abandoned staging prefix, or create a new attempt linked to the same logical batch.

### Idempotency

Choose a stable batch key from source identity and extraction boundary, not from a random process start time alone. Use deterministic object keys or immutable attempt prefixes. Keep a durable record of the committed manifest and source watermark. A duplicate invocation should not publish the same logical batch twice.

### Concurrency

Use conditional writes or a transactional metadata/catalog mechanism where available to protect the commit pointer or batch record. If no compare-and-swap primitive is available for the chosen design, serialize writers through an external coordinator or use an established table format. Do not assume last-writer-wins is safe.

### Table format choice

Iceberg, Delta Lake, or Hudi can provide table-level metadata and commit protocols, but their correctness depends on catalog, storage, and runtime integration. They do not eliminate the need for correct job idempotency, conflict handling, schema policy, and maintenance.

### Evaluation

Exceptional candidates design for crashes at every transition, concurrent retries, reader isolation, and reconciliation. They explain what is durable and what constitutes the commit point.
