# S3, Object Storage, and Safe Publication — Detailed Answers

<a id="q-aws-s3-001"></a>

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

<a id="q-aws-s3-002"></a>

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


### Important consistency and conditional-write nuance

Do not describe S3 as eventually consistent for ordinary object operations. Amazon S3 provides strong read-after-write consistency for PUT and DELETE operations and for object metadata reads such as HEAD. That does not mean a set of multiple object writes forms one atomic dataset transaction. Readers can still observe a partially written multi-object batch if they list and consume the prefix before the producer has published its commit contract.

For safe pointer/manifest updates, consider conditional requests such as `If-Match` with an expected ETag or `If-None-Match` for create-if-absent, where supported by the operation and client/API version. These help prevent stale writers from silently overwriting a newer pointer. They do not turn a multi-object write into a transaction; the application still needs a reader protocol, stable batch identity, validation, and recovery.

The exact semantics and available preconditions should be checked for the specific API operation and storage provider. Do not generalize S3 behavior to every S3-compatible store.

<a id="q-aws-obj-001"></a>

## Q-AWS-OBJ-001 — Design Safe Dataset Publication Across Amazon S3 and Google Cloud Storage

[Back to question](../questions/01-s3-object-storage-and-safe-publication.md#q-aws-obj-001)

### 1. Separate object guarantees from dataset guarantees

Both Amazon S3 and Google Cloud Storage provide strong consistency for successful object operations, but neither turns a sequence of writes to hundreds of independent objects into one atomic dataset transaction. A reader that lists a shared prefix while a writer is still uploading files can observe only part of the intended dataset.

An individual object becoming visible is different from a dataset being committed. A dataset is a logical collection of objects plus metadata defining exactly which objects belong to one committed version. The application must define when that collection is committed and how readers discover it.

### 2. Use immutable attempt prefixes and a manifest

Write each attempt to a unique, immutable prefix:

```text
bucket-or-container/orders/
  batches/batch-2026-11-28/
    attempts/attempt-001/
      part-00000.parquet
      part-00001.parquet
      manifest.json
```

The manifest should identify the logical batch and attempt, source boundary, schema/metadata version, exact object names, object generations/versions where available, sizes, checksums, row counts, and validation results.

Publication sequence:
1. Freeze the source boundary and calculate a stable logical batch ID.
2. Write files under a unique attempt prefix; never let two attempts write the same mutable data keys.
3. Wait for every upload to complete. An unfinished multipart upload is not a completed object.
4. Validate the exact object set, schema, row counts, checksums, and business-level reconciliation.
5. Publish the manifest using a create-if-absent/precondition operation so competing attempts cannot silently claim the same commit identity.
6. Update a small latest/current pointer only if the expected prior generation/version still matches, when a mutable pointer is required.
7. Let readers resolve the pointer to an immutable manifest and read only the objects listed there.

The manifest is the commit description. The pointer is a discoverability mechanism. A reader must not infer commitment by listing every object under the batch prefix.

### 3. Provider-specific conditional writes

Use each provider's native preconditions rather than pretending their APIs are identical.

- **Amazon S3:** use conditional request semantics such as `If-None-Match: *` for create-only publication and `If-Match` with the expected current ETag for compare-and-swap updates, where supported by the specific API operation and SDK version. Treat precondition failures as concurrency conflicts, not transient success.
- **Google Cloud Storage:** use generation preconditions. `ifGenerationMatch=0` expresses create-only behavior; an expected generation can protect replacement of an existing object. A generation mismatch means another writer changed the object and the caller must re-read state and decide deliberately.

Check the precise API operation and client-library support used. Conditional object writes protect a single object; they do not make the entire multi-object batch transactional.

### 4. Protect against stale writers and corrections

A stale writer can finish after a newer attempt and overwrite a mutable latest pointer unless the update is conditional and the publication policy checks logical ordering.

- Give each logical batch a stable identity and each attempt a unique ID.
- Keep committed manifests immutable.
- Store a monotonically comparable source sequence, watermark, or revision in the manifest/pointer state.
- Update the pointer with a generation/ETag precondition and verify that the candidate revision is allowed to supersede the current revision.
- Use a lease with fencing tokens or a transactional coordinator if provider-level conditional operations alone cannot enforce the required business ordering.

If two corrections for the same logical batch are legitimate, model them as explicit revisions with lineage to the prior commit. Do not silently replace an immutable manifest. Define whether readers see the latest accepted revision or a specific revision, and retain enough history to reproduce prior results.

### 5. ETags, checksums, and object identity

Do not assume an S3 ETag is always an MD5 checksum. Multipart uploads and some encryption/configuration paths mean the ETag may not represent the MD5 of the complete object. Use provider-supported checksum fields or compute and record a cryptographic checksum explicitly when end-to-end content verification is required.

For GCS, record the object's generation and checksum metadata. A generation identifies a particular object version; it is not a substitute for validating the intended content and schema.

When reading, verify that each manifest entry resolves to the expected object identity/version and checksum. If an object is missing or its generation/version differs, fail closed and alert/reconcile rather than silently consuming a different dataset.

### 6. Retry and failure recovery

- **Crash during upload:** the attempt has no committed manifest. Readers ignore it. Retry using a new attempt prefix or resume only after verifying every existing object against the intended content.
- **All files uploaded, manifest not published:** the data is still unpublished. Validate and publish the manifest on retry, or abandon the attempt and clean it up later.
- **Manifest published, caller timed out:** read the manifest by stable batch identity and verify its contents before attempting another publication. Do not blindly create a second logical commit.
- **Pointer update response lost:** read the pointer and compare its generation and manifest reference. Treat the operation as ambiguous until its outcome is established.
- **Concurrent publication:** one create-only/CAS operation wins. The loser reloads committed state and either accepts the winner as equivalent, creates an explicit later revision, or reports a conflict.

Cleanup must be conservative: delete only abandoned attempts that are provably unreferenced by committed manifests and past the configured safety period. Keep an audit record of cleanup decisions.

### 7. Reader protocol

Readers should:
1. Resolve the committed pointer or batch ID to one immutable manifest.
2. Validate the manifest schema and publication status.
3. Read exactly the listed objects, checking expected generation/version and checksums where required.
4. Reject incomplete or inconsistent manifests.
5. Record the manifest/revision used so the read is reproducible.

Every consumer must follow this protocol. A consumer that scans the raw prefix directly bypasses the safety guarantee.

### 8. Testing and evaluation

Test injected crashes after each file upload, after all uploads but before manifest creation, after manifest creation but before pointer update, and after pointer update with the client response deliberately lost. Run concurrent create-only and compare-and-swap attempts, including a stale writer that resumes after a newer revision. Delete or replace a referenced object and verify readers fail closed. Test multipart-upload abort/cleanup and ensure cleanup never removes referenced objects.

- **Weak:** Claims strong consistency means all files in a dataset appear atomically, or uses rename as a transaction.
- **Competent:** Uses a staging prefix and manifest, and explains why readers must honor a commit marker.
- **Strong:** Uses provider-native preconditions, immutable attempts, checksums/generations, and explicit retry behavior.
- **Exceptional:** Handles stale writers, corrections, ambiguous acknowledgements, reader verification, cleanup safety, and failure-injection tests while distinguishing provider guarantees from the application-level protocol.
