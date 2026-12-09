# Amazon S3 — Detailed Interview Answers

This file contains interviewer answers and follow-up answers for S3 and object-storage questions. Candidate-facing prompts are in [Amazon S3 — Interview Questions](../questions/s3-questions.md).

Original question IDs and answer anchors are retained.

---

<a id="q-aws-s3-001"></a>

## Q-AWS-S3-001 — Why Object Storage Does Not Behave Like a POSIX Filesystem

[Back to question](../questions/s3-questions.md#q-aws-s3-001)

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

[Back to question](../questions/s3-questions.md#q-aws-s3-002)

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

[Back to question](../questions/s3-questions.md#q-aws-obj-001)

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

---

## Progressive follow-up answers

The following sections map to the three question IDs in the [S3 and object-storage question collection](../questions/01-s3-object-storage-and-safe-publication.md).

<a id="q-aws-s3-001-follow-ups"></a>

### Q-AWS-S3-001 — Follow-up answers

1. **Meaning of rename:** Object stores generally identify objects by bucket and key; they do not expose a POSIX directory entry that can be atomically renamed. A filesystem-like rename is commonly implemented as copy to a new key followed by delete of the old key.
2. **Why copy/delete is not atomic:** The copy and delete are separate requests. Readers can observe both names, only the old name, or the new name while cleanup is incomplete; a failure between operations leaves both. It does not atomically switch an entire dataset namespace.
3. **Multipart visibility:** Uploaded parts are not a completed object visible as the final object. The object becomes available when multipart upload completion succeeds. An abandoned multipart upload consumes storage until aborted or lifecycle-cleaned; failed completion must be handled explicitly.
4. **Crash before publication:** Uploaded files may remain as uncommitted/orphaned objects. Readers must not infer dataset completeness by listing a prefix. Keep them under an immutable attempt prefix and publish a manifest/commit marker only after validating every referenced object.
5. **Manifest/pointer:** A manifest lists the exact immutable object keys and metadata (size, checksum/version, schema, row counts, batch identity). A small pointer or commit marker publishes the manifest only after validation. Readers resolve the pointer, read the manifest, and consume only listed objects.
6. **Remaining concurrency problems:** Two writers may race to publish the same logical batch; a stale writer may overwrite a newer pointer; retries may create duplicate attempts; and cleanup may delete referenced files. Use unique attempt IDs, conditional create/update or compare-and-swap with version/ETag preconditions, fencing/version numbers, immutable manifests, and reference-aware cleanup.

<a id="q-aws-s3-002-follow-ups"></a>

### Q-AWS-S3-002 — Follow-up answers

1. **Batch identity:** Define a stable logical batch key from source identity and source boundary (for example, entity plus date/window or source offset range), distinct from an execution attempt ID. Retries reuse the batch ID but get a new attempt ID.
2. **Uploaded versus committed:** Upload data files to an immutable attempt prefix and validate expected files, sizes/checksums, schema, and row counts. Only a committed manifest/marker or catalog/table-format commit makes the batch visible to compliant readers.
3. **Retry same batch ID:** Inspect durable batch state. If already committed, return the prior result; if incomplete, resume or abandon the old attempt and create a new one. Do not append a second logical batch blindly. Make commit conditional so two retries cannot both publish.
4. **Concurrent writers:** Use a lease/fencing token or conditional pointer update based on an expected object version/ETag/generation. The winner publishes one revision; stale writers fail their precondition and must reconcile rather than overwrite the newer pointer.
5. **Reader discovery:** Readers consult the committed manifest/pointer or a transactional table format; they never scan arbitrary attempt prefixes. Validate referenced objects and fail closed if a file is missing or has the wrong version/checksum.
6. **Use a table format when:** Multiple writers/readers need snapshot isolation, atomic metadata commits, schema/partition evolution, concurrent commits, and incremental maintenance. Iceberg/Delta/Hudi can provide a managed table-level protocol, but require compatible engines/catalogs and correct commit/locking configuration. A custom manifest is appropriate only when its simpler contract is sufficient and rigorously implemented.

<a id="q-aws-obj-001-follow-ups"></a>

### Q-AWS-OBJ-001 — Follow-up answers

1. **Why object atomicity is insufficient:** Strong consistency and atomic replacement apply to an individual object. A dataset of hundreds of files requires a multi-object commit protocol; there is no single atomic operation that publishes all data objects together.
2. **Create-if-absent:** On S3, use a conditional PutObject with If-None-Match: * for a new commit marker (or the supported conditional multipart completion path for large objects). On GCS, use generation-match preconditions such as ifGenerationMatch=0. Treat precondition failure as evidence another writer won; read and reconcile the committed revision.
3. **Protect latest pointer:** Use compare-and-swap: read the current version/ETag/generation, then conditionally update only if it is still the expected version. Include a monotonic publication revision or fencing token so a stale writer cannot publish after a newer owner.
4. **ETag is not always checksum:** Multipart uploads and encryption/configuration can make an ETag differ from a simple MD5 of object content. Store and validate an explicit supported checksum (such as S3 checksum fields or a manifest checksum) and object version/generation where available.
5. **Crash before manifest:** The uploaded files remain an uncommitted attempt. Readers ignore them; a retry validates/reuses or abandons the attempt, then publishes a manifest only after all referenced objects are complete.
6. **Missing/wrong generation:** Readers fail closed, do not silently skip the file, and raise a publication-integrity error. Compare generation/version, size, and checksum; quarantine the manifest/batch and alert for repair.
7. **Concurrent corrections:** Give each correction a new immutable revision with source version and reason. Serialize or conditionally publish the winning revision according to a defined source precedence rule; never overwrite the prior manifest. Keep a revision history so readers can pin a consistent snapshot.
8. **Failure/concurrency tests:** Inject crashes after every upload and commit boundary, lost acknowledgements, missing/corrupt objects, stale writer resumes, simultaneous create-only attempts, failed compare-and-swap, and cleanup races. Assert that readers see either the old committed revision or the new complete revision, never a partial mixture.



---

<!-- Consolidated from 05-aws-cloud/answers/02-emr-and-emr-serverless-engineering-answers.md; original answer content retained. -->

# EMR and EMR Serverless — Detailed Answers
