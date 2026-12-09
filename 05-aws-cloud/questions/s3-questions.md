# Amazon S3 and Object Storage — Interview Questions

All S3 and object-storage questions are grouped in this file. Detailed interviewer answers and follow-up answers are in [Amazon S3 — Detailed Answers](../answers/s3-answers.md).

The original question IDs and section anchors are retained.

---

<!-- Consolidated from 05-aws-cloud/questions/01-s3-object-storage-and-safe-publication.md; original section content retained. -->

# S3, Object Storage, and Safe Publication — Interview Questions

<a id="q-aws-s3-001"></a>

## Q-AWS-S3-001 — Why Object Storage Does Not Behave Like a POSIX Filesystem

**Difficulty:** Advanced  
**Category:** Object storage semantics  
**Question type:** Conceptual + design

**Primary question**

Explain why S3 and many object stores do not provide the same atomic rename semantics as a local POSIX filesystem. A pipeline writes a large dataset and must ensure readers never consume a partially published result. Design a safe publication strategy.

**Follow-ups**

1. What does rename commonly mean in an object store?
2. Why is copy-then-delete not an atomic rename?
3. How do multipart uploads affect visibility and completion?
4. What happens if a process crashes after uploading some data files but before publishing the dataset?
5. How would a manifest or pointer object help?
6. What concurrency and stale-writer problems remain?

**Answer:** [Read the detailed answer](../answers/s3-answers.md#q-aws-s3-001)

<a id="q-aws-s3-002"></a>

## Q-AWS-S3-002 — Design an Idempotent, Restartable File Ingestion

**Difficulty:** Senior  
**Category:** Reliability and data publication  
**Question type:** System design

**Primary question**

A daily ingestion job writes partitioned Parquet data to S3. The job can fail after uploading some files, and it may be retried. Design a process that prevents consumers from treating incomplete output as a successful batch and prevents retries from silently duplicating logical data.

**Follow-ups**

1. What is the batch identity?
2. How do you distinguish uploaded files from a committed batch?
3. How would you handle a retry with the same batch ID?
4. How do concurrent writers coordinate?
5. How do readers discover only committed data?
6. When would you use a table format instead of a custom manifest protocol?

**Answer:** [Read the detailed answer](../answers/s3-answers.md#q-aws-s3-002)


<a id="q-aws-obj-001"></a>

## Q-AWS-OBJ-001 — Design Safe Dataset Publication Across Amazon S3 and Google Cloud Storage

**Difficulty:** Senior  
**Category:** Cloud object storage, concurrency, and data publication  
**Question type:** Comparative design + failure analysis

**Primary question**

A data ingestion framework must publish large, multi-file Parquet datasets to either Amazon S3 or Google Cloud Storage (GCS). Consumers must never treat an incomplete run as a committed dataset. Jobs can fail midway, retry, or run concurrently for the same logical batch.

Design a provider-aware publication protocol. Explain which guarantees are provided by each object store for an individual object, which guarantees do not extend across a collection of objects, and how you would make retries and concurrent publication safe.

Your answer should compare:
- Object visibility and read-after-write consistency.
- The meaning and limitations of rename/copy/delete.
- Conditional writes and generation/version preconditions.
- Staging prefixes, manifests, commit markers, and reader behavior.
- Retry handling, stale writers, cleanup, and reconciliation.

**Progressive follow-ups**

1. If GCS makes an individual object replacement atomic and strongly consistent, why is that not enough to publish a dataset containing hundreds of Parquet files?
2. How would you implement create-if-absent for a commit marker in S3 and GCS?
3. How would you protect a mutable latest pointer from a stale writer overwriting a newer publication?
4. Why should an S3 ETag not automatically be treated as a content checksum?
5. What happens if a job uploads all data files but crashes before publishing the manifest?
6. How should readers behave when a manifest exists but one referenced object is missing or has an unexpected generation/version?
7. How would your design change if two workers legitimately publish corrections for the same logical batch?
8. What would you test with injected failures and concurrent writers?

**Answer:** [Read the detailed answer](../answers/s3-answers.md#q-aws-obj-001)


---
