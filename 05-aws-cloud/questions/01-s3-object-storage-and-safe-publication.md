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

**Answer:** [Read the detailed answer](../answers/01-s3-object-storage-and-safe-publication-answers.md#q-aws-s3-001)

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

**Answer:** [Read the detailed answer](../answers/01-s3-object-storage-and-safe-publication-answers.md#q-aws-s3-002)
