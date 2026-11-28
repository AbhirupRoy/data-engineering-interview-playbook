# AWS and Cloud Data Platforms

**Scope:** Cloud primitives and managed services used to build secure, scalable, reliable data platforms.

## Question collections

- [S3, object storage, and safe publication](questions/01-s3-object-storage-and-safe-publication.md) — rename semantics, incomplete uploads, manifests, commit markers, idempotency, and restartable file ingestion.
- [EMR and EMR Serverless engineering](questions/02-emr-and-emr-serverless-engineering.md) — deployment-model choice, Spark resource tuning, Spot capacity, diagnostics, security, and cost.

## Detailed answer collections

- [S3, object storage, and safe publication — detailed answers](answers/01-s3-object-storage-and-safe-publication-answers.md)
- [EMR and EMR Serverless — detailed answers](answers/02-emr-and-emr-serverless-engineering-answers.md)

## Planned coverage

- S3 object semantics, consistency, multipart uploads, and safe publication patterns.
- IAM, KMS, cross-account access, and least-privilege design.
- Glue, EMR, EMR Serverless, Lambda, SQS, SNS, and Kinesis.
- Data lake layouts, partitioning, lifecycle, and catalog integration.
- Monitoring, failure recovery, scaling, capacity, and cost optimization.

Be precise about object-store semantics; do not assume that rename, multi-object writes, or filesystem transactions behave like local POSIX operations.

- [AWS Glue interview questions](questions/01-aws-glue-interview-questions.md) — DynamicFrame versus DataFrame, schema drift, bookmarks, security, encryption, testing, and performance.
- [AWS Glue detailed answers](answers/01-aws-glue-answers.md)
