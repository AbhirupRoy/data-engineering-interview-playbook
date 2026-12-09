# AWS and Cloud Data Platforms

**Scope:** Cloud primitives and managed services used to build secure, scalable, reliable data platforms.

## Question collections

- [S3, object storage, and safe publication](questions/01-s3-object-storage-and-safe-publication.md) — POSIX differences, idempotent ingestion, and provider-aware S3/GCS dataset publication with manifests and conditional writes.
- [EMR and EMR Serverless engineering](questions/02-emr-and-emr-serverless-engineering.md) — deployment-model choice, Spark resource tuning, Spot capacity, diagnostics, security, and cost.
- [Glue VPC ENI cleanup, IAM roles, and CloudFormation lifecycle](questions/05-glue-vpc-eni-cleanup-iam-cloudformation.md#q-aws-glue-003) — production incident scenario on subnet IP exhaustion, generated job names, the separate `glue:DeleteJob` and `ec2:DeleteNetworkInterface` permission paths, CloudTrail diagnosis, and flawed/corrected CloudFormation templates.
- [Service-agnostic PySpark: Glue to EMR portability](questions/01-aws-glue-interview-questions.md#q-aws-glue-002) — DataFrame versus DynamicFrame boundaries, Glue bookmark portability, platform adapters, dependency/runtime compatibility, and migration validation for EMR on EC2 and EMR Serverless.
- [AWS Glue developer engineering](questions/01-aws-glue-interview-questions.md) — DynamicFrame/DataFrame decisions, schema drift, bookmarks, security, encryption, testing, and performance.
- [Senior AWS Glue production grilling (10–15 years)](questions/02-senior-aws-glue-production-grilling.md) — evidence-based project deep dive, bookmark/replay correctness, Spark performance and cost claims, schema contracts, VPC/KMS security, CloudFormation deployment, and interviewer scoring.
- [AWS Glue video-call elimination round — questions and interviewer answers](questions/03-aws-glue-video-call-elimination-round.md) — five time-boxed verbal scenarios with follow-up probes, expected answers, red flags, scoring and elimination signals on the same page.
- [AWS Glue job types, runtime versions, CloudFormation and CI/CD](questions/04-aws-glue-job-types-runtime-cloudformation-cicd.md) — compares Spark batch/streaming, Python Shell and Ray; covers documented runtime versions and availability, worker/capacity models, an annotated CloudFormation parameter catalogue, CI/CD architecture, immutable artifact promotion, deployment and data-recovery considerations, and senior-level grilling questions with expected answers, follow-ups and scoring.
- [Event-driven data ingestion and orchestration](questions/02-event-driven-data-ingestion-and-orchestration.md)
- [Step Functions and Lambda ETL orchestration](questions/03-step-functions-lambda-etl-orchestration.md) — resume-claim grilling on state-machine design, Glue/EMR job execution, `.sync` versus Lambda polling, dependencies, retries, idempotency, partial publication, concurrency, IAM and recovery. — SQS, Kinesis, EventBridge, DMS CDC, S3 notifications, Lambda, Step Functions, Glue/EMR integration, retries, DLQs, backpressure, and idempotent publication.
- [Data lake catalog and query engineering](questions/03-aws-data-lake-catalog-and-query-engineering.md) — Glue Data Catalog, Athena, Redshift Spectrum, Lake Formation, partition projection, Parquet pruning, schema deployment, and governed access.

## Detailed answer collections

- [S3, object storage, and safe publication — detailed answers](answers/01-s3-object-storage-and-safe-publication-answers.md)
- [EMR and EMR Serverless — detailed answers](answers/02-emr-and-emr-serverless-engineering-answers.md)
- [AWS Glue — detailed answers](answers/01-aws-glue-answers.md)
- [Senior AWS Glue grilling — detailed interviewer answers and scoring rubric](answers/02-senior-aws-glue-production-grilling-answers.md)
- [AWS Glue video-call elimination round — interviewer answer key and scoring rubric](questions/03-aws-glue-video-call-elimination-round.md#interviewer-answer-key-and-scoring-rubric)
- [Event-driven ingestion and orchestration — detailed answers](answers/02-event-driven-data-ingestion-and-orchestration-answers.md)
- [Data lake catalog and query engineering — detailed answers](answers/03-aws-data-lake-catalog-and-query-engineering-answers.md)

## Planned coverage

- S3 object semantics, consistency, multipart uploads, and safe publication patterns.
- IAM, KMS, cross-account access, and least-privilege design.
- Glue, EMR, EMR Serverless, Lambda, SQS, SNS, Kinesis, EventBridge, Step Functions, and DMS CDC.
- Data lake layouts, partitioning, lifecycle, and catalog integration.
- Monitoring, failure recovery, scaling, capacity, and cost optimization.

Be precise about object-store semantics; do not assume that rename, multi-object writes, or filesystem transactions behave like local POSIX operations.
