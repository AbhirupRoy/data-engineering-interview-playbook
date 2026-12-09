# AWS and Cloud Data Platforms

**Scope:** Cloud primitives and managed services used to build secure, scalable, reliable data platforms.

## Consolidated interview collections

- [AWS / Cloud — Interview Questions](questions/aws-cloud-interview-questions.md) — all candidate-facing AWS and cloud prompts, including Glue, S3, EMR, event-driven ingestion, Step Functions/Lambda, data lake governance, CloudFormation/CI/CD, and the Glue VPC/ENI incident.
- [AWS / Cloud — Detailed Interview Answers](answers/aws-cloud-interview-answers.md) — detailed interviewer answers, progressive follow-up answers, worked examples, CloudFormation templates, scoring rubrics, red flags, and references.

The original topic files are retained as compatibility pointers for existing bookmarks and inbound links. The consolidated collections preserve the original question IDs and section anchors.

## Navigation and maintenance

- Question and answer content is deliberately separate.
- Every primary question links to its answer section; each answer section links back to the consolidated question collection.
- The Glue video-call elimination round keeps candidate prompts separate from its interviewer-only answer key, which is now in the consolidated answer collection.
- Practical challenges remain in their own topic because they are standalone assessment exercises rather than ordinary topical interview-question collections.

## Coverage

The collection covers:

- S3 object semantics, consistency, multipart uploads, and safe publication patterns.
- IAM, KMS, cross-account access, and least-privilege design.
- Glue, EMR, EMR Serverless, Lambda, SQS, Kinesis, EventBridge, Step Functions, and DMS CDC.
- Data lake layouts, partitioning, lifecycle, catalog integration, Athena, Redshift Spectrum, and Lake Formation.
- Glue job types, runtime compatibility, worker/capacity models, CloudFormation, CI/CD, release promotion, and rollback.
- Monitoring, failure recovery, scaling, capacity, and cost optimization.

Be precise about object-store semantics; do not assume that rename, multi-object writes, or filesystem transactions behave like local POSIX operations.
