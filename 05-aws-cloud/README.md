# AWS and Cloud Data Platforms

**Scope:** Cloud primitives and managed services used to build secure, scalable, reliable data platforms.

## Technology-specific interview collections

- [AWS Glue — Interview Questions](questions/aws-glue-questions.md) — all Glue candidate prompts, grouped by fundamentals, senior production grilling, elimination scenarios, job types/runtime, CloudFormation/CI/CD, and VPC/ENI lifecycle.
- [AWS Glue — Detailed Interview Answers](answers/aws-glue-answers.md) — interviewer answers, follow-up answers, runtime and worker reference, CloudFormation examples, rubrics, red flags, and official references.
- [Amazon S3 — Interview Questions](questions/s3-questions.md) — object semantics, safe publication, idempotent ingestion, and S3/GCS publication design.
- [Amazon S3 — Detailed Interview Answers](answers/s3-answers.md) — detailed answers and follow-up reasoning for the S3/object-storage questions.

## Other AWS topics awaiting the same technology-level organization

The existing EMR, event-driven ingestion, data-lake/catalog, and Step Functions/Lambda material is retained in the legacy AWS-wide collections while it is separated into its own question/answer pairs. Those broad files are retained as a recovery/archive source, not the preferred navigation entry point:

- [Legacy AWS-wide question archive](questions/aws-cloud-interview-questions.md)
- [Legacy AWS-wide answer archive](answers/aws-cloud-interview-answers.md)

## Navigation and maintenance

- Candidate-facing questions and interviewer answers remain separate.
- Each primary question must link to its matching answer anchor; each answer must link back to its candidate-facing question.
- Keep all questions for one technology together in one question file and all corresponding answers in one answer file.
- Legacy source paths are retained as compatibility pointers where they have been redirected. Do not delete the archives until every technology migration and link audit is complete.
- Practical challenges remain in their own topic because they are standalone assessment exercises rather than ordinary topical interview-question collections.

## Coverage

The AWS material addresses S3 object semantics and publication; IAM/KMS and cross-account access; Glue job types, runtime compatibility, worker/capacity models, CloudFormation, CI/CD, networking and cleanup; EMR/EMR Serverless; event-driven ingestion; Step Functions/Lambda; data lake layouts, catalogs and query engines; monitoring, recovery, scaling and cost.

Be precise about object-store semantics; do not assume that rename, multi-object writes, or filesystem transactions behave like local POSIX operations.
