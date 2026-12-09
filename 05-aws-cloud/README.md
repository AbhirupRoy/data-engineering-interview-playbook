# AWS and Cloud Data Platforms

**Scope:** Cloud primitives and managed services used to build secure, scalable, reliable data platforms.

## Technology-specific interview collections

- [AWS Glue — Interview Questions](questions/aws-glue-questions.md) — all Glue candidate prompts, grouped by fundamentals, senior production grilling, elimination scenarios, job types/runtime, CloudFormation/CI/CD, and VPC/ENI lifecycle.
- [AWS Glue — Detailed Interview Answers](answers/aws-glue-answers.md) — interviewer answers, follow-up answers, runtime and worker reference, CloudFormation examples, rubrics, red flags, and official references.
- [Amazon S3 — Interview Questions](questions/s3-questions.md) — object semantics, safe publication, idempotent ingestion, and S3/GCS publication design.
- [Amazon S3 — Detailed Interview Answers](answers/s3-answers.md) — detailed answers and follow-up reasoning for the S3/object-storage questions.

## Other technology-specific collections

- [Amazon EMR and EMR Serverless — Interview Questions](questions/emr-questions.md) · [Detailed Answers](answers/emr-answers.md)
- [Event-driven data ingestion — Interview Questions](questions/event-driven-ingestion-questions.md) · [Detailed Answers](answers/event-driven-ingestion-answers.md)
- [Data lake, catalog and query engines — Interview Questions](questions/data-lake-catalog-questions.md) · [Detailed Answers](answers/data-lake-catalog-answers.md)
- [Step Functions and Lambda orchestration — Interview Questions](questions/step-functions-lambda-questions.md) · [Detailed Answers](answers/step-functions-lambda-answers.md)

## Navigation and maintenance

- Candidate-facing questions and interviewer answers remain separate.
- Each primary question must link to its matching answer anchor; each answer must link back to its candidate-facing question.
- Keep all questions for one technology together in one question file and all corresponding answers in one answer file.
- Each technology has exactly one candidate-facing question page and one separate detailed interviewer-answer page. Do not create parallel legacy copies or topic fragments.
- Practical challenges remain in their own topic because they are standalone assessment exercises rather than ordinary topical interview-question collections.

## Coverage

The AWS material addresses S3 object semantics and publication; IAM/KMS and cross-account access; Glue job types, runtime compatibility, worker/capacity models, CloudFormation, CI/CD, networking and cleanup; EMR/EMR Serverless; event-driven ingestion; Step Functions/Lambda; data lake layouts, catalogs and query engines; monitoring, recovery, scaling and cost.

Be precise about object-store semantics; do not assume that rename, multi-object writes, or filesystem transactions behave like local POSIX operations.
