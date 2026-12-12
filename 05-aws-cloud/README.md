# AWS and Cloud Data Platforms

**Scope:** Cloud primitives and managed services used to build secure, scalable, reliable data platforms for data engineering workloads.

This folder is organized by technology. Each technology has exactly one candidate-facing question collection and one separate interviewer-answer collection. Questions are grouped into meaningful sub-sections within those files; answers follow the same question IDs and provide expected reasoning, follow-up answers, implementation detail, evaluation criteria, and references where applicable.

## Technology collections

| Technology | Candidate-facing questions | Interviewer answers |
|---|---|---|
| **AWS Glue** | [AWS Glue — Interview Questions](questions/aws-glue-questions.md) | [AWS Glue — Detailed Interview Answers](answers/aws-glue-answers.md) |
| **Amazon S3 and object storage** | [S3 — Interview Questions](questions/s3-questions.md) | [S3 — Detailed Interview Answers](answers/s3-answers.md) |
| **Amazon EMR and EMR Serverless** | [EMR — Interview Questions](questions/emr-questions.md) | [EMR — Detailed Interview Answers](answers/emr-answers.md) |
| **Event-driven ingestion** | [Event-driven ingestion — Interview Questions](questions/event-driven-ingestion-questions.md) | [Event-driven ingestion — Detailed Interview Answers](answers/event-driven-ingestion-answers.md) |
| **AWS data lake, catalog and query engineering** | [Data lake and catalog — Interview Questions](questions/data-lake-catalog-questions.md) | [Data lake and catalog — Detailed Interview Answers](answers/data-lake-catalog-answers.md) |
| **Step Functions and Lambda orchestration** | [Step Functions and Lambda — Interview Questions](questions/step-functions-lambda-questions.md) | [Step Functions and Lambda — Detailed Interview Answers](answers/step-functions-lambda-answers.md) |

## Organization rules

- Keep all questions for a technology in its single question file, arranged under topic/interview-format sub-sections.
- Keep all corresponding model answers, follow-up answers, implementation examples, evaluation guidance and references in its single answer file.
- Keep questions and answers separate. Each question links to its answer by stable question ID/anchor; answer collections link back to the corresponding candidate prompt where applicable.
- Do not create additional numbered fragments, parallel “all AWS” copies, or legacy topic files. Add new material to the appropriate technology collection.
- Keep a distinct collection only when it represents a genuinely different technology or engineering boundary. For example, Step Functions orchestration is separate from event-driven ingestion, while Glue job types, runtime, CloudFormation, CI/CD and Glue networking remain sections within the Glue collection.
- Preserve original question IDs and useful descriptions when reorganizing content. Do not silently drop follow-ups, scenarios, scoring guidance, code, or technical caveats.

## Coverage

The collections cover S3 object semantics and safe publication; IAM/KMS and cross-account access; Glue job types, runtime compatibility, worker/capacity models, CloudFormation, CI/CD, networking and cleanup; EMR/EMR Serverless; event-driven ingestion; Step Functions/Lambda; data lake layouts, catalogs and query engines; monitoring, recovery, scaling and cost.

Be precise about object-store semantics. Do not assume that rename, multi-object writes, or filesystem transactions behave like local POSIX operations.
