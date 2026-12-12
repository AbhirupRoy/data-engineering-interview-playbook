# AWS Step Functions and Lambda for ETL Orchestration — Interview Questions

All aws step functions and lambda for etl orchestration questions are grouped in this file. Detailed interviewer answers and follow-ups are in [AWS Step Functions and Lambda for ETL Orchestration — Detailed Answers](../answers/step-functions-lambda-answers.md).

---

# AWS Step Functions and Lambda for ETL Orchestration — Interview Questions

<a id="q-aws-pipe-002"></a>

## Q-AWS-PIPE-002 — “I Built Workflow Orchestration Using Step Functions and Lambda”

**Difficulty:** Senior / 10–15 years  
**Category:** AWS orchestration, serverless, ETL reliability, distributed systems  
**Question type:** Resume-claim validation + architecture deep dive + failure analysis

### Candidate-facing question (read this verbatim)

Your résumé says:

> “Developed workflow orchestration and automation using AWS Step Functions and AWS Lambda for ETL job execution and dependency management.”

Assume you are describing a production data pipeline that ingests data from multiple sources, runs several ETL jobs, and publishes curated datasets for downstream consumers.

**Walk me through one real workflow you designed or implemented.** Start with the event that triggers it and take me through a successful run. Explain what Step Functions did, what each Lambda function did, which service actually performed the data transformation, and how one stage knew that its dependency had completed successfully.

Then take me through a production failure: one ETL stage fails after writing some output, but before the workflow records it as successful. A retry or duplicate trigger arrives. Explain exactly what happens, what gets executed again, how you prevent duplicate or partial data from becoming visible, and how an operator recovers the run.

Do not answer only with AWS service definitions. Draw or describe the actual states, inputs/outputs, job identifiers, retry paths, and durable records you used. I will ask you to justify the design choices and failure semantics.

### Progressive interviewer follow-ups

1. **Reconstruct the workflow.** What triggered the state machine—EventBridge, S3, EventBridge Scheduler, an API, or another workflow? Was it Standard or Express, and why?
2. **Draw the state machine.** Name the states and transitions. Where did you use Task, Choice, Parallel, Map, Wait, Succeed and Fail states? Which stages were sequential and which could run concurrently?
3. **Separate orchestration from execution.** Why did you use Lambda? Which work belonged in Lambda and which belonged in Glue, EMR or another processing engine?
4. **Challenge the Lambda wrapper.** Did Lambda call Glue `StartJobRun` and poll `GetJobRun`? Why not use the Step Functions optimized Glue integration with `.sync`? When would polling or a callback pattern be justified?
5. **Dependency management.** How did stage B know stage A had completed successfully? Was it based on a Step Functions state transition, a job status API, a database status row, an S3 marker, or a manifest? What prevented a stale success marker from satisfying a new run?
6. **Pass data between states.** What did the state input/output contain? Did you pass data itself or references such as S3 URI, batch ID, source version and job run ID? What happens when the payload becomes large?
7. **Retries and error classification.** Which failures were retryable? Which were permanent? How did you configure backoff, maximum attempts, Catch paths, timeouts and alerts? Could retrying a task start a second ETL job?
8. **The ambiguous completion incident.** Glue wrote output files, but the job timed out before Step Functions received a successful response. The workflow retries. How do you determine whether the first attempt committed valid output, and how do you prevent a duplicate publish?
9. **Duplicate triggers and idempotency.** The same S3 event arrives twice or the scheduler starts the same logical batch twice. What is your idempotency key? Where is it stored, and how is concurrent execution controlled?
10. **Partial output and publication.** A job writes 400 of 500 expected files and fails. How do you ensure downstream consumers do not read an incomplete dataset? Explain attempt-specific paths, validation, manifests or table-format commits.
11. **Parallelism and fan-out.** Ten independent datasets can be processed concurrently, but one shared database can tolerate only three concurrent extracts. How do you model this limit? What are the risks of an unbounded Map state?
12. **Standard versus Express.** Compare execution duration, execution semantics, history, service integration patterns and cost model. Which would you select for a 45-minute Glue workflow?
13. **Operational recovery.** An operator must rerun only the failed dataset for business date D without rerunning successful datasets. What durable state and workflow design make that safe?
14. **Security.** Which IAM role does Step Functions assume? Which role does Lambda use? Which role does Glue use? Explain the difference between permission to start a job and permission for the job to read/write data.
15. **Observability.** How do you correlate the original source event, state-machine execution, Lambda request, Glue JobRunId, batch ID and output commit? Which metrics and logs help diagnose a stuck workflow?
16. **Cost and service limits.** How do state transitions, Lambda invocations, polling frequency, Glue startup time, Map concurrency and payload limits affect the design?
17. **Testing.** How did you test retries, duplicate events, timeout after side effects, partial writes, throttling, dependency failure and manual redrive? Which parts were unit-tested versus integration-tested?

### Interviewer instruction

Do not reveal the expected architecture before the candidate answers. Ask for the candidate's actual workflow first. If they claim ownership, ask them to draw the state machine and explain one real failure using concrete execution IDs, job-run IDs, retry counts, data paths and recovery steps (they can use sanitized examples).

**Answer:** [Read the detailed interviewer answer, implementation patterns, failure scenarios and scoring rubric](../answers/step-functions-lambda-answers.md#q-aws-pipe-002)


---

<!-- Consolidated from 05-aws-cloud/questions/03-step-functions-lambda-etl-orchestration.md; original candidate-facing prompt and follow-ups retained. -->
