# AWS Step Functions and Lambda for ETL Orchestration — Detailed Interview Answers

This file contains the detailed interviewer answers and follow-up answers for aws step functions and lambda for etl orchestration. Candidate-facing prompts are in [AWS Step Functions and Lambda for ETL Orchestration — Interview Questions](../questions/step-functions-lambda-questions.md).

---

<a id="q-aws-pipe-002"></a>

## Q-AWS-PIPE-002 — “I Built Workflow Orchestration Using Step Functions and Lambda”

[Back to candidate question](../questions/step-functions-lambda-questions.md#q-aws-pipe-002)

## 1. What the résumé statement could mean

The statement is plausible but underspecified. It can describe very different levels of engineering:

| Implementation level | What the candidate may actually have built | Interview interpretation |
|---|---|---|
| Basic trigger | Lambda receives an event and calls Glue `StartJobRun`. | Job launcher, not necessarily workflow orchestration. |
| Basic dependency chain | Lambda starts job A, waits/polls, then starts job B. | Custom orchestration; ask about polling, timeout, duplicate starts and recovery. |
| Step Functions orchestration | State machine sequences jobs, branches on results, retries transient errors and handles failure notifications. | Genuine orchestration if the candidate understands execution semantics and failure paths. |
| Production workflow platform | Reusable state-machine patterns, parameterized jobs, idempotent batch identity, concurrency controls, durable publication, observability, replay and least-privilege roles. | Strong senior-level ownership if demonstrated with a real incident and operational evidence. |

The candidate must distinguish **starting a job**, **knowing that it completed**, **knowing that its data committed correctly**, and **making that data visible to downstream consumers**. These are four different things.

## 2. A defensible reference architecture

A common batch design:

1. **Trigger:** EventBridge, EventBridge Scheduler, an S3 event routed through EventBridge/SQS, an API or an upstream workflow starts a Step Functions execution. The input identifies the logical batch, source version/date, dataset and immutable configuration/artifact version.
2. **Validate input:** A short Lambda checks required parameters, manifest availability, allowed dataset and configuration. It should not scan or transform a large dataset.
3. **Prepare run context:** A Lambda or a direct service integration resolves metadata and returns a compact object: `batchId`, `dataset`, `sourceUri`, `sourceVersion`, `target`, `attemptId` and configuration version.
4. **Run ETL:** Step Functions invokes Glue or EMR. Where the integration supports it, use the optimized Run a Job pattern (`.sync`) so the workflow waits for job completion rather than treating job submission as job success.
5. **Validate output:** A separate validation step checks expected partitions/files, schema, row counts, control totals, duplicate keys and business rules. For large data, run validation in Glue/EMR or query the target; do not move data through Lambda.
6. **Publish/commit:** The job writes to an isolated attempt path or transactional table. Only after validation does a controlled commit publish a manifest, update a catalog/table snapshot or atomically advance a small pointer/metadata record.
7. **Notify and record:** Emit a completion event and persist workflow/job/commit identifiers for audit and downstream correlation.
8. **Failure path:** Classify the error, retry only safe transient failures, quarantine permanent data errors, alert with run context and leave incomplete attempts unpublished.

Step Functions owns **control flow**. Lambda performs short control-plane functions. Glue/EMR owns distributed data processing. S3/table-format commit logic owns dataset visibility.

## 3. Step Functions versus Lambda: what belongs where?

| Responsibility | Preferred component | Reason |
|---|---|---|
| State transitions and dependency ordering | Step Functions | Durable workflow state, branching, retries, parallel execution, wait and failure paths. |
| Lightweight input validation / metadata lookup | Lambda | Short bounded compute and service/API glue. |
| Large scans, joins, shuffles and distributed transformation | Glue / EMR | Distributed processing engines; not Lambda workloads. |
| Job submission and completion coordination | Step Functions optimized service integration where supported | Avoids custom polling and makes the job lifecycle visible in workflow history. |
| Complex custom API interaction not supported directly | Lambda or AWS SDK integration | Use only when the integration adds real value. |
| Durable business idempotency / commit state | Transactional database, catalog/table format or conditional object/metadata write | Workflow history alone is not the data commit protocol. |

Do not put a long-running ETL process inside Lambda merely because Lambda can invoke the next service. Lambda has its own execution, memory, payload and concurrency constraints. The Spark job belongs in Glue/EMR.

## 4. Direct Glue integration versus Lambda-start-and-poll

### Preferred simple pattern: Step Functions waits for Glue

The optimized Glue integration supports the Run a Job pattern:

```json
{
  "RunGlueJob": {
    "Type": "Task",
    "Resource": "arn:aws:states:::glue:startJobRun.sync",
    "Parameters": {
      "JobName": "customer-curation",
      "Arguments": {
        "--batch_id.$": "$.batchId",
        "--source_uri.$": "$.sourceUri",
        "--attempt_id.$": "$.Execution.Id"
      }
    },
    "Next": "ValidateOutput"
  }
}
```

This is an illustrative Amazon States Language fragment. The surrounding state machine, IAM policies, argument encoding, error handling and job configuration must be supplied and tested. The `.sync` pattern is supported for Glue in Standard Workflows; Express Workflows support request-response integrations only, not Run a Job or callback patterns.

### Alternative: Lambda starts the job and Step Functions polls

This can be justified if Lambda performs nontrivial custom submission logic, resolves a dynamic target, calls an unsupported API, or implements a deliberate integration boundary. In that design:

- Lambda calls `StartJobRun` and returns the `JobRunId` immediately.
- Step Functions stores that ID.
- A Wait state delays the next status check.
- A Task calls `GetJobRun`.
- A Choice state branches on terminal/nonterminal status.
- A timeout and failure path bound the polling loop.

Avoid putting a `while` loop with sleep/polling inside Lambda. It consumes Lambda duration and hides orchestration state. Also avoid a very short Step Functions polling interval: it increases Lambda/API calls and can hit service throttles without making the ETL job finish sooner.

**Critical follow-up:** If Lambda calls `StartJobRun` but times out before returning the JobRunId, Step Functions may not know whether Glue accepted the request. Retrying the Lambda can start a second job. The design needs a durable idempotency/claim record or a deterministic run-submission protocol; a Lambda timeout does not prove that the downstream API call did not happen.

## 5. Dependency management: what does “job B depends on job A” mean?

A dependency should be represented by an explicit success condition, not simply by a delay or by the existence of a file.

Good options:

- Sequential state transition: the state machine enters B only after A's task reports successful completion.
- Parallel state / Map: independent tasks run concurrently; the workflow joins only after the required branches complete.
- Data readiness contract: A publishes a committed manifest or table snapshot only after its output is complete; B consumes that committed version.
- External dependency: a Choice/Wait loop checks a durable upstream status or receives a callback/event, with timeout and stale-status protection.

A weak design says “wait five minutes and start the next job.” Elapsed time is not proof of completion.

A status row should include at least logical batch identity, dataset, state, attempt, start/end time, source version, job run ID and commit identifier. A stale `SUCCESS` for yesterday's batch must never satisfy today's dependency.

## 6. Retry, Catch and failure classification

Retries should be based on error semantics:

| Failure class | Example | Expected handling |
|---|---|---|
| Transient infrastructure/API | Throttling, temporary service error, transient network issue | Bounded retry with backoff and jitter where supported. |
| Capacity/concurrency | Job concurrency quota reached | Retry with controlled delay or queue admission; do not create a retry storm. |
| Data-quality / contract | Invalid schema, malformed mandatory field, failed reconciliation | Fail or quarantine; do not retry unchanged input indefinitely. |
| Configuration / permission | Missing IAM permission, invalid parameter, missing secret | Fail fast, alert and fix configuration. |
| Ambiguous completion | Job may have written output but caller timed out | Reconcile job/commit state before starting a new logical attempt. |

A senior candidate should explain:

- Which error names are retried and why.
- Maximum attempts and backoff strategy.
- Task timeout and overall workflow timeout.
- What the Catch path records and alerts.
- Whether a retry can repeat a side effect.
- How operators resume or redrive after fixing the root cause.

Do not retry every error with `States.ALL`. A permanent schema error will not become valid after five attempts.

**Important semantics:** Standard Workflows provide durable execution and an exactly-once workflow execution model for states unless Retry is configured. That does not make external side effects magically exactly once. A retried Task, duplicate trigger, ambiguous API response or data sink still requires idempotency. Express Workflows have different execution semantics: asynchronous Express is at-least-once and synchronous Express is at-most-once.

## 7. Idempotency and duplicate execution

Define a logical work identity separately from an attempt identity.

Example:

```text
logical_batch_id = dataset + source_business_date + source_version
attempt_id       = unique execution/attempt identifier
```

A robust workflow should:

1. Derive the same logical batch ID for duplicate triggers representing the same business input.
2. Acquire a conditional claim/lease in a durable store (for example, a DynamoDB item with a conditional write) so two executions cannot both become the publisher for the same logical batch.
3. Record the Step Functions execution ARN, Glue JobRunId, source identity and attempt.
4. Write each attempt to a distinct staging prefix, such as `staging/dataset/batch_id/attempt_id/`.
5. Make the final publication conditional and idempotent.
6. Treat a duplicate trigger as “already running”, “already committed” or “safe to resume”, not as permission to append the same data again.
7. Expire/release leases safely and reconcile abandoned claims after worker or workflow failure.

Execution names can help with duplicate Standard Workflow starts, but they are not a replacement for a business-level idempotency ledger. Express workflows do not provide the same execution-start idempotency behaviour.

## 8. Partial writes and commit protocol

A Glue job can successfully write some objects and then fail. S3 object writes are not a multi-object transaction. A prefix containing files is not automatically a committed dataset.

A defensible approach:

- Use an immutable attempt-specific output path.
- Write all output files there.
- Validate schema, expected partitions, record counts, control totals and business invariants.
- Publish a manifest or commit a transactional table snapshot only after validation.
- Make consumers read committed manifests/table snapshots, never discover in-progress output by listing a shared prefix.
- Retain failed attempt data for diagnosis or clean it later with a lifecycle/garbage-collection process.
- Ensure retries do not append a second copy or expose files from two attempts.

For Iceberg/Delta/Hudi or another transactional table, explain the actual catalog/commit semantics and isolation level used. Do not claim that writing Parquet files to S3 alone gives atomic dataset publication.

## 9. Parallelism, Map and downstream protection

Use Parallel when a small fixed set of independent branches should run together. Use Map when the workflow must process a collection of items. Distributed Map can run child workflows for large-scale fan-out, but it is not a license for unbounded concurrency.

A senior design should set a concurrency ceiling based on the narrowest downstream dependency:

- Source database connection limit.
- API rate limit.
- Glue concurrent job quota / account capacity.
- Subnet IP capacity for VPC-connected jobs.
- Target database write capacity.
- S3 request and small-file pressure.

If ten datasets can run concurrently but the source database tolerates only three extracts, cap the relevant Map concurrency at three or use a separate admission-control mechanism. A workflow that starts 100 Glue jobs at once can overload the source even if AWS accepts all job submissions.

## 10. Standard versus Express

| Dimension | Standard | Express |
|---|---|---|
| Maximum execution duration | Up to 1 year | Up to 5 minutes |
| Execution semantics | Exactly-once workflow execution unless Retry is configured | Asynchronous: at-least-once; synchronous: at-most-once |
| Run a Job `.sync` | Supported for supported integrations, including Glue | Not supported |
| Callback `.waitForTaskToken` | Supported for supported integrations | Not supported |
| Execution history | Durable Step Functions history; retained for 90 days after completion | Use CloudWatch Logs for execution history/inspection |
| Pricing model | State transitions | Number of executions, duration and memory |
| Typical fit | Long-running ETL, auditable batch orchestration | Short, high-volume event processing |

A 45-minute Glue workflow should generally use Standard if Step Functions must wait for the Glue job using `.sync`. Express has a five-minute maximum and does not support the Run a Job integration pattern.

## 11. State payload and data transfer

Step Functions state/task input and output has a 256 KiB limit. Do not put dataframes, file contents, large manifests or thousands of object records into state payloads.

Pass references and compact metadata:

```json
{
  "batchId": "customer-2026-12-09-v17",
  "dataset": "customer",
  "sourceUri": "s3://landing/customer/batch=2026-12-09/manifest.json",
  "sourceVersion": "v17",
  "attemptId": "attempt-unique-id",
  "configVersion": "release-2026-12-09.3"
}
```

For large item collections, keep the collection in S3 and use a supported Map/Distributed Map input mechanism rather than expanding the entire collection into workflow state.

## 12. IAM role boundaries

There are distinct identities:

- **Trigger principal:** permission to start the state machine.
- **Step Functions execution role:** permission to invoke Lambda, start/wait for Glue or EMR, write logs, and pass the job execution role where required.
- **Lambda execution role:** only the permissions needed by that function (for example, read a configuration item or call a narrow API).
- **Glue job role:** permission for the ETL process to read source data, write target data, access catalog/KMS/secrets and use required network resources.

Permission to call `glue:StartJobRun` is not the same as permission for the Glue job to read an S3 bucket or decrypt a KMS key. The workflow role may also require `iam:PassRole` scoped to the specific Glue job role. Do not give the Step Functions role broad data-plane access merely because it starts the job.

## 13. Observability and recovery evidence

Propagate these identifiers end-to-end:

- Source event ID / object version / CDC sequence.
- Logical batch ID and dataset.
- Step Functions execution ARN.
- Lambda request ID.
- Glue JobRunId / EMR job or step ID.
- Attempt ID and immutable output prefix.
- Validation result and manifest/table snapshot ID.

Useful signals include workflow execution failures/timeouts, time spent in each state, Lambda errors/throttles/duration/concurrency, Glue job state and duration, job queue/startup time, source lag, output validation failures, stale claims, DLQ depth and end-to-end data freshness.

For “rerun only the failed dataset”, the workflow needs per-dataset status and commit identity. A rerun should use the same logical batch identity but a new attempt ID, skip already committed datasets after validating their commit record, and execute only the failed/uncommitted unit. Do not simply restart the entire state machine with a different name and hope it skips completed work.

## 14. Strong answers to the interview follow-ups

1. **Trigger/workflow type:** Name the real trigger, explain duplicate delivery and why Standard/Express was chosen. A multi-stage Glue batch workflow lasting longer than five minutes points to Standard.
2. **State machine:** Draw actual states and branches. Explain sequential dependencies versus independent parallel stages and the concurrency cap.
3. **Lambda role:** Keep Lambda short and bounded. If it only starts a Glue job and polls, challenge why optimized `.sync` was not used.
4. **Dependency proof:** A downstream state starts after the upstream job reports terminal success and, separately, its data commit/validation contract is satisfied.
5. **Payload:** Pass IDs and S3 references, not data. Know the 256 KiB state/task payload limit.
6. **Retry:** Distinguish transient infrastructure errors from permanent data/configuration errors. Explain retry backoff, timeout, Catch and idempotency.
7. **Ambiguous job start:** A Lambda timeout after the API call may leave a running Glue job. Persist a submission/idempotency record and reconcile before launching another job.
8. **Duplicate trigger:** Use a business batch ID, conditional claim/lease and idempotent commit. A workflow execution name alone is not sufficient.
9. **Partial output:** Use attempt paths and a manifest/table commit; readers must not discover incomplete prefixes.
10. **Fan-out:** Bound Map concurrency according to source and target capacity. Explain what happens when one branch fails.
11. **Standard/Express:** Know duration, execution semantics and integration-pattern differences; do not call both “exactly once”.
12. **Recovery:** Persist per-dataset status, attempt and commit references; rerun only uncommitted work.
13. **IAM:** Separate trigger, Step Functions, Lambda and Glue roles; understand `iam:PassRole`.
14. **Observability:** Trace source event → execution ARN → job run → output commit, not just CloudWatch log messages.
15. **Testing:** Demonstrate fault injection around side effects and ambiguous completion, not only happy-path unit tests.

## 15. Interviewer scoring rubric

| Score | Evidence |
|---:|---|
| 0 — No evidence | Repeats service definitions; cannot explain a real workflow or identify what Lambda/Step Functions actually did. |
| 1 — Basic implementer | Has invoked Lambda and started Glue jobs, but cannot explain dependency state, failure semantics, retries or duplicate execution. |
| 2 — Competent | Can draw a working state machine, explain sequential/parallel dependencies, use retries/Catch, pass parameters and describe basic monitoring. |
| 3 — Strong senior | Understands `.sync`, Standard versus Express, payload limits, idempotency, job-run tracking, partial publication, bounded concurrency, IAM role separation and replay. |
| 4 — Exceptional | Explains an actual ambiguous-completion incident, durable claim/commit protocol, per-dataset recovery, retry classification, operational metrics, cost/quotas, failure injection and the trade-offs behind the architecture. |

### Red flags

- “Step Functions guarantees the ETL data is exactly once.”
- “Lambda waits until Glue finishes” without explaining timeout, polling or the integration pattern.
- “The next job starts after five minutes.”
- “If the Glue job fails, we retry it” without discussing files already written.
- “The S3 prefix exists, so the data is ready.”
- “We use the execution ID as the only idempotency key” without defining business batch identity and duplicate-trigger behaviour.
- “We use Express for a 45-minute Glue job.”
- “We pass the entire dataset/manifest through Step Functions.”
- Cannot explain which IAM role is used by Step Functions, Lambda and Glue.
- Cannot identify a real production failure, job run ID, execution history or recovery action.

### What to ask when the candidate claims personal ownership

Ask them to sketch one actual state machine and provide sanitized examples of:
- One execution input and output.
- One Glue JobRunId and how it was tracked.
- One retry/Catch branch.
- One duplicate or failed execution and its outcome.
- The data commit/manifest path.
- The IAM roles involved.
- One CloudWatch metric or alarm they used.

A candidate who genuinely built and operated this should be able to explain the system's behaviour under failure, not merely draw a happy-path diagram.

## References (AWS documentation)

- [Step Functions optimized service integrations and integration patterns](https://docs.aws.amazon.com/step-functions/latest/dg/integrate-optimized.html)
- [AWS Glue integration with Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/connect-glue.html)
- [Choosing Standard or Express workflow type](https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html)
- [Step Functions service quotas — payload, duration and history limits](https://docs.aws.amazon.com/step-functions/latest/dg/service-quotas.html)
- [Step Functions state machine concepts and service integration patterns](https://docs.aws.amazon.com/step-functions/latest/dg/concepts-statemachines.html)
- [Lambda asynchronous invocation retries and duplicate delivery](https://docs.aws.amazon.com/lambda/latest/dg/invocation-async-error-handling.html)
- [Lambda retry behaviour by invocation type](https://docs.aws.amazon.com/lambda/latest/dg/invocation-retries.html)



---

<!-- Consolidated from 05-aws-cloud/answers/05-glue-vpc-eni-cleanup-iam-cloudformation-answers.md; original answer content retained. -->

# AWS Glue Production Incident — Detailed Interviewer Answer
