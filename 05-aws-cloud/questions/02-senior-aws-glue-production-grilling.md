# Senior AWS Glue — Production Engineering Grilling (10–15 Years)

<a id="q-aws-glue-sr-001"></a>
## Q-AWS-GLUE-SR-001 — Reconstruct a Production Pipeline You Personally Owned

**Answer:** [Read the detailed interviewer answer](../answers/02-senior-aws-glue-production-grilling-answers.md#q-aws-glue-sr-001)

**Difficulty:** Expert | **Type:** Evidence-based project deep dive

Pick one real AWS Glue pipeline that you personally changed or operated. Reconstruct one representative production run from source arrival to consumer-visible publication. Do not start with an architecture diagram or a service list.

On a whiteboard, show the source/arrival contract, trigger/orchestrator, Glue job type and runtime, transformations, catalog use, target, downstream consumer, workload shape, freshness objective, concurrency, failure rate, and what you personally implemented. Include one real incident and one design decision you would now change.

**Progressive follow-ups**
1. Draw the actual run path, including every durable boundary. At which point is output committed and safe for consumers?
2. Give a representative run's approximate input bytes, file/record count, worker type/count, duration, retries and output size. Which figures came from telemetry and which are estimates?
3. Name the Glue runtime/GlueVersion and Spark/Python compatibility constraints. How did you validate a runtime upgrade?
4. Which parts were Glue-specific and which were ordinary Spark, S3, IAM, networking or Snowflake behavior?
5. What did you personally write, debug, review or decide? What evidence could another engineer use to verify that ownership?
6. Describe one failure from detection through recovery. What was the business impact, and how did you prove the recovered dataset was correct?

<a id="q-aws-glue-sr-002"></a>
## Q-AWS-GLUE-SR-002 — Prove Incremental Correctness, Bookmark Semantics and Replay Safety

**Answer:** [Read the detailed interviewer answer](../answers/02-senior-aws-glue-production-grilling-answers.md#q-aws-glue-sr-002)

**Difficulty:** Expert | **Type:** Failure analysis and correctness design

A Glue Spark job reads new files from an S3 landing prefix, transforms them, and writes curated Parquet consumed by Snowflake. It uses job bookmarks. A run writes some output files and then fails before the downstream success signal. The next run may see some of the same source objects. A producer can replace an object key or deliver a late file.

Explain how you prevent missing, duplicated, partially published or silently changed data. Draw the state transitions; do not answer “enable bookmarks and retries.”

**Progressive follow-ups**
1. Precisely explain what the bookmark tracks for this source and what it does not make atomic. Where do `job.init`, `transformation_ctx` and `job.commit` fit?
2. What happens if the source path or transformation context changes while the job name and bookmark state remain? How would you migrate safely?
3. For S3, how do object last-modified times, overwritten keys, late arrivals and replays affect bookmark behavior? What source contract would you insist on?
4. Design the output commit protocol. How do you distinguish files from an incomplete attempt from a complete published batch?
5. What is your recovery procedure if the data write succeeds but the bookmark commit or downstream notification fails? What if the bookmark advances but sink publication is incomplete?
6. How would the answer change for JDBC incremental reads with bookmark keys, and for CDC with updates and deletes rather than append-only files?

<a id="q-aws-glue-sr-003"></a>
## Q-AWS-GLUE-SR-003 — Diagnose a Slow and Expensive Glue Job Without Guessing

**Answer:** [Read the detailed interviewer answer](../answers/02-senior-aws-glue-production-grilling-answers.md#q-aws-glue-sr-003)

**Difficulty:** Expert | **Type:** Performance incident and cost-claim verification

### Read this scenario aloud

“I want you to diagnose a production AWS Glue performance incident. You inherit a Spark ETL job that reads a large fact dataset from S3, joins it to reference data, applies business transformations, and writes partitioned Parquet for downstream analytics.

The team reports three symptoms:

- Runtime varies sharply between runs, even when the reported input volume looks similar.
- Some runs spend a long time in a small number of tasks; other runs show substantial shuffle spill and garbage-collection activity.
- A previous engineer claims the job was optimized and ETL cost fell by 30%, but nobody can show the baseline, workload normalization, or cost calculation.

You are responsible for deciding whether the job is actually inefficient, identifying the dominant bottleneck, and validating any proposed optimization.

**Talk me through the first 10–15 minutes of your investigation.** Tell me exactly which artifacts and metrics you would inspect first, what patterns you expect to see, and how each observation would change your next hypothesis. Do not begin by proposing a bigger worker, auto scaling, caching, broadcast, or salting. First establish what is slow and why.”

### Interviewer evidence-release sequence

Do not provide every metric at once. Ask the candidate what they need, then reveal one evidence set at a time:

1. **Baseline request:** Ask for input bytes and object counts, run duration breakdown, worker configuration, concurrency, retries, output size, freshness/SLA, and actual cost source. If the candidate does not ask for comparable workload scope, challenge the 30% claim.
2. **Execution evidence:** If requested, provide Spark UI/Glue metrics showing stage duration, task-duration distribution, shuffle read/write, spill, GC, executor utilization/loss, and output file sizes. Ask which metric is diagnostic rather than merely correlated.
3. **Data-distribution evidence:** Reveal that one join key is much more frequent than the median only if the candidate asks for key-frequency or partition-level skew analysis. Ask how they would prove that the hot key causes the straggler.
4. **Configuration evidence:** Reveal worker type/count, Glue version, auto-scaling setting, execution class, shuffle partition settings, and relevant job arguments. Ask which settings affect compute capacity, scheduling, or Spark execution—and which do not fix the observed cause.
5. **Optimization proposal:** Only after diagnosis, ask the candidate to choose one change, predict its measurable effect, define a controlled benchmark, and state the correctness/SLA risks.

### Required candidate output

Before finishing, the candidate must provide:
- A ranked list of root-cause hypotheses and the evidence supporting each.
- One proposed change tied to a specific bottleneck.
- A before/after measurement plan using the same business workload and output contract.
- A cost calculation normalized by successful work, including retries and failed runs where material.
- A rollback trigger and checks proving row counts, aggregates, schema, freshness, and output publication remain correct.

### Progressive follow-ups

**Progressive follow-ups**
1. Reconstruct the before/after baseline: same input scope, distribution, output contract, freshness, retries and success criteria. Which cost numerator and workload denominator would you compare?
2. Which Spark UI/Glue observability signals distinguish source listing/scan, skew, shuffle, spill, GC, stragglers, driver pressure and small-file overhead?
3. How would you prove or disprove a hot-key join? Explain when broadcast, AQE, repartitioning, salting or pre-aggregation is appropriate—and when each can make things worse.
4. Explain worker type/count, executor parallelism, shuffle partitions, Glue auto scaling and FLEX execution class. Which changes capacity, and which changes scheduling/start-time expectations?
5. How do file size, partition cardinality, pushdown predicates, column pruning, S3 listing and output coalescing affect runtime and downstream query cost?
6. Give a defensible 30% cost-reduction calculation. What did you hold constant, what new failure/latency risk did you introduce, and how would you detect a misleading comparison?

<a id="q-aws-glue-sr-004"></a>
## Q-AWS-GLUE-SR-004 — Handle Schema Drift, Data Quality and Catalog Contracts

**Answer:** [Read the detailed interviewer answer](../answers/02-senior-aws-glue-production-grilling-answers.md#q-aws-glue-sr-004)

**Difficulty:** Expert | **Type:** Data contract and production change control

A source team adds fields, changes an identifier from integer to string, sends malformed decimals, and occasionally omits a required field. A Glue crawler updates catalog metadata. A downstream Snowflake model expects a stable schema and must not silently publish corrupted data.

Design the schema and data-quality contract across landing, Glue processing, catalog metadata, curated output and Snowflake consumption.

**Progressive follow-ups**
1. When would you use a crawler, and when would you own the schema explicitly? Why is a crawler result not automatically a safe production contract?
2. Separate additive, breaking, ambiguous-type and malformed-value changes. Which can be accepted, quarantined, rejected or require consumer coordination?
3. How would you validate decimal precision, timestamps/time zones, nullability, uniqueness, referential integrity and unexpected columns before publication?
4. Where would Glue Data Quality/DQDL fit? Which checks belong in Spark code or domain validation instead, and how do you handle a failed rule?
5. How do you make schema changes backward-compatible across job versions and consumers? How do you deploy catalog/table changes without a race?
6. What evidence proves bad records were isolated and the good dataset was not partially published? How do you reconcile counts and amounts through to Snowflake?

<a id="q-aws-glue-sr-005"></a>
## Q-AWS-GLUE-SR-005 — Secure a Glue-to-JDBC/Snowflake Pipeline in a VPC

**Answer:** [Read the detailed interviewer answer](../answers/02-senior-aws-glue-production-grilling-answers.md#q-aws-glue-sr-005)

**Difficulty:** Expert | **Type:** Application security and connectivity diagnosis

A Glue Spark job in private subnets reads from S3, retrieves a database credential, connects to a private JDBC source, writes to S3 and loads Snowflake. It fails intermittently with connection timeouts or KMS access errors. A developer proposes attaching AdministratorAccess to the job role.

Trace the identity, network and encryption paths. Explain how you diagnose and fix the problem without broadening permissions indiscriminately.

**Progressive follow-ups**
1. Separate the Glue job role, service-linked role, resource policies, caller permissions and `iam:PassRole`. Which principal needs each permission?
2. Trace subnet route, security groups, DNS, VPC endpoints/NAT, JDBC endpoint and return traffic. How do you distinguish network timeout from authentication or TLS failure?
3. Explain the access path for S3 SSE-KMS, Secrets Manager, CloudWatch Logs and customer-managed keys. Where can key policy/grants block an otherwise valid IAM role?
4. How do you rotate credentials and prevent them leaking through job arguments, logs, exception traces, Spark UI or connection properties?
5. What changes when Lake Formation governs catalog/table access? Why might S3 IAM permission alone not explain a denied read?
6. Describe the minimum evidence and tests needed before declaring the connectivity/security fix production-ready.

<a id="q-aws-glue-sr-006"></a>
## Q-AWS-GLUE-SR-006 — Deploy, Operate and Roll Back Glue with CloudFormation

**Answer:** [Read the detailed interviewer answer](../answers/02-senior-aws-glue-production-grilling-answers.md#q-aws-glue-sr-006)

**Difficulty:** Expert | **Type:** Infrastructure-as-code and release engineering

A team deploys Glue jobs, IAM roles, connections, security configurations, catalog resources, triggers and workflows through CloudFormation. A release changes the Glue runtime, script artifact, job arguments and target schema. One environment succeeds while another fails. A rollback must not corrupt bookmark state or overwrite production data.

Design a safe release and operational model. Focus on resources and behavior a data engineer must understand—not CloudFormation syntax trivia.

**Progressive follow-ups**
1. Which Glue job properties belong in the template (runtime, command/script location, worker settings, execution class, concurrency, timeout, retries, arguments, role, connection and security configuration)? Which values are environment parameters?
2. How do you package and promote immutable script/dependency artifacts? How do you pin and test GlueVersion, Python libraries and wheel compatibility?
3. What is the deployment order for IAM/KMS, network connection, catalog/schema, job and trigger? How do you prevent a trigger running against a half-deployed release?
4. How do you handle CloudFormation drift, replacement-sensitive names, shared resources, secrets and cross-stack references?
5. How do you roll back code/configuration while preserving or deliberately resetting bookmark state, run history and already-published target data?
6. Design concurrency control, retries, timeout, alerting, DLQ/quarantine, runbook and replay. What prevents overlapping runs publishing conflicting batches?

---

## Interviewer use

Use this as a structured evidence test, not six mandatory monologues. The paired answer guide contains expected reasoning, follow-up answers, probes, red flags and scoring guidance. Ask the candidate to stay with one real implementation long enough to expose contradictions, then use the other scenarios to test whether the reasoning generalizes.
