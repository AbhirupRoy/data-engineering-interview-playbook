# AWS / Cloud — Interview Questions

This file is retained as a migration archive/recovery source, not the preferred navigation entry point. AWS Glue questions are now maintained in [AWS Glue — Interview Questions](aws-glue-questions.md); S3/object-storage questions are in [Amazon S3 — Interview Questions](s3-questions.md). Remaining AWS technology material will be split into its own collections. Avoid adding new questions to this archive.

This is the consolidated candidate-facing question collection for AWS and cloud data-platform engineering. Detailed interviewer answers, follow-up answers, worked examples and scoring guidance are maintained separately in [AWS / Cloud — Interview Answers](../answers/aws-cloud-interview-answers.md).

Question IDs and original section wording are retained. The former source files remain as compatibility pointers.

---

<!-- Consolidated from 05-aws-cloud/questions/01-aws-glue-interview-questions.md; original section content retained. -->

# AWS Glue — Interview Questions

<a id="q-aws-glue-001"></a>
## Q-AWS-GLUE-001 — Choose Between Glue DynamicFrames and Spark DataFrames; Secure the Job
**Ask it directly:** “You have semi-structured S3 records with inconsistent field types and optional columns. You need to normalize them, join reference data, and publish a stable Parquet contract. Would you use DynamicFrames, DataFrames, or both? Walk me through the boundary you would choose, how you resolve ambiguous types, and how you prevent schema drift or security gaps from reaching production.”

**Difficulty:** Advanced | **Type:** Design, implementation, and operational reasoning

A Glue ETL job ingests semi-structured records from S3. Sources sometimes contain inconsistent types, optional fields, and schema drift. The job must normalize records, join reference data, write curated Parquet, and protect data throughout processing.

Explain when you would use a Glue DynamicFrame versus a Spark DataFrame, how you would handle ambiguous types and schema evolution, and how you would secure the job's data, logs, catalog metadata, and connections.

**Progressive follow-ups**
1. What capabilities does a DynamicFrame provide for semi-structured or inconsistent records, and what does a Spark DataFrame provide?
2. What does ResolveChoice do? When would you cast, project, relationalize, or convert to a DataFrame?
3. What can be lost or made harder when converting between the abstractions?
4. How would you define and validate a stable output schema rather than allowing source drift to silently change the contract?
5. How do Glue job bookmarks relate to incremental processing, and why are they not a substitute for sink idempotency?
6. How would you protect S3 input/output, temporary directories, Glue connections, and catalog resources with least privilege?
7. Distinguish encryption at rest, encryption in transit, and client-side encryption. Where do KMS policies and key grants matter?
8. What sensitive information can leak through logs, metrics, arguments, or exception messages?
9. How would you test schema drift, malformed records, retries, partial writes, and replay?
10. What evidence would you use to tune worker type/count, partitions, and shuffle behavior?

**Answer:** [Read the detailed answer](../answers/aws-cloud-interview-answers.md#q-aws-glue-001)

<a id="q-aws-glue-002"></a>
## Q-AWS-GLUE-002 — Design a Service-Agnostic PySpark Job That Can Move from Glue to EMR
**Ask it directly:** “We must run this PySpark workload on Glue now, but may move it later to EMR on EC2 or EMR Serverless without rewriting the business transformations. Design the code and deployment boundary. Show me what remains reusable, what is Glue-specific, and how you preserve incremental correctness when Glue bookmarks are no longer available.”

**Difficulty:** Expert | **Type:** Architecture, portability, migration, and implementation

You are asked to build a PySpark ETL application on AWS Glue today. The organization may later run the same workload on an Amazon EMR persistent cluster or EMR Serverless because of workload duration, dependency, cost, operational, or platform requirements.

Design the application so that its transformation logic is not tightly coupled to AWS Glue. Explain where you would use Spark DataFrames versus Glue DynamicFrames, how you would structure the code, and what would need to change when moving execution platforms.

Your design must address source and sink access, schema contracts, incremental processing, configuration, dependencies, Spark/runtime compatibility, logging/metrics, security, testing, and deployment.

**Progressive follow-ups**
1. Which operations belong in a reusable PySpark core, and which belong in a Glue/EMR-specific entry point or adapter?
2. Would you use DynamicFrames throughout the application, convert immediately to DataFrames, or use a hybrid? Explain the trade-offs and where DynamicFrames genuinely add value.
3. If the Glue job uses DynamicFrame reads with `transformation_ctx` and job bookmarks, what happens when the same application runs on EMR? How would you preserve incremental correctness?
4. How would you handle Glue Data Catalog access, S3 paths, JDBC/Snowflake connectors, temporary directories, and credentials without embedding Glue assumptions in transformation functions?
5. How would you package the application and dependencies so that Glue, EMR on EC2, and EMR Serverless can run compatible releases?
6. Which Spark/Python/Java/Scala/connector compatibility checks are required before moving from a Glue runtime to an EMR release?
7. How would you test the same transformation logic locally and in both managed runtimes? Which tests must run in the actual target service?
8. What would you change for deployment, resource configuration, logging, metrics, retries, orchestration, and operational recovery?
9. A candidate proposes replacing every DynamicFrame with a DataFrame and claims the job is now portable. What important Glue-specific dependencies may still remain?
10. Define a migration acceptance plan proving output equivalence, incremental correctness, performance, cost, and rollback readiness.

**Answer:** [Read the detailed answer](../answers/aws-cloud-interview-answers.md#q-aws-glue-002)

---

**Additional production scenario:** [Q-AWS-GLUE-003 — The Jobs That Suddenly Stopped Starting](05-glue-vpc-eni-cleanup-iam-cloudformation.md#q-aws-glue-003) is maintained as a separate discovery-led incident question with its own detailed answer.


---

<!-- Consolidated from 05-aws-cloud/questions/01-s3-object-storage-and-safe-publication.md; original section content retained. -->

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

**Answer:** [Read the detailed answer](../answers/aws-cloud-interview-answers.md#q-aws-s3-001)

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

**Answer:** [Read the detailed answer](../answers/aws-cloud-interview-answers.md#q-aws-s3-002)


<a id="q-aws-obj-001"></a>

## Q-AWS-OBJ-001 — Design Safe Dataset Publication Across Amazon S3 and Google Cloud Storage

**Difficulty:** Senior  
**Category:** Cloud object storage, concurrency, and data publication  
**Question type:** Comparative design + failure analysis

**Primary question**

A data ingestion framework must publish large, multi-file Parquet datasets to either Amazon S3 or Google Cloud Storage (GCS). Consumers must never treat an incomplete run as a committed dataset. Jobs can fail midway, retry, or run concurrently for the same logical batch.

Design a provider-aware publication protocol. Explain which guarantees are provided by each object store for an individual object, which guarantees do not extend across a collection of objects, and how you would make retries and concurrent publication safe.

Your answer should compare:
- Object visibility and read-after-write consistency.
- The meaning and limitations of rename/copy/delete.
- Conditional writes and generation/version preconditions.
- Staging prefixes, manifests, commit markers, and reader behavior.
- Retry handling, stale writers, cleanup, and reconciliation.

**Progressive follow-ups**

1. If GCS makes an individual object replacement atomic and strongly consistent, why is that not enough to publish a dataset containing hundreds of Parquet files?
2. How would you implement create-if-absent for a commit marker in S3 and GCS?
3. How would you protect a mutable latest pointer from a stale writer overwriting a newer publication?
4. Why should an S3 ETag not automatically be treated as a content checksum?
5. What happens if a job uploads all data files but crashes before publishing the manifest?
6. How should readers behave when a manifest exists but one referenced object is missing or has an unexpected generation/version?
7. How would your design change if two workers legitimately publish corrections for the same logical batch?
8. What would you test with injected failures and concurrent writers?

**Answer:** [Read the detailed answer](../answers/aws-cloud-interview-answers.md#q-aws-obj-001)


---

<!-- Consolidated from 05-aws-cloud/questions/02-emr-and-emr-serverless-engineering.md; original section content retained. -->

# EMR and EMR Serverless — Interview Questions

<a id="q-aws-emr-001"></a>

## Q-AWS-EMR-001 — Operate and Optimize a Large-Scale PySpark Workload on EMR

**Difficulty:** Senior  
**Category:** Managed Spark operations and cost  
**Question type:** Scenario + architecture + troubleshooting

**Primary question**

A daily PySpark pipeline processes several terabytes from S3, performs joins and aggregations, and publishes curated Parquet data. Runtime and cost have increased even though the business logic has barely changed. The team is considering moving from EMR on EC2 to EMR Serverless.

Explain how you would diagnose the existing workload, choose the execution model, size and configure resources, and improve cost without compromising the SLA or correctness.

**Progressive follow-ups**

1. Which workload characteristics would make you choose EMR on EC2, EMR Serverless, or another execution model?
2. What is the difference between cluster provisioning time, application startup time, Spark driver/executor startup, and actual task execution time?
3. How do executor cores, executor memory, memory overhead, parallelism, and input partition sizes interact?
4. When can dynamic allocation help, and what must be configured for executors to be safely removed?
5. How would you use Spot capacity? Which workloads and stages are more tolerant of interruption?
6. What would you inspect in the Spark UI, YARN/application logs, CloudWatch, and S3 metrics?
7. How would skew, small files, excessive shuffle, Python UDFs, and poor join strategies affect cost?
8. How do bootstrap actions, custom images, dependency packaging, IAM roles, network access, and secrets differ across deployment options?
9. How would you establish a cost-per-terabyte and cost-per-successful-batch baseline?
10. What would you do if a job succeeds on a larger cluster but fails intermittently on a smaller one?

**Answer:** [Read the detailed answer](../answers/aws-cloud-interview-answers.md#q-aws-emr-001)


---

<!-- Consolidated from 05-aws-cloud/questions/02-event-driven-data-ingestion-and-orchestration.md; original section content retained. -->

# AWS Event-Driven Data Ingestion and Orchestration — Interview Questions

<a id="q-aws-pipe-001"></a>

## Q-AWS-PIPE-001 — Design a Reliable Event-Driven Data Ingestion Pipeline on AWS

**Difficulty:** Senior  
**Category:** AWS data ingestion, messaging, and orchestration  
**Question type:** Architecture + failure analysis + service selection

**Primary question**

A business needs to ingest both database changes and files arriving in Amazon S3. Some sources produce a few thousand events per day; another produces a sustained high-volume event stream. Data must be validated, transformed using managed data-processing services, and published to a curated S3 data lake. The pipeline must tolerate duplicate notifications, retries, poison records, backlogs, and partial failures.

Design the pipeline using appropriate AWS services. Explain where you would use AWS DMS, Amazon Kinesis Data Streams, Amazon SQS, AWS Lambda, EventBridge, Step Functions, AWS Glue, or Amazon EMR—and where you would deliberately not use them.

**Progressive follow-ups**

1. When would you choose SQS, Kinesis Data Streams, or EventBridge? Explain queue semantics, ordered streams, replay/retention, fan-out, and throughput requirements.
2. How would you capture database CDC with AWS DMS? What is the role of the source log position/CDC sequence and how would consumers handle duplicates and out-of-order changes?
3. How would you process S3 object-created notifications safely when notifications can be duplicated or arrive out of order?
4. Which work belongs in Lambda, and which work belongs in Glue or EMR? Why is Lambda not a replacement for a distributed Spark job?
5. How would you use Step Functions to coordinate a multi-stage batch workflow without turning every data record into a workflow execution?
6. How would you handle retries, partial batch failures, poison messages, dead-letter queues, and replay?
7. How would you control concurrency and backpressure when the processing service is slower than the producer?
8. How would you make publication to S3 idempotent and prevent readers from seeing incomplete batches?
9. What would you monitor to distinguish source lag, queue backlog, transformation delay, and publication failure?
10. How would you test duplicate events, worker crashes, throttling, expired messages, and recovery from a prolonged backlog?

**Answer:** [Read the detailed answer](../answers/aws-cloud-interview-answers.md#q-aws-pipe-001)


---

<!-- Consolidated from 05-aws-cloud/questions/02-senior-aws-glue-production-grilling.md; original section content retained. -->

# Senior AWS Glue — Production Engineering Grilling (10–15 Years)

<a id="q-aws-glue-sr-001"></a>
## Q-AWS-GLUE-SR-001 — Reconstruct a Production Pipeline You Personally Owned

**Answer:** [Read the detailed interviewer answer](../answers/aws-cloud-interview-answers.md#q-aws-glue-sr-001)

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

**Answer:** [Read the detailed interviewer answer](../answers/aws-cloud-interview-answers.md#q-aws-glue-sr-002)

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

**Answer:** [Read the detailed interviewer answer](../answers/aws-cloud-interview-answers.md#q-aws-glue-sr-003)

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

**Answer:** [Read the detailed interviewer answer](../answers/aws-cloud-interview-answers.md#q-aws-glue-sr-004)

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

**Answer:** [Read the detailed interviewer answer](../answers/aws-cloud-interview-answers.md#q-aws-glue-sr-005)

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

**Answer:** [Read the detailed interviewer answer](../answers/aws-cloud-interview-answers.md#q-aws-glue-sr-006)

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


---

<!-- Consolidated from 05-aws-cloud/questions/03-aws-data-lake-catalog-and-query-engineering.md; original section content retained. -->

# AWS Data Lake Catalog and Query Engineering — Interview Questions

<a id="q-aws-lake-001"></a>

## Q-AWS-LAKE-001 — Design a Governed S3 Data Lake for Athena and Redshift Consumers

**Difficulty:** Senior  
**Category:** AWS analytics and data lake engineering  
**Question type:** Architecture + query optimization + access-control reasoning

**Primary question**

A data platform stores raw and curated Parquet datasets in Amazon S3. Analysts query the curated data through Amazon Athena, while a data warehouse team needs selected datasets through Amazon Redshift Spectrum. Multiple teams require different table and column access. Schema changes and new partitions arrive daily, and query cost has become unpredictable.

Design the catalog, table layout, access model, and query strategy. Explain the roles and boundaries of AWS Glue Data Catalog, Athena, Redshift Spectrum, Lake Formation, and S3.

**Progressive follow-ups**

1. What does the Glue Data Catalog store, and what does it not store? How does it relate to the S3 objects?
2. How do crawlers differ from explicit table/schema deployment? When can crawler inference create an unstable contract?
3. Explain partition pruning, projection, and file sizing in Athena. When is partition projection useful, and what operational trade-off does it introduce?
4. How do Parquet column pruning and predicate pushdown reduce scanned data? What can prevent them from being effective?
5. When would you choose Athena CTAS, UNLOAD, or a Spark/Glue transformation instead of repeatedly querying raw files?
6. How does Redshift Spectrum access external schemas and Glue Catalog metadata? What work remains inside Redshift versus the external scan layer?
7. What problem does Lake Formation solve beyond ordinary IAM and S3 bucket policies? How do data permissions interact with the underlying IAM role and S3 access?
8. How would you implement least-privilege table, column, and row access for different analyst groups?
9. What changes when the curated table is Iceberg rather than a plain external Parquet table? Which engines and table features must be validated for compatibility?
10. How would you diagnose a query that scans far more data than expected, returns duplicate rows, or sees stale/missing partitions?
11. How would you deploy catalog/schema changes safely across dev, test, and production without relying on an ad hoc crawler run?

**Answer:** [Read the detailed answer](../answers/aws-cloud-interview-answers.md#q-aws-lake-001)


---

<!-- Consolidated from 05-aws-cloud/questions/03-aws-glue-video-call-elimination-round.md; original section content retained. -->

# AWS Glue — Video-Call Elimination Round (10–15 Years)

**Purpose:** A 40-minute, interviewer-led remote elimination round focused only on AWS Glue engineering. PySpark execution internals are assessed separately in the [PySpark round](../../03-pyspark/questions/04-pyspark-video-call-elimination-round.md).

**Format:** Candidate explains aloud and may sketch a small state diagram or pseudocode in a shared editor. No access to a former employer's console, code or confidential data is required.

<a id="q-aws-glue-vc-001"></a>
## Q-AWS-GLUE-VC-001 — Prove You Personally Owned a Glue Pipeline

[Interviewer answer](#answer-q-aws-glue-vc-001)

**Time: 7 minutes**

Pick one production Glue job you personally implemented or materially changed. In three minutes, reconstruct its path from source arrival to downstream consumption. Include job type and Glue runtime, trigger/orchestrator, script and dependencies, Catalog/connection use, target, freshness expectation, representative workload and one failure you handled.

**Grilling probes**
1. Which exact code, configuration, test or design decision was yours rather than the platform team's?
2. Give representative input size, object/record count, worker configuration, duration, retries and output size. Which numbers are measured?
3. What was the last defect or incident? What did you inspect first, what changed your hypothesis, and how did you prove the fix?

<a id="q-aws-glue-vc-002"></a>
## Q-AWS-GLUE-VC-002 — Bookmarks Enabled, Yet Rows Are Missing

[Interviewer answer](#answer-q-aws-glue-vc-002)

**Time: 9 minutes**

A scheduled Glue job reads S3 with job bookmarks and writes curated data. Yesterday it succeeded; today the source team reports missing records. The job is green and bookmarks are enabled. Explain your first five checks in order.

**Failure injection:** The source prefix changed in the script but the same transformation context was retained. Some producer objects are also overwritten using the same keys.

**Grilling probes**
1. Explain job.init, transformation_ctx and job.commit. What does bookmark state cover, and what is not an atomic transaction?
2. What changes for JDBC? Can bookmarks detect updates and deletes to rows already read?
3. Would you reset the bookmark immediately? Describe safe backfill, deduplication and reconciliation.

<a id="q-aws-glue-vc-003"></a>
## Q-AWS-GLUE-VC-003 — Crawler Changed the Schema and Broke Consumers

[Interviewer answer](#answer-q-aws-glue-vc-003)

**Time: 7 minutes**

A nightly crawler updates a Catalog table. The source adds a nullable field, changes an identifier's physical type and sometimes sends malformed values. Downstream jobs now fail intermittently or infer different schemas. Explain what you would change.

**Grilling probes**
1. When is DynamicFrame useful, when would you convert to DataFrame, and what does neither API solve automatically?
2. When should a crawler discover metadata, and when should a curated schema be explicitly owned and versioned?
3. How do you roll out a breaking schema change without old and new jobs racing or consumers seeing an incompatible contract?

<a id="q-aws-glue-vc-004"></a>
## Q-AWS-GLUE-VC-004 — Glue Job Is Green, Dataset Is Wrong

[Interviewer answer](#answer-q-aws-glue-vc-004)

**Time: 8 minutes**

A Glue job succeeds, but only part of the expected batch is in the curated dataset. A downstream Snowflake load starts anyway. The pipeline uses Glue Workflows/triggers and a Data Quality ruleset. Explain how you prevent this and recover the incident.

**Failure injection:** The job writes several output objects and fails before publishing a batch-ready signal. A retry starts while the first run's notification is still retrying.

**Grilling probes**
1. Distinguish job execution success, data-quality acceptance and dataset publication.
2. Which checks fit DQDL/rulesets, and which require domain-specific validation or reconciliation?
3. How do you prevent overlapping runs or duplicate notifications from publishing the same logical batch twice?

<a id="q-aws-glue-vc-005"></a>
## Q-AWS-GLUE-VC-005 — Private JDBC Connection Fails After Deployment

[Interviewer answer](#answer-q-aws-glue-vc-005)

**Time: 9 minutes**

A Glue job in private subnets can no longer connect to a JDBC source. The same release works in development but fails in production. A teammate proposes AdministratorAccess and a manual console edit. Explain your diagnostic sequence and safe fix.

**Grilling probes**
1. How do you distinguish DNS, routing/security groups, subnet IP exhaustion, TLS, authentication and authorization failures?
2. Which principal needs permission to retrieve a secret and use its KMS key? What does a Glue Connection configure, and what does it not grant?
3. What belongs in CloudFormation? How do you promote immutable code/configuration and roll back without assuming bookmark state or target data rolls back?

---

## Interviewer instructions
- Use the same five prompts and time boxes for every candidate.
- Ask for symptom → hypothesis → evidence → action → validation → prevention.
- Reveal the failure injection only after the candidate commits to an initial design.
- If the answer becomes generic, ask: “What did you inspect first, and what observation changed your decision?”
- A candidate may sketch state transitions or pseudocode. Do not grade drawing or typing speed.
- Do not request proprietary screenshots, production access, source code or customer data.
- Keep Spark execution internals out of this round; assess them separately in the PySpark round.



---

---

<!-- Consolidated from 05-aws-cloud/questions/03-step-functions-lambda-etl-orchestration.md; original section content retained. -->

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

**Answer:** [Read the detailed interviewer answer, implementation patterns, failure scenarios and scoring rubric](../answers/aws-cloud-interview-answers.md#q-aws-pipe-002)


---

<!-- Consolidated from 05-aws-cloud/questions/04-aws-glue-job-types-runtime-cloudformation-cicd.md; candidate-facing prompts retained. -->

# AWS Glue — Job Types, Runtime, CloudFormation and CI/CD Interview Questions

**Audience:** 10–15 years of data engineering experience  
**Version checked:** 8 December 2026. Re-check AWS documentation before production use.

<a id="q-glue-cicd-001"></a>
### Q-GLUE-CICD-001 — Draw the pipeline you personally built

**Prompt:** You say you implemented CI/CD for 40 Glue jobs. Draw the exact flow from developer commit to production run. Name each stage, artifact and approval boundary.

**Follow-ups**
1. What triggers the pipeline? How do branch, tag, commit SHA and release version relate?
2. Which stages run tests, dependency checks, CloudFormation validation, deployment and data-quality checks?
3. How do you prove production runs the exact artifact tested in lower environments?

**Answer:** [Interviewer answer and scoring](../answers/aws-cloud-interview-answers.md#q-glue-cicd-001)

---

<a id="q-glue-cicd-002"></a>
### Q-GLUE-CICD-002 — CloudFormation updated the job, but the script did not change

**Prompt:** Deployment succeeds and the Glue job definition shows new configuration, but the run still executes old Python logic. Diagnose it.

**Follow-ups**
1. Does CloudFormation upload the file referenced by Command.ScriptLocation?
2. How do you prevent stale S3 artifacts or wrong environment prefixes?
3. How do you prove which script/dependencies a run used?

**Answer:** [Interviewer answer and scoring](../answers/aws-cloud-interview-answers.md#q-glue-cicd-002)

---

<a id="q-glue-cicd-003"></a>
### Q-GLUE-CICD-003 — Dependencies work locally but fail in Glue 6.1

**Prompt:** A package worked on a developer laptop and Glue 5.0. After moving to Glue 6.1, import errors or native-library failures occur. Explain investigation and prevention.

**Follow-ups**
1. What changed between Glue 5.0/5.1 and 6.1 in Python, Spark, Scala, Java and architecture?
2. How do you package/promote wheels, zip files and JARs? What does a platform-specific wheel tag mean?
3. Would you install latest packages from PyPI at every job start?

**Answer:** [Interviewer answer and scoring](../answers/aws-cloud-interview-answers.md#q-glue-cicd-003)

---

<a id="q-glue-cicd-004"></a>
### Q-GLUE-CICD-004 — Change set wants to replace a resource or broaden IAM

**Prompt:** A routine release unexpectedly proposes resource replacement or broad IAM policy changes. Deadline is near. What do you do?

**Follow-ups**
1. How do you inspect and validate the change set?
2. How do you separate Glue execution role from CI deployment role?
3. How do you handle secrets, KMS, S3 and cross-account access without AdministratorAccess?

**Answer:** [Interviewer answer and scoring](../answers/aws-cloud-interview-answers.md#q-glue-cicd-004)

---

<a id="q-glue-cicd-005"></a>
### Q-GLUE-CICD-005 — Stack rollback completed, but data is duplicated

**Prompt:** A Glue job writes part of a batch, advances its bookmark, then a downstream step fails. CloudFormation rolls back. The next run duplicates or misses data. Explain why and design recovery.

**Follow-ups**
1. Which state is managed by CloudFormation and which is outside its transaction boundary?
2. How do you identify incomplete batch and bookmark/checkpoint position?
3. How do you replay without double-publishing to S3 or Snowflake?

**Answer:** [Interviewer answer and scoring](../answers/aws-cloud-interview-answers.md#q-glue-cicd-005)

---

<a id="q-glue-cicd-006"></a>
### Q-GLUE-CICD-006 — What did you test before promoting a Glue runtime?

**Prompt:** Your team upgrades 25 production jobs. What evidence is required before production?

**Follow-ups**
1. What is the test matrix across Glue/Python/Spark, connector, format, worker architecture and dependencies?
2. How do you test correctness/performance with representative data?
3. What if unit tests pass but production-scale skew, permissions or VPC connectivity fail?

**Answer:** [Interviewer answer and scoring](../answers/aws-cloud-interview-answers.md#q-glue-cicd-006)

---

<a id="q-glue-cicd-007"></a>
### Q-GLUE-CICD-007 — Environment configuration and drift

**Prompt:** DEV and PROD have different buckets, roles, connections, secrets and worker counts. A developer changed production manually in the console. How do you restore control safely?

**Follow-ups**
1. What belongs in parameters, mappings, dynamic references or separate stacks?
2. How do you detect drift and decide whether to import, revert or codify?
3. How do you ensure the same application artifact is promoted?

**Answer:** [Interviewer answer and scoring](../answers/aws-cloud-interview-answers.md#q-glue-cicd-007)
---

<!-- Consolidated from 05-aws-cloud/questions/05-glue-vpc-eni-cleanup-iam-cloudformation.md; original section content retained. -->

# AWS Glue Production Incident: Job Startup Failures and Resource Lifecycle

<a id="q-aws-glue-003"></a>
## Q-AWS-GLUE-003 — The Jobs That Suddenly Stopped Starting

**Difficulty:** Expert | **Type:** Open-ended production troubleshooting, IAM, CloudFormation, resource lifecycle

### Candidate scenario

Your team deploys short-lived AWS Glue Spark ETL jobs through CloudFormation. The jobs access a private JDBC data source. To support parallel testing, the deployment pipeline creates and deletes CloudFormation stacks rapidly. The template does not explicitly set `AWS::Glue::Job.Name`.

After several rounds of deployment and teardown, a new set of jobs that had previously run successfully starts failing during startup with infrastructure/resource-allocation errors. The failures are intermittent at first, then become frequent. Retrying the same job does not reliably help. The application code has not changed.

The platform team reports that the previous stacks were deleted and that the new jobs have different generated physical names. Someone proposes this explanation:

> "The IAM role was associated with the old job name. When CloudFormation created the next job with a different generated name, the role did not recognize it. The old job could not be deleted, so something from the old deployment is blocking the new one."

You are the senior engineer called into the incident. **You are not initially told which AWS resource is exhausted, which API call failed, or whether the team's IAM explanation is correct.** Start by asking for the evidence you need. Think aloud and explain how you would isolate the failing layer before changing the template or permissions.

### Your task

Explain your investigation from first principles. Do not jump straight to IAM or assume that the generated name is causal. State the first evidence you would request, the hypotheses you would test, and how you would prove the root cause.

Address these areas:

1. Draw the lifecycle: CloudFormation creates the job definition; Glue starts a run; Glue creates ENIs; the run terminates; ENIs are cleaned up; CloudFormation later deletes the job definition. Identify the principal responsible for each operation.
2. Does omitting `AWS::Glue::Job.Name` itself prevent ENI deletion? Explain the difference between a generated Glue physical name, `glue:DeleteJob`, and `ec2:DeleteNetworkInterface`.
3. Which permissions belong to the CloudFormation deployment/execution role, and which belong to the Glue job execution role?
4. What happens if a job execution role can create and describe ENIs but cannot delete them?
5. How would you distinguish an IAM authorization failure from normal asynchronous ENI cleanup delay?
6. What CloudTrail events, CloudFormation stack events, Glue job-run details, IAM policies, and EC2 ENI attributes would you inspect?
7. How would rapid stack deletion/recreation, active runs, role replacement, and concurrent jobs make the incident worse?
8. Would you use a fixed job name, generated name, or bounded wildcard policy? Defend your choice.
9. Design a safe recovery and redeployment process. Would you manually delete the ENIs?
10. What monitoring and deployment guardrails would prevent recurrence?

### Optional diagnostic artifacts — reveal after the candidate's initial hypothesis

Do not show these artifacts in the opening minute. First ask the candidate what evidence they need. Then provide the following simplified CloudFormation template and deployment-role policy as an investigation artifact. Ask the candidate to review them without telling them what is wrong. The template is intentionally incomplete and is not production-ready.

```yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: Deliberately flawed Glue VPC job example

Parameters:
  GlueConnectionName:
    Type: String
  ScriptLocation:
    Type: String

Resources:
  GlueExecutionRole:
    Type: AWS::IAM::Role
    Properties:
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal:
              Service: glue.amazonaws.com
            Action: sts:AssumeRole
      Policies:
        - PolicyName: IncompleteGlueVpcPermissions
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Effect: Allow
                Action:
                  - ec2:CreateNetworkInterface
                  - ec2:DescribeNetworkInterfaces
                  - ec2:DescribeSubnets
                  - ec2:DescribeSecurityGroups
                Resource: '*'
              - Effect: Allow
                Action:
                  - s3:GetObject
                  - s3:PutObject
                Resource: arn:aws:s3:::example-data-bucket/*

  GlueJob:
    Type: AWS::Glue::Job
    Properties:
      # No explicit Name property is configured.
      Role: !GetAtt GlueExecutionRole.Arn
      GlueVersion: '6.1'
      WorkerType: G.1X
      NumberOfWorkers: 2
      Command:
        Name: glueetl
        ScriptLocation: !Ref ScriptLocation
        PythonVersion: '3'
      Connections:
        Connections:
          - !Ref GlueConnectionName
```

Example of the **separate, flawed deployment-role policy** (not an inline policy for the Glue execution role):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["glue:GetJob", "glue:DeleteJob"],
      "Resource": "arn:aws:glue:REGION:ACCOUNT_ID:job/orders-etl-prod"
    }
  ]
}
```

### Interviewer instruction

Begin with only the scenario. Do not say subnet, IP exhaustion, ENI, network interface, `DeleteNetworkInterface`, or the expected IAM permission. Do not display the templates until the candidate has explained their initial investigation plan. If they focus on generated job names, ask: Which exact AWS API call do you believe is failing, and which principal makes it? If they mention networking, ask them to quantify capacity and explain the cleanup lifecycle. The aim is to see whether they independently discover the network-resource exhaustion path and distinguish it from job-definition deletion.

**Answer:** [Detailed diagnosis, corrected CloudFormation template, IAM policy separation, recovery, follow-ups and scoring rubric](../answers/aws-cloud-interview-answers.md#q-aws-glue-003)

