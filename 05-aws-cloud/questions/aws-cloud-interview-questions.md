# AWS / Cloud — Interview Questions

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

<!-- Consolidated from 05-aws-cloud/questions/04-aws-glue-job-types-runtime-cloudformation-cicd.md; original section content retained. -->

# AWS Glue Job Types, Runtime Versions, CloudFormation and CI/CD — Senior Engineer Deep Dive

**Audience:** 10–15 years of data engineering experience  
**Version checked:** 8 December 2026. Re-check AWS documentation before production use.

## 1. Job-type vocabulary

AWS documents three top-level Glue job types:

1. **Spark** — batch ETL (command glueetl) or streaming ETL (gluestreaming).
2. **Python Shell** — single-node Python (pythonshell), not a Spark cluster.
3. **Ray** — distributed Python/Ray (glueray), subject to the availability restriction below.

Calling these “four job types” is understandable when Spark batch and streaming are listed separately for comparison. Technically, batch and streaming share the Spark engine and many job properties.

| Mode | Command.Name | Engine | Typical use |
|---|---|---|---|
| Spark ETL batch | glueetl | Apache Spark; PySpark or Scala | Distributed joins, aggregations and batch ETL |
| Spark streaming | gluestreaming | Spark Structured Streaming | Continuous/micro-batch event processing |
| Python Shell | pythonshell | Plain Python, single managed environment | API calls, lightweight orchestration and metadata tasks |
| Ray | glueray | Distributed Ray tasks/actors | Existing Ray workloads in eligible accounts |

**Interview trap:** Distinguish job type, command, Glue runtime version, engine version, worker type and job arguments. They are different configuration dimensions.

## 2. Latest documented runtime / availability matrix

| Mode | Current documented runtime position | Important qualification |
|---|---|---|
| Spark ETL batch | Glue 6.1 — Spark 4.1.3, Python 3.14, Scala 2.13.17, Java 17 | Glue version selects Spark/Python runtime. Test connectors, JARs, wheels and SQL behavior before upgrading. |
| Spark streaming | Glue 6.1 — same Spark/Python/Scala/Java base | Streaming is a Spark command, not a separate Spark release. Real-time mode has additional restrictions. |
| Python Shell | Python 3.9 | GlueVersion does not select or upgrade the Python Shell interpreter. Set Command.PythonVersion to 3.9. |
| Ray | Ray2.4 — Ray 2.4.0 / Python 3.9 | GlueVersion must be 4.0+, but Command.Runtime selects the Ray runtime. Glue for Ray closed to new customers on 30-Apr-2026; existing eligible customers can continue. |

**Do not repeat “Glue 6.0 is latest”.** Glue 6.1 is the latest Spark Glue version in the AWS migration documentation checked for this playbook. Python Shell remains Python 3.9. Ray2.4 remains the documented Ray runtime, but Glue for Ray is closed to new customers.

### Glue 6.1 upgrade checks

- Python 3.13 → 3.14: validate third-party package support, wheels and native extensions.
- Spark 4.1.1 → 4.1.3: test SQL/DataFrame behavior and connector compatibility, not just whether the script starts.
- Java remains major version 17; Scala remains 2.13.17.
- Rebuild custom JARs/JNI/native dependencies if they rely on Spark internals or architecture-specific binaries.
- Glue 6.1 defaults new Spark jobs without an explicit worker type to Graviton/arm64. Validate native libraries and wheel architecture.
- Test correctness, performance, permissions, network connectivity and replay before promotion.

## 3. Worker types, DPU defaults, driver/executor sizing and limits

This is a frequent senior-interview trap: **DPU, worker, executor, core and task are not interchangeable units.** A DPU describes a Glue capacity unit; a worker is a provisioned node; a Spark executor is a JVM process; an executor core is a concurrent task slot (approximately one task per core); a task processes one partition in a stage.

### 3.1 Spark worker types

A standard DPU represents 4 vCPUs and 16 GB memory. An R worker uses memory-optimized DPUs (M-DPUs): 4 vCPUs and 32 GB per M-DPU. Disk figures below are approximate provisioned / free local disk from AWS documentation; they are not durable storage.

| Worker type | DPU per worker | vCPU per worker | Memory per worker | Local disk (approx.) | Typical fit / availability |
|---|---:|---:|---:|---:|---|
| G.025X | 0.25 DPU | 2 | 4 GB | 84 / 34 GB free | Low-volume Spark Streaming only; Glue 3.0+ |
| G.1X | 1 DPU | 4 | 16 GB | 94 / 44 GB free | General-purpose Spark batch; common starting point |
| G.2X | 2 DPUs | 8 | 32 GB | 138 / 78 GB free | More CPU/memory per executor |
| G.4X | 4 DPUs | 16 | 64 GB | 256 / 230 GB free | Large joins, aggregations and heavier transformations; Glue 3.0+ in supported Regions |
| G.8X | 8 DPUs | 32 | 128 GB | 512 / 485 GB free | Large, demanding Spark workloads; Glue 3.0+ in supported Regions |
| G.12X | 12 DPUs | 48 | 192 GB | 768 / 741 GB free | Very large batch workloads; Glue 4.0+ in supported Regions |
| G.16X | 16 DPUs | 64 | 256 GB | 1,024 / 996 GB free | Largest general-purpose batch worker; Glue 4.0+ in supported Regions |
| R.1X | 1 M-DPU | 4 | 32 GB | 94 / 44 GB free | Memory-heavy batch workloads; Glue 4.0+ in supported Regions |
| R.2X | 2 M-DPUs | 8 | 64 GB | 138 / 78 GB free | Memory-heavy joins, aggregations and caching |
| R.4X | 4 M-DPUs | 16 | 128 GB | 256 / 230 GB free | Large memory-heavy workloads |
| R.8X | 8 M-DPUs | 32 | 256 GB | 512 / 485 GB free | Very large memory-heavy workloads |

AWS documents one Spark executor per G/R worker for these worker types. G.025X is a special low-volume streaming option; do not assume it is available for batch jobs. R workers trade a higher memory-to-vCPU ratio for memory-intensive workloads; they are not a generic cure for skew or inefficient joins. G.12X/G.16X and R workers can have higher startup latency.

**Graviton:** On Glue 6.0+, supported G/R worker types can use the `.GRAVITON` suffix (arm64), with the same advertised DPU/vCPU/memory shape. Streaming on Graviton supports only G.1X.GRAVITON and G.2X.GRAVITON in the documented matrix. Without the suffix, the corresponding worker type is x86. Validate Python wheel ABI, native libraries, JNI and connector binaries for arm64. Regional/account availability must be checked.

### 3.2 Which capacity setting applies to each job type?

| Job command | Capacity setting | Documented baseline/default | What it means |
|---|---|---|---|
| `glueetl` Spark batch | `WorkerType` + `NumberOfWorkers` | No universal DPU default should be assumed; set both explicitly. Console/usage-profile defaults can differ. | Total configured worker capacity is derived from worker size × worker count. |
| `gluestreaming` Spark streaming | `WorkerType` + `NumberOfWorkers` | Same worker model; G.025X is available for low-volume streaming. | Capacity is long-lived; size for sustained state, throughput and micro-batch latency, not just batch input size. |
| `pythonshell` | `MaxCapacity` | 0.0625 DPU by default; supported values are 0.0625 or 1 DPU. | Single managed Python environment; no Spark driver/executor fleet. |
| `glueray` | `WorkerType: Z.2X` + `NumberOfWorkers` | No Spark DPU default; specify worker count and, if needed, `--min-workers`. | Each Z.2X is 2 M-DPUs, 8 vCPUs, 64 GB and up to 8 Ray workers. Ray is not Spark. |

**Legacy capacity model:** For Glue 1.0 and earlier, Spark jobs used the `Standard` worker / `MaxCapacity` model. The API documents 2–100 DPUs for Spark ETL/streaming in that legacy model, with a 10-DPU default. Do not apply that legacy default to a modern Glue 2.0+ job configured with `WorkerType` and `NumberOfWorkers`. For modern Spark jobs, omit `MaxCapacity`; do not combine it with `WorkerType`/`NumberOfWorkers`.

**Defaults are not the same as limits.** AWS Glue usage profiles can set an administrator-defined default, minimum, maximum and allowed worker types. Those profile values are policy controls for users assigned to the profile, not universal service defaults. For reproducible IaC, explicitly specify `WorkerType` and `NumberOfWorkers` for Spark, `MaxCapacity` for Python Shell, and `Z.2X` plus `NumberOfWorkers` for eligible Ray jobs.

### 3.3 Spark driver and executor calculation

For Glue 3.0+ Spark jobs, AWS Prescriptive Guidance describes one worker as reserved for the Spark driver. The remaining workers host Spark executors. Each G/R worker provides one executor; the executor's advertised core capacity follows the worker vCPU count.

For a fixed-size Spark job, use this as the planning calculation:

```text
driver_workers          = 1
executor_workers        = NumberOfWorkers - 1
executors_per_worker    = 1
executor_count          = NumberOfWorkers - 1
executor_cores          = vCPUs_per_worker
total_executor_cores    = (NumberOfWorkers - 1) * vCPUs_per_worker
approx_task_slots       = total_executor_cores
configured_DPU          = NumberOfWorkers * DPU_per_worker
configured_M_DPU        = NumberOfWorkers * M_DPU_per_worker   # R workers
```

The driver is not an executor and does not contribute executor task slots. The driver worker still consumes a worker allocation and contributes to configured capacity. The calculation is a sizing model, not a guarantee that every slot is busy: actual executor allocation, Spark settings, dynamic/managed scaling, task count, skew and available partitions determine observed parallelism. A stage with 10 tasks cannot use 100 available task slots.

**Worked examples (fixed worker count, no scaling):**

| Configuration | Configured worker capacity | Driver | Executors | Cores per executor | Approx. concurrent executor task slots |
|---|---:|---:|---:|---:|---:|
| G.1X × 10 workers | 10 DPU; 40 vCPU; 160 GB nominal worker memory | 1 × G.1X | 9 | 4 | 36 |
| G.2X × 10 workers | 20 DPUs; 80 vCPU; 320 GB nominal worker memory | 1 × G.2X | 9 | 8 | 72 |
| G.4X × 10 workers | 40 DPUs; 160 vCPU; 640 GB nominal worker memory | 1 × G.4X | 9 | 16 | 144 |
| R.2X × 10 workers | 20 M-DPUs; 80 vCPU; 640 GB nominal worker memory | 1 × R.2X | 9 | 8 | 72 |
| G.025X × 10 workers (streaming only) | 2.5 DPU; 20 vCPU; 40 GB nominal worker memory | 1 × G.025X | 9 | 2 | 18 (planning estimate; verify actual runtime) |

Memory in this table is the worker's advertised physical memory, **not** the Spark executor heap size. Spark reserves memory for the OS, JVM overhead, off-heap/native use, Python workers and Glue runtime components. Do not tell an interviewer that a G.1X executor has a 16-GB Spark heap. Obtain actual executor/driver memory from Spark UI, Spark configuration and runtime metrics.

**Example calculation — G.1X, 10 workers:**

- Total configured capacity = 10 workers × 1 DPU = 10 DPU.
- One worker is assigned to the driver.
- Executor workers = 10 − 1 = 9.
- One executor per worker gives 9 executors.
- Each G.1X executor has 4 vCPUs, so approximate task slots = 9 × 4 = 36.
- A sensible initial partition target for a well-balanced stage might be a multiple of 36 (for example 72–144 tasks to allow more than one wave), but partition sizing must consider bytes per partition, skew, task duration and shuffle cost. It is not a fixed AWS rule.

**Managed scaling / auto scaling changes the arithmetic during a run.** With managed scaling profile `balanced`, AWS says the run starts with one executor, keeps at least one executor, and can grow up to `NumberOfWorkers - 1` because one worker hosts the driver. Therefore, the table above is the configured maximum shape, not necessarily the resources used from minute one. Inspect actual executor counts and worker allocation over time in Spark UI/CloudWatch. Do not multiply the maximum worker count by cores and claim all those slots were present throughout the run.

### 3.4 Minimums, maximums and how to choose assignments

- The Glue usage-profile parameter for Number of workers has a minimum allowed value of 1; an administrator can configure a lower/higher policy maximum and a default. The profile maximum is not the same thing as the account's Glue service quota.
- For a useful distributed Spark cluster, plan for at least **2 workers**: one driver worker plus at least one executor worker. A value of 1 is not a useful parallel Spark fleet and leaves no executor worker under the driver-reservation model.
- There is no single safe maximum worker count to memorize for every account, Region, Glue version and worker type. The effective maximum is constrained by the job/API validation, supported worker/Glue/Region combinations, usage profile, account-level concurrent DPU quota, VPC subnet IP availability and service capacity. Request quota increases where supported; do not treat an old whitepaper's example limits as universal hard limits.
- AWS guidance has historically used examples such as 299 G.1X workers or 149 G.2X workers for sizing illustrations. Those are not a substitute for checking the current account/Region quotas and API validation, and they should not be generalized to G.4X/G.8X/G.12X/G.16X or R workers.
- For Python Shell, the documented capacity choices are exactly 0.0625 or 1 DPU; it has no worker-count or executor calculation.
- For Ray, each Z.2X worker has 8 Ray workers (one per vCPU); `NumberOfWorkers` is the available worker-node count and `--min-workers` sets a minimum. Ray's autoscaler and M-DPU quota govern its usable capacity; do not apply Spark's driver-plus-executors formula to Ray.
- For Spark Streaming, G.025X is available for low-volume jobs, while other worker types follow the Spark worker model. Choose capacity from sustained input rate, state-store size, micro-batch duration, checkpoint/storage throughput and backlog recovery requirements.

**Sizing method expected from a senior engineer:**

1. Start from measured input volume and format/splittability, not just compressed S3 size.
2. Inspect the actual number of input partitions and stage tasks; one large unsplittable gzip object can leave most executors idle.
3. Estimate parallel slots from the worker shape, then provide enough partitions for multiple task waves without creating tiny-task overhead.
4. Measure peak executor memory, shuffle spill, GC, skew, disk pressure, source/target throughput and driver memory separately.
5. Increase worker count when there is enough parallel work; increase worker size when per-executor CPU/memory/disk requirements justify it. Consider R workers only when evidence points to memory pressure.
6. Run controlled tests at two or more configurations and compare elapsed time, failure rate and cost per successfully processed unit. Do not assume doubling workers halves runtime.

**Interview calculation prompt:** “A Glue 5/6 Spark batch job is configured as G.2X with 12 workers. Calculate configured DPUs, driver workers, executor count, cores per executor and theoretical concurrent task slots. Then explain why the Spark UI may show fewer active tasks.”

**Expected calculation:** 12 × 2 = 24 DPUs; 1 driver worker; 11 executor workers; 11 executors; 8 cores per executor; 88 theoretical task slots. Fewer active tasks can result from fewer input/shuffle partitions, skew, stage dependencies, source throttling, insufficient parallelism, idle time between micro-batches, or executor scaling not yet reaching the configured maximum.

**Do not accept these shortcuts:**
- “10 workers means 10 executors.” Under the Glue 3.0+ driver-reservation planning model, 10 workers means 1 driver worker + up to 9 executor workers.
- “10 G.2X workers means 10 DPUs.” It means 20 DPUs.
- “R.2X is 2 DPUs with 32 GB.” It is 2 M-DPUs, 8 vCPUs and 64 GB.
- “A DPU is an executor.” DPU is a capacity accounting unit.
- “More workers always improve performance.” Not if the workload has too few partitions, skew, a serial bottleneck or source/target limits.
- “The maximum is always 299.” Maximum usable workers are constrained by the current API, account, Region, quotas, profile and network capacity.

## 4. CloudFormation reference — four modes and engine-specific parameters

This is an **educational parameter catalogue**, not a deploy-ready production stack. It assumes the role, bucket, prefixes and artifacts already exist. The Ray resource is only for accounts eligible before the new-customer closure; omit it for new accounts.

CloudFormation creates/updates Glue job definitions. It does **not** upload scripts, wheels, JARs or virtual environments. CI must publish those artifacts before the stack references the release prefix.

~~~yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: AWS Glue job-mode parameter catalogue; not a complete production stack

Parameters:
  GlueServiceRoleArn:
    Type: String
  ScriptsBucketName:
    Type: String
  ArtifactRelease:
    Type: String
    Description: Immutable release ID such as a Git commit SHA

Resources:
  # 1. SPARK BATCH — Glue 6.1 / Spark 4.1.3 / Python 3.14
  SparkBatchJob:
    Type: AWS::Glue::Job
    Properties:
      Name: !Join ['', ['de-', !Ref ArtifactRelease, '-spark-batch']]
      Role: !Ref GlueServiceRoleArn
      GlueVersion: '6.1'
      WorkerType: G.1X
      NumberOfWorkers: 4
      ExecutionClass: STANDARD
      Timeout: 60
      MaxRetries: 1
      ExecutionProperty:
        MaxConcurrentRuns: 1
      Command:
        Name: glueetl
        PythonVersion: '3'
        ScriptLocation: !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/scripts/spark_batch.py']]
      DefaultArguments:
        # PyPI packages: pin exact versions in production
        '--additional-python-modules': 'pydantic==2.9.2,requests==2.32.3'
        '--python-modules-installer-option': '--no-cache-dir'
        # Individual Python distributions / source files
        '--extra-py-files': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/libs/etl_utils.zip']]
        # JVM dependencies and driver/executor classpath
        '--extra-jars': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/jars/custom-jdbc-driver.jar']]
        # Driver-side configuration/data files
        '--extra-files': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/config/job-config.json']]
        # Service-generated virtual environment, Glue 6.0+
        '--python-virtual-env-storage-prefix': !Join ['', ['s3://', !Ref ScriptsBucketName, '/venv-cache/spark-batch/']]
        '--datalake-formats': 'iceberg'
        '--conf': 'spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions'
        '--job-bookmark-option': 'job-bookmark-enable'
        '--TempDir': !Join ['', ['s3://', !Ref ScriptsBucketName, '/temp/spark-batch/']]
        '--enable-metrics': ''
        '--enable-continuous-cloudwatch-log': 'true'
        '--enable-spark-ui': 'true'
        '--spark-event-logs-path': !Join ['', ['s3://', !Ref ScriptsBucketName, '/spark-ui-events/']]
        '--enable-observability-metrics': 'true'
        '--enable-auto-scaling': 'true'
        # Custom script args; parse with getResolvedOptions
        '--ENV': 'production'
        '--TARGET_DB': 'analytics_gold'

  # 2. SPARK STREAMING — normal micro-batch example.
  # The script reads CHECKPOINT_URI and applies it in writeStream.option().
  SparkStreamingJob:
    Type: AWS::Glue::Job
    Properties:
      Name: !Join ['', ['de-', !Ref ArtifactRelease, '-spark-streaming']]
      Role: !Ref GlueServiceRoleArn
      GlueVersion: '6.1'
      WorkerType: G.1X
      NumberOfWorkers: 4
      Timeout: 120
      MaxRetries: 0
      ExecutionProperty:
        MaxConcurrentRuns: 1
      Command:
        Name: gluestreaming
        PythonVersion: '3'
        ScriptLocation: !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/scripts/spark_streaming.py']]
      DefaultArguments:
        '--additional-python-modules': 'fastavro==1.9.7'
        '--extra-py-files': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/libs/stream_parsers.zip']]
        '--extra-jars': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/jars/source-connector.jar']]
        '--python-virtual-env-storage-prefix': !Join ['', ['s3://', !Ref ScriptsBucketName, '/venv-cache/spark-streaming/']]
        '--datalake-formats': 'iceberg'
        '--TempDir': !Join ['', ['s3://', !Ref ScriptsBucketName, '/temp/spark-streaming/']]
        '--enable-metrics': ''
        '--enable-continuous-cloudwatch-log': 'true'
        '--enable-spark-ui': 'true'
        '--spark-event-logs-path': !Join ['', ['s3://', !Ref ScriptsBucketName, '/spark-ui-events/']]
        '--enable-auto-scaling': 'true'
        # Controls scaling decisions during micro-batches when auto scaling is enabled.
        '--auto-scale-within-microbatch': 'true'
        '--KAFKA_TOPIC': 'clickstream-events'
        '--CHECKPOINT_URI': !Join ['', ['s3://', !Ref ScriptsBucketName, '/checkpoints/', !Ref ArtifactRelease, '/clickstream/']]

  # 3. PYTHON SHELL — Python 3.9; GlueVersion does not select this interpreter
  PythonShellJob:
    Type: AWS::Glue::Job
    Properties:
      Name: !Join ['', ['de-', !Ref ArtifactRelease, '-python-shell']]
      Role: !Ref GlueServiceRoleArn
      MaxCapacity: 0.0625
      Timeout: 30
      MaxRetries: 0
      ExecutionProperty:
        MaxConcurrentRuns: 1
      Command:
        Name: pythonshell
        PythonVersion: '3.9'
        ScriptLocation: !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/scripts/api_poller.py']]
      DefaultArguments:
        # library-set has NO leading --; documented values: analytics or none
        'library-set': 'analytics'
        '--additional-python-modules': 'httpx==0.27.2,tenacity==9.0.0'
        '--extra-py-files': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/libs/internal_sdk.whl']]
        '--TempDir': !Join ['', ['s3://', !Ref ScriptsBucketName, '/temp/python-shell/']]
        '--job-language': 'python'
        '--API_ENDPOINT': 'https://api.example.invalid'
        '--ENV': 'production'

  # 4. RAY — existing eligible Glue for Ray customers ONLY.
  # Ray2.4 = Ray 2.4.0 / Python 3.9; GlueVersion >= 4.0.
  RayJob:
    Type: AWS::Glue::Job
    Properties:
      Name: !Join ['', ['de-', !Ref ArtifactRelease, '-ray-existing-customer']]
      Role: !Ref GlueServiceRoleArn
      GlueVersion: '4.0'
      WorkerType: Z.2X
      NumberOfWorkers: 3
      Timeout: 90
      MaxRetries: 0
      Command:
        Name: glueray
        PythonVersion: '3'
        Runtime: Ray2.4
        ScriptLocation: !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/scripts/ray_job.py']]
      DefaultArguments:
        '--pip-install': 'pandas==2.0.3,scikit-learn==1.3.2'
        '--s3-py-modules': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/ray_modules/feature_engineering.whl']]
        '--working-dir': !Join ['', ['s3://', !Ref ScriptsBucketName, '/releases/', !Ref ArtifactRelease, '/ray_working_dir.zip']]
        '--min-workers': '1'
        # Percentage of free worker-node memory reserved for the Ray object store (1–100).
        '--object_store_memory_worker': '40'
        # Example disk spill configuration; for S3 spilling use the documented smart_open JSON form
        # and grant the Glue role access to the spill bucket.
        '--object_spilling_config': '{"type":"filesystem","params":{"directory_path":"/tmp/ray-spill"}}'
        '--logging_configuration': '{}'
        '--TempDir': !Join ['', ['s3://', !Ref ScriptsBucketName, '/temp/ray/']]
        '--BATCH_SIZE': '50000'
~~~

**Template limitations:** This does not create the IAM role, bucket, KMS key, Glue connections, VPC endpoints, security groups, Catalog databases, Lake Formation grants, schedules, workflows or alarms. It does not upload scripts or dependencies. It is not a production stack. Ray is included only for existing eligible customers.

## 5. Parameter comparison at a glance

| Capability | Spark batch | Spark streaming | Python Shell | Ray |
|---|---|---|---|---|
| Command | glueetl | gluestreaming | pythonshell | glueray |
| Runtime selector | GlueVersion | GlueVersion | Command.PythonVersion 3.9 | Command.Runtime Ray2.4; GlueVersion >= 4.0 |
| Compute | WorkerType + NumberOfWorkers | WorkerType + NumberOfWorkers | MaxCapacity 0.0625 or 1.0 | Z.2X + NumberOfWorkers |
| PyPI packages | --additional-python-modules | --additional-python-modules | --additional-python-modules (PyPI only) | --pip-install |
| S3 Python distributions | --extra-py-files | --extra-py-files | --extra-py-files | --s3-py-modules |
| Python environment | --python-virtual-env (Glue 5.0+); --python-virtual-env-storage-prefix (Glue 6.0+) | Same Spark capabilities; check streaming compatibility | Not Spark venv feature | Ray runtime dependency model |
| JVM JARs | --extra-jars | --extra-jars | Not applicable | Not applicable |
| Extra files | --extra-files | --extra-files | Not supported | Use Ray working-dir/module distribution |
| Table formats | --datalake-formats where supported | --datalake-formats where supported | No Spark integration | No Glue Spark integration |
| Incremental state | Glue bookmarks for supported sources | Structured Streaming checkpoint in script | No Glue bookmarks | No equivalent Glue ETL bookmark |
| Spark UI | --enable-spark-ui | --enable-spark-ui | Not applicable | Ray/Glue Ray observability |
| Autoscaling | Spark auto scaling where supported | Micro-batch only; not real-time mode | No worker fleet | Ray worker controls such as --min-workers |

### Parameter gotchas to grill

1. **--additional-python-modules vs --extra-py-files:** former installs packages; latter adds individual Python files/distributions to Python path. Python Shell supports PyPI packages with the former and S3-hosted wheel/egg distributions with the latter.
2. **Python Shell library-set has no leading --.** Documented values are analytics and none.
3. **Python Shell does not support --extra-files or job bookmarks.** Do not copy Spark arguments into it.
4. **Ray uses Ray-specific arguments:** --pip-install, --s3-py-modules, --working-dir, --min-workers, --object_spilling_config and object-store memory settings. Do not assume Spark's package argument is the Ray dependency mechanism.
5. **Do not invent --ray-worker-autoscale.** Use documented Ray worker controls and understand their semantics.
6. **Streaming checkpoint belongs to the query.** In PySpark, use writeStream.option("checkpointLocation", checkpoint_uri). A custom --CHECKPOINT_URI argument is just a value the script reads; Glue does not interpret it as a built-in checkpoint option.
7. **Glue job arguments are strings.** Even booleans in DefaultArguments are passed as strings. Custom arguments must be parsed and validated by the script.
8. **--python-virtual-env and --additional-python-modules are alternative environment approaches.** Do not combine them. A prebuilt venv must contain all required packages; service-generated storage-prefix approach builds/caches an environment from additional modules.
9. **Never specify MaxCapacity together with WorkerType and NumberOfWorkers** on the same job.
10. **ExecutionClass FLEX is not universal.** AWS documents it for eligible Spark jobs (Glue 3.0+), not as a Python Shell or Ray tuning switch.
11. **Real-time mode is not ordinary streaming with a shorter trigger.** Current documented constraints include Glue 6.0+, Spark Streaming, Scala, Kafka, stateless operations, Update output mode and fixed capacity. PySpark RTM is not supported until Spark 4.2; autoscaling is incompatible.
12. **Graviton is an architecture decision.** Test wheels, native extensions, JNI/JAR dependencies and custom binaries for arm64.

## 6. CI/CD for Glue — expected engineering flow

A candidate claiming “we implemented CI/CD for Glue using CloudFormation” should draw and explain the complete path from commit to a validated production run.

~~~text
Developer branch / Pull request
          |
          v
Static checks and unit tests
  - lint / type checks
  - dependency lock and vulnerability checks
  - pure transformation tests
  - CloudFormation validation and lint
          |
          v
Build immutable release artifacts
  - Glue scripts, wheels, zip modules and JARs
  - dependency lock / inventory
  - checksums and release manifest
          |
          v
Publish to versioned S3 release prefix
  s3://artifact-bucket/releases/<git-sha>/
          |
          v
Deploy DEV using CloudFormation
  - validate template
  - create change set
  - review IAM/network/resource changes
  - execute change set
          |
          v
Run DEV smoke and integration tests
  - controlled input, run status and logs
  - schema / counts / totals
  - retry and idempotency
          |
          v
Promote SAME artifact to TEST / UAT
  - environment-specific parameters only
  - no rebuild of different source bytes
          |
          v
Production approval -> change set -> deploy
          |
          v
Post-deploy canary / controlled run
  - quality and reconciliation
  - alarms and operational hand-off
  - rollback / forward-fix decision
~~~

This can be built with CodePipeline + CodeBuild, GitHub Actions using AWS OIDC, Jenkins, GitLab CI or another orchestrator. Product names matter less than controls and evidence.

### What belongs in source control and release artifacts

- Glue Python/Scala scripts and reusable modules.
- CloudFormation templates and environment parameter files.
- Dependency declarations and lock/pinning strategy.
- Unit/integration tests and synthetic fixtures.
- Job configuration, connection references and non-secret parameters.
- Release manifest: commit SHA, checksums, Glue runtime target, Python/Spark compatibility, build ID and dependency inventory.

Do not commit passwords, access keys, private keys or plaintext secret values. Use IAM roles, Secrets Manager/Parameter Store references and KMS policies. Prefer short-lived CI credentials through OIDC/role assumption over long-lived access keys.

### Separate build, deploy and runtime validation

**Build:** lint/test code; resolve dependencies in a controlled target-compatible environment; build wheels/zip/JARs; validate Python ABI and CPU architecture; generate checksums; publish immutable artifacts. Avoid unpinned runtime dependency resolution unless intentional.

**Infrastructure deployment:** validate template; run policy/security checks; create a CloudFormation change set; inspect replacement, IAM, network and security changes; deploy job definitions, roles, connections, security configurations and triggers in dependency order. Keep secrets out of templates/logs. Detect console drift.

**Runtime validation:** start a controlled Glue run; capture job/run/release IDs, GlueVersion, script URI, arguments and input batch ID; validate schema, counts, key uniqueness, totals and business invariants; test failure/replay; verify alarms, logs, metrics, bookmarks/checkpoints and downstream readiness.

### Promotion and rollback

CloudFormation rollback is **not** data rollback. It can restore resource configuration, but does not reverse rows already written, S3 objects published, Snowflake transactions committed, external API side effects or bookmark/checkpoint state.

- Keep old immutable script/dependency artifacts so a previous release can be redeployed.
- Isolate batch outputs and make writes idempotent; publish only after validation.
- Use a forward-fix or data compensation/backfill plan for side effects.
- Plan bookmark/checkpoint compatibility and controlled backfill separately.
- Document infrastructure rollback, application artifact rollback and data recovery as separate procedures.

## 7. Interview grilling pack — CI/CD and CloudFormation claims

Ask for sequence, artifacts, evidence and personal contribution. Do not accept a service-name list as proof.

<a id="q-glue-cicd-001"></a>
### Q-GLUE-CICD-001 — Draw the pipeline you personally built

**Prompt:** You say you implemented CI/CD for 40 Glue jobs. Draw the exact flow from developer commit to production run. Name each stage, artifact and approval boundary.

**Follow-ups**
1. What triggers the pipeline? How do branch, tag, commit SHA and release version relate?
2. Which stages run tests, dependency checks, CloudFormation validation, deployment and data-quality checks?
3. How do you prove production runs the exact artifact tested in lower environments?

**Expected answer:** source trigger and promotion policy; build/test/package stages; immutable artifacts identified by commit and checksum; separate environment deployment/approval; post-deploy data validation; evidence of personal implementation ownership.

**Red flags:** “CodePipeline deploys it” with no stages; rebuilds different bytes per environment; edits production scripts manually; cannot identify artifact/run ID.

**Score 0–4:** 3+ requires coherent pipeline and artifact trace; 4 requires reproducibility and operational validation.

---

<a id="q-glue-cicd-002"></a>
### Q-GLUE-CICD-002 — CloudFormation updated the job, but the script did not change

**Prompt:** Deployment succeeds and the Glue job definition shows new configuration, but the run still executes old Python logic. Diagnose it.

**Follow-ups**
1. Does CloudFormation upload the file referenced by Command.ScriptLocation?
2. How do you prevent stale S3 artifacts or wrong environment prefixes?
3. How do you prove which script/dependencies a run used?

**Expected answer:** CloudFormation manages the Glue resource and ScriptLocation property; it does not build/upload script bytes. CI must publish code and dependencies first, then deploy a job definition referencing an immutable release path. A run manifest/log should identify release, commit, script URI, dependency versions/checksums, parameters and run ID. Avoid mutable latest/ paths as the only release identity.

**Red flags:** believes CloudFormation packages Python; uses shared mutable script keys; cannot map a run to a commit.

**Score 0–4:** distinguish infrastructure deployment from artifact delivery.

---

<a id="q-glue-cicd-003"></a>
### Q-GLUE-CICD-003 — Dependencies work locally but fail in Glue 6.1

**Prompt:** A package worked on a developer laptop and Glue 5.0. After moving to Glue 6.1, import errors or native-library failures occur. Explain investigation and prevention.

**Follow-ups**
1. What changed between Glue 5.0/5.1 and 6.1 in Python, Spark, Scala, Java and architecture?
2. How do you package/promote wheels, zip files and JARs? What does a platform-specific wheel tag mean?
3. Would you install latest packages from PyPI at every job start?

**Expected answer:** Glue 6.1 uses Python 3.14 and Spark 4.1.3; native wheels must match Python ABI and architecture. Validate transitive dependencies, classpaths and connector compatibility. Pin dependencies, build/test against target runtime, generate an inventory and promote identical artifacts. Check JAR compatibility with Spark/Scala/Java; test x86/arm64 if using Graviton.

**Red flags:** Python version is irrelevant; copies a venv built for another OS/runtime; upgrades everything to latest in production; assumes Scala 2.12 JAR compatibility with Scala 2.13.

**Score 0–4:** strong answer includes ABI, architecture and reproducible-build reasoning.

---

<a id="q-glue-cicd-004"></a>
### Q-GLUE-CICD-004 — Change set wants to replace a resource or broaden IAM

**Prompt:** A routine release unexpectedly proposes resource replacement or broad IAM policy changes. Deadline is near. What do you do?

**Follow-ups**
1. How do you inspect and validate the change set?
2. How do you separate Glue execution role from CI deployment role?
3. How do you handle secrets, KMS, S3 and cross-account access without AdministratorAccess?

**Expected answer:** stop and inspect template diff, logical/physical identity, replacement behavior and IAM delta. Validate impact on jobs, triggers, connections and data access. CI role deploys approved infrastructure; Glue execution role has least-privilege runtime access. Use OIDC/role assumption and secret references; require review for privilege expansion/destructive replacement.

**Red flags:** approves blindly; grants AdministratorAccess; confuses deployment/runtime roles; stores secrets in parameters/logs.

**Score 0–4:** change-set literacy and separation of duties.

---

<a id="q-glue-cicd-005"></a>
### Q-GLUE-CICD-005 — Stack rollback completed, but data is duplicated

**Prompt:** A Glue job writes part of a batch, advances its bookmark, then a downstream step fails. CloudFormation rolls back. The next run duplicates or misses data. Explain why and design recovery.

**Follow-ups**
1. Which state is managed by CloudFormation and which is outside its transaction boundary?
2. How do you identify incomplete batch and bookmark/checkpoint position?
3. How do you replay without double-publishing to S3 or Snowflake?

**Expected answer:** CloudFormation rollback is resource/configuration rollback, not a transaction across Glue state, S3, Snowflake, APIs and bookmarks/checkpoints. Identify run, release, batch, input manifest, output attempt and state history. Fence concurrent attempts; stage output; replay idempotently; deduplicate/merge by stable key or batch identity; reconcile; publish only after validation. Reset/rewind bookmark only through controlled backfill.

**Red flags:** “CloudFormation rollback undoes everything”; blind rerun; deletes shared prefix without proving ownership; no batch identity/reconciliation.

**Score 0–4:** critical senior correctness test.

---

<a id="q-glue-cicd-006"></a>
### Q-GLUE-CICD-006 — What did you test before promoting a Glue runtime?

**Prompt:** Your team upgrades 25 production jobs. What evidence is required before production?

**Follow-ups**
1. What is the test matrix across Glue/Python/Spark, connector, format, worker architecture and dependencies?
2. How do you test correctness/performance with representative data?
3. What if unit tests pass but production-scale skew, permissions or VPC connectivity fail?

**Expected answer:** compatibility matrix; pure unit tests; transformation tests with explicit schemas; integration tests on target Glue runtime; JDBC/network/security tests; representative volume/skew tests; schema/count/key/control-total assertions; failure/retry/replay tests; performance baseline; canary rollout. Unit tests alone do not prove managed-runtime compatibility.

**Red flags:** “It passed pytest”; local PySpark only; no target-runtime integration or recovery plan.

**Score 0–4:** tie tests to explicit release gates and operational risk.

---

<a id="q-glue-cicd-007"></a>
### Q-GLUE-CICD-007 — Environment configuration and drift

**Prompt:** DEV and PROD have different buckets, roles, connections, secrets and worker counts. A developer changed production manually in the console. How do you restore control safely?

**Follow-ups**
1. What belongs in parameters, mappings, dynamic references or separate stacks?
2. How do you detect drift and decide whether to import, revert or codify?
3. How do you ensure the same application artifact is promoted?

**Expected answer:** separate environment config from immutable application artifact. Use parameters for non-secret environment values and dynamic references/runtime secret retrieval for secrets. Detect and compare drift; determine whether manual change is needed, codify via reviewed IaC or revert in a planned deployment. Promote identical code/dependency bytes; vary only approved configuration.

**Red flags:** manually edits copied templates; commits secrets; accepts console drift; rebuilds different artifact per environment.

**Score 0–4:** drift handling and immutable promotion.

## 8. Fast elimination checklist

A candidate claiming Glue CI/CD ownership should be able to:

- Distinguish glueetl, gluestreaming, pythonshell and glueray.
- Explain that Spark batch and streaming share the Spark engine.
- State Glue 6.1 Spark/Python/Scala/Java versions and upgrade impact.
- Explain Python Shell 3.9 and why it does not use Spark workers.
- Explain Ray's new-customer closure and Ray2.4 only in the existing-customer context.
- Distinguish --additional-python-modules, --extra-py-files, --extra-jars, --extra-files, virtual environments and Ray-specific dependency arguments.
- Explain why streaming checkpoints belong in the query and how replay works.
- Draw CI pipeline stages and identify immutable artifacts.
- Explain that CloudFormation deploys job configuration but does not upload scripts or reverse data side effects.
- Separate CI deployment IAM from Glue runtime IAM.
- Describe a real deployment failure and evidence-led recovery.

**Elimination signal:** A candidate claiming independent Glue CI/CD ownership who cannot explain artifact publication, runtime compatibility, change sets, IAM separation, deployment validation and data-aware rollback is not demonstrating senior ownership.

Do not eliminate merely for forgetting an exact parameter spelling. Ask the candidate to reason from the failure and documentation. Eliminate on repeated conceptual errors, unsafe choices or inability to substantiate personal contribution.

## 9. Official AWS documentation

- [AWS Glue versions and release notes](https://docs.aws.amazon.com/glue/latest/dg/release-notes.html)
- [Migrating Spark jobs to Glue 6.1](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-61.html)
- [AWS Glue version support policy](https://docs.aws.amazon.com/glue/latest/dg/glue-version-support-policy.html)
- [Glue job properties — Spark](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [Glue job properties — Python Shell](https://docs.aws.amazon.com/glue/latest/dg/add-job-python.html)
- [AWS Glue for Ray availability change](https://docs.aws.amazon.com/glue/latest/dg/awsglue-ray-jobs-availability-change.html)
- [Ray job parameters](https://docs.aws.amazon.com/glue/latest/dg/author-job-ray-job-parameters.html)
- [Glue job argument reference](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-glue-arguments.html)
- [Python virtual environments in Glue](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-python-virtual-environments.html)
- [Glue worker types and Graviton](https://docs.aws.amazon.com/glue/latest/dg/worker-types.html)
- [Glue streaming and real-time mode](https://docs.aws.amazon.com/glue/latest/dg/streaming-chapter.html)
- [CloudFormation AWS::Glue::Job](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html)
- [CloudFormation best practices](https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/best-practices.html)
- [AWS Prescriptive Guidance — CI/CD](https://docs.aws.amazon.com/prescriptive-guidance/latest/aws-caf-platform-perspective/ci-cd.html)

**Interviewer note:** This template is a study aid showing parameter differences. Validate it with the current CloudFormation schema, target Region, account eligibility, Glue runtime and actual scripts before creating production resources.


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

