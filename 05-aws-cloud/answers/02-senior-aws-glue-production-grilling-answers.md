# Senior AWS Glue — Detailed Interviewer Answers and Evaluation Rubric

<a id="q-aws-glue-sr-001"></a>
## Q-AWS-GLUE-SR-001 — Reconstruct a Production Pipeline You Personally Owned

[Back to question](../questions/02-senior-aws-glue-production-grilling.md#q-aws-glue-sr-001)

### What a strong answer establishes

A senior engineer narrates a concrete pipeline at operational depth, not a service catalogue. Expect a coherent path such as source/landing contract → trigger/orchestrator → Glue job → validation → isolated output → publication/commit marker → catalog/consumer hand-off. The exact architecture may differ; the candidate must explain why.

A credible answer includes:
- **Workload shape:** bytes, records, object count and size distribution, partition cardinality, arrival pattern, late-data behavior, peak concurrency, freshness objective and downstream read pattern.
- **Runtime identity:** GlueVersion, Spark/Python compatibility, job type, worker type/count or capacity model, dependencies and deployment artifact.
- **Ownership boundary:** code and decisions personally owned, what platform/security teams supplied, and interfaces with source/consumer teams.
- **Operational evidence:** run IDs, metrics/logs, Spark UI/stage evidence, alarms, reconciliation, incident timeline and cost reports.
- **Correctness boundary:** when a batch becomes visible/committed, how consumers avoid partial output, and how failed runs replay.
- **Trade-offs:** what was deliberately not done, alternatives considered, and what changed after an incident.

Figures need not be exact from memory. A credible candidate distinguishes telemetry from estimates and knows where the source of truth lives. Do not reward false precision.

### Follow-up answers and probes

1. **Run path:** Draw the real flow, including source arrival, orchestration, job execution, temporary/staging output, validation, final publication, catalog update and consumer notification. Identify the commit boundary. Writing Parquet files is not automatically publishing a complete dataset. Strong answers use a manifest/commit marker, transactional table format, versioned batch prefix or another explicit protocol, and explain consumer behavior.
2. **Workload figures:** Ask for representative and peak runs: input bytes/object count, average/p95 file size, rows, partitions, shuffle volume, output files, worker allocation, duration, retries and failure rate. Ask which dashboard/log/run ID proves each figure. If a value is not remembered, ask how they would retrieve it; bluffing is worse than an honest estimate.
3. **Runtime compatibility:** GlueVersion determines the managed Spark/Python runtime for Spark jobs. The candidate should describe dependency compatibility, wheel/native-library constraints, behavior changes, deprecation, integration tests and staged rollout. Check the target Glue version's supported runtime matrix; “latest is always better” is not a migration plan.
4. **Service boundaries:** DynamicFrames, Glue job/bookmark APIs, Glue Data Catalog, Glue connections and Glue Data Quality are Glue-specific; DataFrame execution, joins, shuffles and Catalyst are Spark concepts; S3 behavior, IAM/KMS, VPC networking and Snowflake load semantics have their own guarantees. Confusing these boundaries is a warning.
5. **Personal ownership:** Ask for a code/module, design decision, incident, pull request, dashboard, test, deployment or review artifact they could explain. Do not require confidential artifacts or customer data. Ask what they personally changed and what the team did.
6. **Incident and recovery:** Expect detection, scope, containment, recovery, reconciliation and prevention. A strong answer states bad/good data boundaries, replay method, duplicate/missing-data checks, downstream communication and a permanent regression test.

### Red flags

- Cannot name source format, target contract, Glue runtime or orchestration path of their flagship pipeline.
- Gives only architecture buzzwords, team size, percentages or throughput claims without workload shape or telemetry.
- Treats successful Glue job status as proof the business dataset is correct and published.
- Cannot distinguish personal contribution from team/platform ownership.
- Describes no real failure, rollback, reconciliation or trade-off.

**Scoring (0–4):** 0 = no coherent real example; 1 = service-level description only; 2 = plausible architecture but weak evidence/ownership; 3 = coherent implementation with measurable workload and recovery; 4 = precise ownership, evidence, correctness boundary, incident learning and trade-off reasoning.

---

<a id="q-aws-glue-sr-002"></a>
## Q-AWS-GLUE-SR-002 — Prove Incremental Correctness, Bookmark Semantics and Replay Safety

[Back to question](../questions/02-senior-aws-glue-production-grilling.md#q-aws-glue-sr-002)

### Correctness model

Glue job bookmarks persist processing state for supported sources/transforms. They are not a distributed transaction spanning source, Spark transformations, S3 output, catalog update, Snowflake and orchestration notification. A bookmark does not make arbitrary sink writes exactly-once. The candidate must describe independent state machines and recovery.

A strong design normally has:
1. Stable source identity (object key plus version/ETag or producer batch ID, as appropriate), not merely a filename that may be overwritten.
2. Deterministic run/batch identity and isolated staging prefix.
3. Idempotent writes or a transactional target protocol (for example, a table format with atomic commits, or controlled Snowflake staging/merge).
4. Validation and reconciliation before publication.
5. Explicit publication record/manifest/commit marker and consumer contract.
6. Replay that can rerun a known source range without silently skipping or double-applying data.

For append-only immutable S3 objects, bookmarks help avoid repeatedly processing previously seen inputs. Glue bookmarks use object last-modified times for supported S3 sources. Changing a source path while retaining the same transformation context can reuse stale state. A source contract permitting overwritten keys makes correctness harder; versioned/immutable objects and explicit manifests are safer.

### Follow-up answers and probes

1. **Bookmark lifecycle:** A script calls `job.init` to load state and `job.commit` to persist updated state. `transformation_ctx` identifies stateful source/transform elements. Explain where the bookmark advances relative to sink and publication. Do not claim it atomically commits arbitrary output files. See [bookmark overview](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html) and [bookmark programming guide](https://docs.aws.amazon.com/glue/latest/dg/programming-etl-connect-bookmarks.html).
2. **Changing path/context:** Reusing a context after changing the source can apply old bookmark state to the new source and skip data. A safe migration uses a deliberate new context/job identity or controlled bookmark reset, backfill into an isolated target, validation and cutover. Resetting state alone does not clean or deduplicate the sink.
3. **S3 semantics:** Bookmarks use object last-modified times for supported S3 sources. Replacing an object can make it eligible again; late objects may be discovered on a later run; timestamp-based discovery is not a producer-side immutable batch contract. Ask about versioning, immutable keys, manifests, event notifications, listing scale and late-arrival windows. An S3 event is a trigger, not proof that a complete multi-file batch arrived.
4. **Output commit protocol:** Write each attempt to isolated staging or a transactional table; validate schema, row counts/control totals and quality constraints; then publish a manifest/commit marker or commit the table transaction. Consumers read only committed batches. Avoid overwriting a shared prefix while consumers list it.
5. **Failure windows:** If output is written but bookmark/notification fails, replay must detect the same batch and either verify/reuse committed output or safely rewrite its isolated attempt. If bookmark advances before output is safely committed, replay may skip source data; recovery may require bookmark rewind/reset plus deterministic sink deduplication or backfill. Strong answers discuss both orderings.
6. **JDBC/CDC differences:** JDBC bookmarks require suitable bookmark keys and source ordering assumptions; a monotonically increasing key is not a substitute for update/delete CDC. For CDC, preserve source transaction/order metadata, operation type, key, event version/LSN and tombstones; deduplicate deterministically and make merge/delete application idempotent. State source connector limitations and isolation model rather than claiming updates are captured automatically.

### Red flags

- “Bookmarks guarantee exactly once.”
- Assumes bookmark state rolls back when S3/Snowflake writes fail.
- Cannot explain `job.init`, `job.commit` or stable transformation contexts.
- Recommends resetting bookmarks without sink cleanup/replay.
- Treats S3 notifications as a complete-batch transaction.
- Ignores overwritten keys, late files, CDC updates/deletes or partial publication.

**Scoring (0–4):** 0 = equates bookmarks with exactly-once; 1 = knows enable/disable only; 2 = understands source tracking but not failure windows; 3 = designs idempotent sink and replay; 4 = reasons through both bookmark/sink commit orderings, late/overwritten inputs and downstream publication.

---

<a id="q-aws-glue-sr-003"></a>
## Q-AWS-GLUE-SR-003 — Diagnose a Slow and Expensive Glue Job Without Guessing

[Back to question](../questions/02-senior-aws-glue-production-grilling.md#q-aws-glue-sr-003)

### Investigation sequence

Do not accept “increase DPUs,” “use G.2X,” “enable auto scaling,” “cache it,” or “salt the key” as diagnoses. Ask for evidence from the slow stage and compare like-for-like runs.

1. Establish a baseline for identical input scope, output contract, freshness, concurrency and success criteria.
2. Separate Glue startup/provisioning, source listing/scan, transformation, shuffle, write/commit and downstream wait time.
3. Inspect Spark stages/tasks: input bytes/records, task-duration distribution, shuffle read/write, spill, GC, executor loss, skew, failed/retried tasks and output file sizes.
4. Identify the bottleneck before choosing a change.
5. Change one major variable at a time and test representative, peak and skewed data.
6. Compare cost per successful unit of work and operational risk, not just one run's billed amount.

### What an excellent candidate should do before naming an optimization

The candidate should establish a causal chain, not recite a tuning checklist:

**Symptom → measurement → operator/stage → data or resource cause → controlled change → correctness/performance verification.**

For example, “high spill” is not yet a root cause. Ask whether it is concentrated in one stage, whether the stage is a join/aggregation, whether one or a few tasks dominate, whether partition sizes are imbalanced, and whether executor memory/GC pressure is secondary to skew or oversized partitions.

A useful diagnosis table for the interviewer:

| Evidence pattern | Plausible interpretation | Next proof |
|---|---|---|
| Long driver time before tasks start; very high S3 object count | Listing, file discovery, metadata or planning overhead | Separate Glue startup from source listing and scan; inspect object count/size distribution and partition metadata |
| Most tasks finish quickly; a few have extreme duration and shuffle bytes | Skew or uneven partition sizes | Compare max/p95/median task metrics and inspect key-frequency distribution |
| Broadly high shuffle read/write and spill across many tasks | Expensive wide dependency, large join/aggregation, or poor partition sizing | Inspect executed physical plan, exchange operators, shuffle volume and partition sizes |
| High GC and executor loss across many tasks | Memory pressure, oversized partitions, cache/broadcast pressure, or Python/native overhead | Correlate GC time, peak execution/storage memory, container metrics, executor logs and task input size |
| Low executor utilization with long wall-clock time | Insufficient parallelism, scheduling/resource wait, serial bottleneck, or driver-side work | Inspect task count/duration, executor slots, scheduler delay, job startup and stage dependencies |
| Large number of tiny output files | Excessive output partitions or high-cardinality directory partitioning | Inspect files per partition, file-size distribution and downstream planning/listing cost |
| Runtime improves but retries, missed SLA or data defects increase | Optimization invalidated the business success criteria | Compare successful complete batches, quality controls, retries and end-to-end freshness |

Do not imply one metric maps uniquely to one cause. Require the candidate to triangulate Spark UI, Glue/CloudWatch metrics, event logs, job-run details, input layout and the physical plan.

### A defensible cost calculation

A useful normalized measure is:

`cost_per_successful_TB = total_relevant_compute_cost / successfully_published_input_TB`

For a fixed batch, the denominator may instead be successfully published records or batches. State exactly what is included: Glue DPU/worker consumption, retries and failed attempts, FLEX or other execution class effects, orchestration, storage/request costs where material, and downstream reprocessing caused by the job. Compare equivalent input scope, data distribution, output contract, freshness and concurrency. Do not compare a quiet low-volume week with a peak-volume week and call the difference an optimization.

A 30% claim is only credible when the candidate can show the measurement source, comparison windows, workload normalization, successful output counts, and the change that caused the reduction. A shorter single run or lower worker count is not enough.

### Controlled experiment standard

A strong candidate changes one material variable at a time unless testing an explicitly designed bundle. They preserve a representative baseline, include peak and skewed data, run enough repetitions to understand variance, compare p50/p95 duration and cost per successful unit, and verify output equivalence. They also define a rollback threshold—for example, unacceptable p95 runtime, cost regression, increased failure rate, or any correctness/SLA breach.

### Follow-up answers and probes

1. **Cost baseline:** Compare total cost for the same completed business workload (for example, cost per successful batch or per TB/records), not merely cost per run if input volumes changed. Include retries, failed runs, orchestration, storage/request effects and downstream reprocessing where material. Hold freshness, completeness, quality, concurrency and output format constant. A 30% claim needs dates, usage evidence, workload normalization and the change.
2. **Evidence by bottleneck:** High source-listing/driver time suggests too many objects or metadata enumeration; long-tail task durations suggest skew/uneven partitions; high shuffle and spill suggest join/aggregation pressure; high GC or executor loss suggests memory pressure; low worker utilization may indicate insufficient parallelism or waiting; tiny output files indicate write/commit overhead. Use Glue observability, CloudWatch and Spark UI/event logs together. A single utilization average can hide stragglers.
3. **Join strategies:** Broadcast only when the filtered build side is safely small and fits executor memory; otherwise it can cause OOM. AQE can coalesce shuffle partitions, handle some skew and convert join strategies when enabled/supported, but inspect the executed plan. Repartitioning may improve parallelism but causes shuffle. Salting distributes a known hot key but adds replication/complexity. Pre-aggregation is valid only when semantics are preserved and data is reduced before the expensive join.
4. **Capacity and scheduling:** Worker type affects per-worker resource shape; worker count/max workers affects available capacity and parallelism. Auto Scaling can add/remove workers based on demand for supported Glue versions/job types, but does not repair skew or poor partitioning. FLEX is for workloads tolerant of variable start/completion timing; it is not a Spark optimization. Validate regional/runtime support and compare actual consumption/cost. As of 9 December 2026, Glue 6.1 runs Spark 4.1.3/Python 3.14 and defaults new Spark jobs without an explicit worker type to Graviton/arm64; an explicitly configured x86 worker type remains x86. Verify native Python wheels/JNI libraries and connector compatibility with the selected architecture. Glue 6.1 also enables its balanced managed scaling profile by default for Spark batch jobs, so inspect the actual scaling profile and observed executor allocation rather than assuming older auto-scaling behavior. See [Glue auto scaling](https://docs.aws.amazon.com/glue/latest/dg/auto-scaling.html), [job properties and queuing](https://docs.aws.amazon.com/glue/latest/dg/add-job.html), and the [Glue 6.1 migration guide](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-61.html).
5. **File and scan design:** Use partition pruning/pushdown where supported, select required columns, avoid high-cardinality partition layouts, compact excessive small files, and choose output partitioning for consumer filters. Coalesce may reduce parallelism; repartition adds a shuffle. Avoid a single giant output file. S3 listing and catalog partition metadata can dominate jobs with huge object counts.
6. **Verify the percentage:** State baseline/post-change periods, comparable workload, cost source, successful output count, retries and SLA. Identify whether savings came from runtime, workers, retries, scans, execution class or reduced downstream work. Name trade-offs such as longer completion, less headroom, skew sensitivity or recovery time.

### Red flags

- Quotes a percentage without baseline, workload denominator, dates or cost source.
- Treats worker count as the only tuning lever.
- Uses cache, broadcast or salting without data-size and plan evidence.
- Confuses FLEX scheduling with auto scaling or execution optimization.
- Reports a faster job that drops data, changes quality or misses freshness.

**Scoring (0–4):** 0 = guesses; 1 = lists knobs; 2 = recognizes metrics but lacks diagnosis; 3 = evidence-led root cause and controlled benchmark; 4 = reproducible normalized cost claim with correctness/SLA guardrails and quantified trade-offs.

---

<a id="q-aws-glue-sr-004"></a>
## Q-AWS-GLUE-SR-004 — Handle Schema Drift, Data Quality and Catalog Contracts

[Back to question](../questions/02-senior-aws-glue-production-grilling.md#q-aws-glue-sr-004)

### Expected design

A crawler discovers or updates metadata; it does not decide whether a business schema change is compatible. A production pipeline needs an explicit schema contract and controlled evolution policy. DynamicFrames can represent choice types and Glue transforms can help resolve them, but the output contract should be deliberate and validated.

### Follow-up answers and probes

1. **Crawler versus explicit schema:** Crawlers are useful for discovery, exploration and controlled catalog population. Inferred metadata can vary with sample/content and should not silently redefine a consumer contract. Mature pipelines version schemas and apply reviewed catalog changes.
2. **Change categories:** Additive nullable fields may be backward-compatible if consumers tolerate them. Renaming/removing fields, changing semantic meaning, narrowing types or changing key behavior are breaking. Ambiguous values should be normalized under a documented policy or quarantined. Malformed values should not be silently coerced into plausible business values.
3. **Validation:** Parse money as fixed-precision decimal; define timestamp timezone/parsing policy; validate required fields/nullability, business-key uniqueness, referential integrity and allowed domains. Separate parse failure from legitimate NULL. Record rejected row counts/reasons and control totals. Avoid float for financial values.
4. **Glue Data Quality:** DQDL/Glue Data Quality can express reusable checks and profile catalog/ETL data. Use it for suitable declarative rules and monitoring; keep complex cross-record invariants, deterministic normalization and application-specific quarantine logic in tested code/SQL where clearer. Decide whether a failed rule blocks publication, routes records or alerts; a score without an action policy is not a control. See [AWS Glue Data Quality](https://docs.aws.amazon.com/glue/latest/dg/glue-data-quality.html).
5. **Compatibility and deployment:** Use schema versions, additive-first rollout, consumer compatibility tests, staged catalog updates and producer/consumer coordination. Deploy code and catalog changes in an order that avoids a job observing a partially updated contract. Support old/new versions during cutover when required.
6. **Proof and reconciliation:** Reconcile source count/amounts to accepted + quarantined + intentionally filtered counts; verify uniqueness and aggregate controls; write to staging; publish only after validation; compare curated output to Snowflake load/merge metrics and target counts. Keep batch/run IDs across layers.

### Red flags

- “Crawler handles schema evolution automatically.”
- Accepts every new field/type without impact analysis.
- Treats NULL after cast as proof malformed values were handled.
- Quotes a data-quality percentage without denominator, rule semantics or failure action.
- Cannot reconcile source, quarantine, curated and Snowflake counts.

**Scoring (0–4):** 0 = trusts inference; 1 = basic schema/crawler awareness; 2 = explicit schema but weak evolution/rejection policy; 3 = versioned contract, quarantine and reconciliation; 4 = safe producer/consumer rollout, measurable quality gates and tested failure behavior.

---

<a id="q-aws-glue-sr-005"></a>
## Q-AWS-GLUE-SR-005 — Secure a Glue-to-JDBC/Snowflake Pipeline in a VPC

[Back to question](../questions/02-senior-aws-glue-production-grilling.md#q-aws-glue-sr-005)

### Expected reasoning

Security and connectivity are separate dimensions. Diagnose the exact failing hop and principal. Do not solve a timeout with IAM or an AccessDenied with a security-group change.

### Follow-up answers and probes

1. **Identity:** The job assumes its configured IAM role; the principal launching/updating the job may need `iam:PassRole`. Glue operations may involve service-linked/service principals and resource policies. The job role needs only required S3, Glue Catalog, Secrets Manager, KMS, logging and network-related permissions. Explain which API call is made by which identity.
2. **Network:** Check subnet selection, route tables, DNS, security-group egress/ingress, NACLs, VPC endpoints, NAT where public service endpoints are required, JDBC listener and return path. Test DNS, TCP reachability and TLS handshake separately. A timeout is not invalid credentials or certificate rejection.
3. **KMS and services:** S3 SSE-KMS requires S3 access plus permission to use the key; key policy/grants and encryption context can constrain use. Secrets Manager retrieval requires secret permission and possibly decrypt permission for its key. CloudWatch log encryption/access is a separate boundary. S3 default encryption does not cover every service or JDBC connection.
4. **Credential hygiene:** Retrieve credentials at runtime from Secrets Manager or approved injection; rotate them; do not place secret values in job arguments, template parameters, source control, logs or exception text. Restrict logs and Spark UI/event logs, and redact sensitive fields before logging.
5. **Lake Formation:** When Lake Formation governs catalog resources, data access may require Lake Formation grants in addition to IAM permissions, and access may be mediated through registered locations/credentials. Diagnose the actual authorization path rather than assuming S3 IAM is the whole policy.
6. **Proof:** Require least-privilege policy tests, positive and negative access tests, DNS/TCP/TLS tests from the relevant path, secret rotation test, KMS encrypt/decrypt/read/write test, log redaction check and a representative Glue integration run. Capture role/session identity and request/error IDs without exposing secrets.

### Red flags

- Proposes AdministratorAccess or wildcard KMS/S3 permissions as the first fix.
- Cannot distinguish IAM denial, key-policy denial, network timeout, DNS, TLS and database authentication.
- Believes a Glue Connection alone grants network or database authorization.
- Passes passwords in plaintext job arguments or logs.
- Treats encryption-at-rest as a substitute for TLS or authorization.

**Scoring (0–4):** 0 = broad permissions as fix; 1 = names IAM/KMS but cannot trace access; 2 = diagnoses one layer; 3 = traces identity/network/encryption correctly; 4 = least-privilege design plus positive/negative integration and rotation tests.

---

<a id="q-aws-glue-sr-006"></a>
## Q-AWS-GLUE-SR-006 — Deploy, Operate and Roll Back Glue with CloudFormation

[Back to question](../questions/02-senior-aws-glue-production-grilling.md#q-aws-glue-sr-006)

### Expected deployment model

CloudFormation defines repeatable infrastructure and job configuration. Promote immutable script/dependency artifacts or reference immutable versioned locations. Environment differences should be explicit parameters, not console edits. Bookmark state and published data are runtime state and should not be assumed to roll back with a stack update.

### Follow-up answers and probes

1. **Job properties:** A Glue job resource can declare command/script location, role, GlueVersion, worker/capacity configuration, execution class, concurrency, timeout, retries, default/non-overridable arguments, connections, security configuration and tags. Use the current CloudFormation resource schema as authority; AllocatedCapacity is no longer supported. Do not set MaxCapacity together with WorkerType/NumberOfWorkers. See [AWS::Glue::Job](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html).
2. **Immutable artifacts:** Build a versioned wheel/script bundle, record checksum/build ID, pin dependencies and promote the same artifact through environments. Test against target Glue runtime's Python/Spark version and supported wheel/native dependencies. Avoid mutable `latest` paths and unpinned runtime installs from public sources in production.
3. **Deployment order:** Create/update IAM and KMS permissions, network resources and connections; deploy compatible catalog/schema changes; publish job code/config; run controlled validation; then enable/update triggers/workflows. Use explicit dependencies/stack outputs and prevent production triggers firing during an incomplete release.
4. **Drift and shared resources:** Detect console edits and reconcile through IaC. Be careful with replacement-required names, shared IAM roles/connections/catalog databases, cross-stack references and secret values. Store secret references, not plaintext, in templates/parameters. Separate resource ownership and avoid destructive replacement of shared resources.
5. **Rollback:** Roll back code/config to a known immutable artifact, but separately decide whether bookmark state is compatible. Code rollback does not undo source progress or published output. Use replay/backfill, versioned output and idempotent target commit. Reset bookmarks only with documented source-range and sink reconciliation.
6. **Operations:** Bound concurrent runs, define timeout/retry policy by failure class, alert on failures/lag/quality/reconciliation, quarantine poison inputs and preserve run IDs/manifests. Retries should not amplify deterministic data errors or create concurrent conflicting writes. Use a lock/lease, batch ownership record or transactional commit protocol where overlapping runs could publish the same logical batch.

### Red flags

- Treats CloudFormation rollback as rollback of data, bookmark state or Snowflake writes.
- Uses mutable script paths or unpinned dependencies without an artifact strategy.
- Cannot explain GlueVersion/runtime compatibility or deployment order.
- Allows triggers to run during incomplete schema/code deployment.
- Retries every failure without idempotency or concurrency control.

**Scoring (0–4):** 0 = console-only/manual; 1 = basic template knowledge; 2 = deploys resources but weak artifact/state rollback model; 3 = repeatable versioned deployment and safe operational controls; 4 = environment promotion, drift control, bookmark/data rollback separation and concurrency-safe publication.

---

## How to select one strong engineer from twenty candidates

### Interview design: 90–110 minutes

| Time | Exercise | What it exposes |
|---|---|---|
| 15–20 min | Q-AWS-GLUE-SR-001: reconstruct personally owned pipeline | Real ownership, depth and ability to quantify |
| 15–20 min | Q-AWS-GLUE-SR-002: partial-write/bookmark failure | Correctness, replay and delivery semantics |
| 15–20 min | Q-AWS-GLUE-SR-003: investigate “30% cheaper” claim | Measurement, Spark diagnosis and trade-offs |
| 10–15 min | Q-AWS-GLUE-SR-004: schema drift/data quality | Contract thinking and data integrity |
| 10–15 min | Q-AWS-GLUE-SR-005: VPC/KMS/role failure | Practical security and troubleshooting |
| 10–15 min | Q-AWS-GLUE-SR-006: CloudFormation release/rollback | Production delivery and operational ownership |

For a shorter loop, do the first three in depth and choose one of the last three based on claimed experience. Keep core prompts and scoring anchors consistent across candidates.

### Evidence rules that make rehearsed answers harder to pass

1. **Ask for a concrete run, not a project summary.** Pin down one source, one job, one target, one incident and one change personally made.
2. **Change one condition mid-answer.** Example: “The job wrote 70% of files and failed before notification,” or “the source overwrote the same S3 key.” Ask what changes. This tests reasoning, not memorized wording.
3. **Ask for observable proof.** Which Spark stage, CloudWatch metric, Glue run field, S3 manifest, CloudTrail event, reconciliation query or Snowflake load result would confirm the claim?
4. **Ask for the failed alternative.** What did they try that did not work? Why? What evidence made them abandon it?
5. **Separate personal contribution from team achievement.** Ask what code, test, template, design, review or incident decision they personally owned.
6. **Do not demand confidential evidence.** Accept a redacted diagram, reconstructed metric, pseudo-code, or explanation of where evidence would be found. Score technical specificity and consistency, not access to a former employer's systems.
7. **Do not reward jargon density.** A candidate saying “AQE, salting, bookmarks, Lake Formation, FLEX” must explain when the mechanism applies and its failure mode.
8. **Use a short live exercise.** Give a small Glue/PySpark snippet or job configuration with one or two defects and ask the candidate to reason through it. Avoid obscure syntax trivia; assess debugging and tests.

### Scorecard

Score each dimension 0–4. Record specific evidence for every score; do not score confidence, accent, charisma or years alone.

| Dimension | Weight | Evidence |
|---|---:|---|
| Production ownership and architecture | 20% | Concrete run, boundaries, personal decisions, incident |
| Correctness, bookmarks and replay | 20% | Failure windows, idempotency, publication and reconciliation |
| Spark/Glue performance and cost | 20% | Stage-level diagnosis, normalized cost claim, trade-offs |
| Data contracts and quality | 10% | Schema evolution, quarantine, quality gates, control totals |
| Security and connectivity | 10% | Identity/network/KMS tracing and least privilege |
| IaC, release and operations | 10% | Immutable artifacts, deployment/rollback, concurrency |
| Testing and engineering judgment | 10% | Failure injection, integration tests, clear assumptions |

**Weighted score:** `sum((dimension_score / 4) × dimension_weight)`.

Suggested interpretation:
- **Below 50:** reject for this senior role; major gaps in fundamentals or evidence.
- **50–64:** not yet senior-ready for independent Glue ownership.
- **65–74:** capable engineer, but needs support in one or more critical areas.
- **75–84:** strong senior candidate if no critical dimension is weak.
- **85–100:** exceptional evidence across design, implementation, failure recovery and trade-offs.

**Recommended minimum bar:** overall 75/100, with at least 3/4 in production ownership, correctness/replay and performance/cost. A candidate who cannot explain bookmark limitations or safe partial-write recovery should not pass a role requiring independent production Glue ownership, regardless of total score.

### Critical failure signals

Treat these as strong negative evidence when the candidate persists after a neutral probe:
- Claims Glue bookmarks provide end-to-end exactly-once processing.
- Cannot describe how consumers avoid reading partial multi-file output.
- Cannot explain a real performance claim with a comparable baseline and measurement source.
- Recommends broad AdministratorAccess as the normal permissions fix.
- Cannot distinguish Spark execution behavior from Glue service behavior.
- Cannot identify their personal contribution to the claimed project.
- Has no testing/reconciliation strategy for replay, schema changes or recovery.

One isolated terminology mistake is not an automatic rejection. Ask a clarifying follow-up and assess whether the candidate reasons, corrects themselves and validates assumptions. The concern is confident persistence in a false model.

### Avoid false positives and false negatives

No interview can guarantee a candidate cannot bluff. The best defense is triangulation: the same claim should remain consistent across architecture, implementation detail, failure handling, telemetry and a small live exercise. Give candidates time to think, allow honest estimates, and distinguish unfamiliar service details from weak engineering fundamentals. A strong engineer may not remember an exact API parameter but should know how to verify it and reason safely.

Do not hire solely on a high score if evidence is fabricated or internally contradictory. Do not reject solely because a candidate has not used one Glue feature if they demonstrate strong transferable Spark, data correctness, AWS security and operational reasoning.

---

## Official references for interviewer verification

Check the deployed Glue version and Region before treating a feature or worker type as universally available.

- [AWS Glue job bookmarks — overview and limitations](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html)
- [Using job bookmarks in Glue scripts](https://docs.aws.amazon.com/glue/latest/dg/programming-etl-connect-bookmarks.html)
- [AWS Glue auto scaling](https://docs.aws.amazon.com/glue/latest/dg/auto-scaling.html)
- [Configuring Glue Spark job properties](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [AWS::Glue::Job CloudFormation resource](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html)
- [AWS Glue Data Quality](https://docs.aws.amazon.com/glue/latest/dg/glue-data-quality.html)
