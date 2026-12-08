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

# Interviewer Answer Key and Scoring Rubric

**Interviewer-only section.** Do not share this section with candidates during the interview. Score observable reasoning, not exact wording.

**Interviewer-only guide.** Score observable reasoning, not exact wording. A strong senior engineer may ask clarifying questions, state assumptions and explain what evidence would confirm a hypothesis.

## Format and scoring
40 minutes: Q001 7 min; Q002 9 min; Q003 7 min; Q004 8 min; Q005 9 min.

Score each question 0–4:
- 0: Fundamental misconception or no workable approach.
- 1: Service names and polished generalities, no operational sequence.
- 2: Plausible but misses a major failure mode or cannot validate.
- 3: Correct sequence, relevant evidence, safe recovery and trade-offs.
- 4: Precise operational reasoning, anticipates edge cases and proposes tests/controls.

Suggested pass bar: 15/20, with no score below 2 on bookmarks or publication correctness. For independent senior ownership, target 17/20. Calibrate to the role.

<a id="answer-q-aws-glue-vc-001"></a>
## Q-AWS-GLUE-VC-001 — Prove You Personally Owned a Glue Pipeline
[Back to question](#q-aws-glue-vc-001)

**Strong answer:** Reconstructs source/arrival contract → trigger/orchestrator → Glue job definition/runtime → script/dependencies → Catalog/connection → target → downstream hand-off. Separates their own code and decisions from platform-team work. Knows where to retrieve run ID/details, logs/metrics, artifact version, job parameters, worker settings, retry/timeout behavior, source manifest and target reconciliation.

**Probe interpretation**
1. Names a concrete script/module, deployment change, test, operational fix or design decision personally owned.
2. Gives approximate scale, file-size distribution, concurrency, duration, failure rate and freshness objective; distinguishes measured values from estimates.
3. Explains reproduction, root cause, fix, regression test and validation. Honest uncertainty is better than fabricated precision.

**Red flags:** Lists services but cannot reconstruct a run; cannot name Glue runtime/job type; claims team achievements as personal work; has never handled replay, data discrepancy or release regression.

**Score:** 0 no real example; 1 service catalogue; 2 plausible but weak evidence; 3 specific pipeline and incident; 4 clear ownership, telemetry, recovery and learning.

---

<a id="answer-q-aws-glue-vc-002"></a>
## Q-AWS-GLUE-VC-002 — Bookmarks Enabled, Yet Rows Are Missing
[Back to question](#q-aws-glue-vc-002)

**Correct reasoning:** Do not reset state first. Establish source path/table, job name, bookmark setting, run history, script version, transformation context, job.init/job.commit calls, source object metadata/manifests and whether keys are overwritten. Compare source counts/control totals with last known-good output.

For supported S3 sources, bookmarks use object last-modified times to determine which objects to reprocess. State is associated with the job and stateful elements identified by transformation context. Changing a source while retaining its old context can reuse inappropriate state. Mutable/overwritten keys make replay harder; immutable/versioned keys and producer batch manifests are safer.

job.init loads bookmark state; transformation_ctx identifies state for relevant source/transform elements; job.commit persists state changes. This does not make source read, arbitrary S3 writes, Catalog changes, Snowflake and notifications one distributed transaction.

**Follow-up expectations**
1. Candidate explains the three APIs and the failure window between writing output and committing bookmark state. Renaming/changing context or source requires a controlled migration.
2. JDBC bookmarks depend on suitable monotonically ordered bookmark keys and source assumptions. They are not general CDC and do not automatically capture updates/deletes to already-read rows.
3. Safe recovery preserves evidence, determines whether bookmark and sink advanced, backfills into isolated output, validates keys/counts/control totals, deduplicates or merges idempotently, then publishes. Reset only as part of a documented replay plan.

**Red flags:** “Bookmarks guarantee exactly once”; “just reset and rerun”; assumes JDBC bookmarks detect updates/deletes; cannot explain transformation context or commit.

**Score:** 0 false exactly-once model; 1 feature name only; 2 knows lifecycle but misses sink failure; 3 safe diagnosis/replay; 4 handles mutable objects, state migration and reconciliation.

---

<a id="answer-q-aws-glue-vc-003"></a>
## Q-AWS-GLUE-VC-003 — Crawler Changed the Schema and Broke Consumers
[Back to question](#q-aws-glue-vc-003)

**Strong answer:** DynamicFrames represent records with schema flexibility and support Glue-specific transforms/choice-type handling. They can help ingest inconsistent records, but do not replace contracts, validation or quarantine. Conversion to DataFrame is reasonable for Spark SQL/DataFrame APIs and stable typed schemas; ambiguous fields need deliberate resolution/casting.

A crawler infers metadata from discovered data. It is useful for discovery, but inference is not governance. A curated production contract often needs controlled schema ownership and reviewed migration. Additive, breaking, ambiguous-type and malformed-value changes must be treated differently.

**Follow-up expectations**
1. Candidate can explain choice types and resolution while acknowledging DataFrames are often preferable for transformation APIs.
2. Defines ownership across producer contract, landing observation, curated schema and consumer contract; does not blindly delegate to crawler.
3. Uses compatibility rules, versioned/controlled schema, consumer tests, deployment ordering and rollback. Prevents crawler and release automation racing to mutate production metadata.

**Red flags:** crawler guarantees correctness; DynamicFrame is always faster/better; silently casts or drops bad data; cannot protect consumers from breaking changes.

**Score:** 0 no schema model; 1 definitions only; 2 partial contract; 3 controlled evolution; 4 ownership, quarantine and coordinated rollout.

---

<a id="answer-q-aws-glue-vc-004"></a>
## Q-AWS-GLUE-VC-004 — Glue Job Is Green, Dataset Is Wrong
[Back to question](#q-aws-glue-vc-004)

**Strong answer separates three states:**
1. Execution status: the Glue run completed.
2. Data acceptance: explicit quality and domain controls passed.
3. Publication: the complete validated dataset is committed and safe for consumers.

A robust design uses logical batch/run identity, isolated staging output, validation/reconciliation, durable commit marker/manifest or transactional table commit, and idempotent downstream notification. Consumers read only committed batches. Workflows/triggers orchestrate dependencies; they do not make multi-object S3 writes atomic.

DQDL/rulesets can express supported completeness, uniqueness and threshold checks. Domain-specific reconciliation, CDC ordering, cross-system totals or nuanced exception policies may require custom Spark/SQL. Failed gates block publication or quarantine the batch.

For overlapping runs, expect concurrency controls, deterministic batch IDs, lease/lock or transactional commit, idempotent notification and out-of-order policy. Recovery identifies each attempt's files, fences conflicting runs, isolates incomplete output, replays the same logical batch, reconciles counts/keys/totals and publishes once.

**Red flags:** job success means data is correct; consumers list a shared prefix during writes; blind retries; DQ score treated as end-to-end reconciliation.

**Score:** 0 no execution/publication distinction; 1 retries/alerts only; 2 quality checks but no commit boundary; 3 staging/validation/publication; 4 also concurrency and duplicate delivery.

---

<a id="answer-q-aws-glue-vc-005"></a>
## Q-AWS-GLUE-VC-005 — Private JDBC Connection Fails After Deployment
[Back to question](#q-aws-glue-vc-005)

**Strong diagnostic sequence**
- DNS: resolve endpoint from configured VPC/subnet.
- Network: route tables, subnet, security-group ingress/egress, NACL, endpoint reachability, NAT/VPC endpoints, return path and available subnet IPs.
- TLS: trust chain, hostname, protocol and JDBC driver.
- Authentication: rotated secret, username/password or database auth.
- Authorization: database grants, job role, resource policy and KMS key policy/grant.
- Release parity: environment-specific connection properties, subnet/security-group IDs, secret ARN, script/dependency artifact and parameters.

A Glue Connection can hold connection/network properties; it does not grant all IAM, KMS or database privileges. Retrieving a secret and decrypting with a customer-managed key require the relevant IAM and key policies. Never place plaintext secret values in templates, job arguments or logs.

CloudFormation should own repeatable job/role/policy/connection/security/trigger resources. Promote immutable script/dependency artifacts. Console edits create drift. Stack rollback does not rewind bookmarks or undo published data.

**Red flags:** AdministratorAccess as first response; confuses connection with database grants; cannot distinguish timeout/DNS/TLS/auth; stores secrets in templates/logs; assumes infrastructure rollback reverses data state.

**Score:** 0 broad permission fix; 1 generic IAM; 2 partial diagnosis; 3 least-privilege sequence; 4 includes deployment parity, drift and runtime-state separation.

---

## Elimination signals
Not senior-ready for independent Glue ownership if, after neutral clarification, the candidate claims end-to-end exactly-once bookmarks, cannot explain source/context effects, treats job success as dataset publication, has no replay/reconciliation strategy, routinely proposes AdministratorAccess, or cannot identify personal implementation ownership.

One forgotten API name is not decisive. Look for causal reasoning, safe assumptions and willingness to correct a hypothesis.

## Official references
- [Glue bookmarks overview](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html)
- [Bookmarks in Glue scripts](https://docs.aws.amazon.com/glue/latest/dg/programming-etl-connect-bookmarks.html)
- [Glue troubleshooting](https://docs.aws.amazon.com/glue/latest/dg/glue-troubleshooting-errors.html)
- [Glue Data Quality](https://docs.aws.amazon.com/glue/latest/dg/glue-data-quality.html)
- [Glue job properties](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [CloudFormation AWS::Glue::Job](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html)

Verify feature availability against the selected Glue version and Region.
