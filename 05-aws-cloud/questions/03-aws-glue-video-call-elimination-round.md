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

**Interviewer-only section.** Do not share this section with candidates during the interview. Score observable reasoning, not exact wording. A strong senior engineer may ask clarifying questions, state assumptions and explain what evidence would confirm a hypothesis.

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

**Expected answer:** Reconstruct source/arrival contract → trigger/orchestrator → Glue job type and runtime → script/dependencies → Catalog/connection → target → downstream hand-off. Explain deployment, run identification, monitoring and correctness checks. Separate personal implementation decisions from platform-team responsibilities.

**Answers to the probes**
1. **Personal ownership:** Name a concrete script/module, configuration, deployment change, test, incident fix or design decision. Explain the trade-off and what you personally changed. “I led the team” without an artifact or decision is not evidence.
2. **Workload and measurements:** Give approximate input bytes, file/object count and size distribution, records, worker type/count, concurrency, duration, retries, output volume and freshness objective. Distinguish measured Glue/CloudWatch metrics from estimates. Explain why the capacity was adequate.
3. **Incident and validation:** Reconstruct symptom → first evidence → hypothesis → test → root cause → change → regression protection. Identify the run ID, logs/metrics, source manifest/control totals and target reconciliation used to prove recovery.

**Red flags:** Lists services but cannot reconstruct a real run; cannot identify personal contribution; invents precise metrics; has no failure, replay or release-regression example.

**Score:** 0 no credible example; 1 service catalogue; 2 plausible but weak evidence; 3 specific pipeline and incident; 4 clear ownership, telemetry, recovery and learning.

---

<a id="answer-q-aws-glue-vc-002"></a>
## Q-AWS-GLUE-VC-002 — Bookmarks Enabled, Yet Rows Are Missing
[Back to question](#q-aws-glue-vc-002)

**Expected first-five-check sequence**
1. **Establish the run:** job name, run ID/attempt, script and job-parameter version, bookmark option, source type/path/table and last known-good run.
2. **Check bookmark lifecycle:** confirm job.init() is called, the run reached job.commit(), and inspect success/failure history. A green job alone does not prove the sink contains a complete batch.
3. **Compare source identity and transformation context:** inspect transformation_ctx for each stateful source/transform. The scenario changes the source prefix but retains the old context; this can reuse old bookmark state and skip data.
4. **Inspect source change semantics:** for S3, compare object keys, last-modified times, manifests and producer behavior. Overwriting an existing key is not the same as publishing an immutable new object. For JDBC, inspect bookmark keys, ordering and source-side updates/deletes.
5. **Reconcile the sink:** compare source manifest/counts/control totals with output files/rows and the last committed batch. Determine whether output was written before bookmark state was committed, or bookmark state advanced while downstream publication failed.

job.init() loads bookmark state. transformation_ctx identifies state for a source/transform element. job.commit() saves bookmark state changes; AWS documents bookmark state elements as saved atomically at commit. That atomic bookmark-state save is **not** a distributed transaction covering arbitrary S3 output, Catalog changes, Snowflake writes and notifications.

For supported S3 sources, bookmarks use object last-modified timestamps. Modified objects can be reprocessed. Immutable/versioned object keys and producer batch manifests make replay safer. For JDBC, bookmarks compare configured key columns against saved values. Keys must meet documented monotonicity requirements; bookmarks are incremental-read tracking, not general CDC, and do not automatically detect updates/deletes to rows already read.

**Answers to the probes**
1. Explain the lifecycle above, including the failure window between writing output and committing bookmark state. Do not claim sink and bookmark commit are one transaction.
2. JDBC requires suitable bookmark key columns and source assumptions. A monotonically increasing key can find later inserts; it does not by itself detect an update to an older key or a delete. Use CDC/change tracking or a source-side update strategy when those changes matter.
3. Do not reset immediately. Preserve evidence; isolate the logical batch; plan a controlled rewind/reset only if necessary; backfill into separate output; deduplicate/merge idempotently; reconcile keys, counts and totals; publish only after validation. Explain how duplicates are prevented if the prior sink write partly succeeded.

**Red flags:** “Bookmarks guarantee end-to-end exactly once”; “just reset and rerun”; assumes JDBC bookmarks capture updates/deletes; cannot explain the source/context failure.

**Score:** 0 false exactly-once model; 1 feature name only; 2 knows lifecycle but misses sink failure; 3 safe diagnosis/replay; 4 handles mutable objects, state migration and reconciliation.

---

<a id="answer-q-aws-glue-vc-003"></a>
## Q-AWS-GLUE-VC-003 — Crawler Changed the Schema and Broke Consumers
[Back to question](#q-aws-glue-vc-003)

**Expected answer:** Separate schema discovery from schema governance. A crawler infers Catalog metadata from discovered data; inference is useful for discovery but should not silently redefine a curated consumer contract. Classify changes as additive nullable field, incompatible physical-type change, malformed value or producer contract violation. Quarantine malformed records rather than silently dropping/casting them.

**Answers to the probes**
1. **DynamicFrame vs DataFrame:** DynamicFrames can represent inconsistent records and choice types and provide Glue-specific transforms. Use ResolveChoice/explicit mapping to resolve ambiguous types deliberately. Resolve choice types before conversion, either with ResolveChoice or the ResolveOption list accepted by toDF(); then use DataFrame casts/validation or an explicitly supplied schema at the reader boundary where appropriate. toDF() options resolve DynamicFrame choice types; they are not CSV/JSON reader options. Neither abstraction validates business meaning or protects consumers from incompatible changes automatically.
2. **Crawler vs owned schema:** Use crawlers for discovery, landing-zone metadata or controlled exploration. For curated tables, define an owner, compatibility policy, schema version/change review and deployment process. Do not let a scheduled crawler race with production schema deployment and overwrite a contract.
3. **Safe rollout:** Publish a compatible additive change first where possible; otherwise version the contract/table or create a migration view/table. Validate old and new consumers, deploy in controlled order, monitor adoption and retain rollback. Keep malformed records in quarantine with reason and source identity.

**Red flags:** “Crawler guarantees the correct schema”; DynamicFrame is always faster/better; silently casts/drops malformed values; no consumer compatibility or rollout strategy.

**Score:** 0 no schema model; 1 definitions only; 2 partial contract; 3 controlled evolution; 4 ownership, quarantine and coordinated rollout.

---

<a id="answer-q-aws-glue-vc-004"></a>
## Q-AWS-GLUE-VC-004 — Glue Job Is Green, Dataset Is Wrong
[Back to question](#q-aws-glue-vc-004)

**Expected answer:** Separate three states: (1) execution — the Glue run completed; (2) data acceptance — quality rules and domain reconciliations passed; (3) publication — a complete validated logical batch is committed and safe for consumers.

Use a deterministic batch ID, isolated staging output, validation and a durable publication boundary such as a manifest/commit marker or transactional table commit. Consumers must read only committed batches, not list a prefix while files are being written. A multi-object S3 write is not one atomic dataset transaction.

**Answers to the probes**
1. **Execution vs quality vs publication:** successful run status establishes execution only. A DQ ruleset result establishes only the checks actually evaluated. Publication requires a complete batch, successful reconciliation and a durable commit/manifest that downstream readers honor.
2. **DQDL vs domain reconciliation:** DQDL can express checks such as IsComplete, IsUnique, RowCount, ColumnValues and supported ReferentialIntegrity rules. Use custom Spark/SQL or source-target reconciliation for domain totals, CDC sequence/order rules, cross-system balance checks, complex conditional expectations and completeness against an external producer manifest. Explain thresholds and why a passing percentage may still permit unacceptable missing records.
3. **Overlap and duplicate notification:** use a stable logical batch ID, concurrency/fencing (for example a configured job concurrency limit plus durable batch-level coordination where needed), idempotent writes and idempotent notification/consumer handling. Glue Workflows and triggers orchestrate dependencies; they are not a distributed lock or multi-file transaction. A retry must detect an already committed batch and must not publish it twice.

**Recovery:** Identify files from each attempt, fence concurrent attempts, isolate incomplete output, replay the same logical batch idempotently, reconcile counts/keys/totals, write the commit marker once, then notify downstream. Do not delete or overwrite shared output blindly.

**Red flags:** job success means data is correct; consumers list a shared prefix during writes; blind retries; DQ score treated as end-to-end reconciliation; no concurrency or duplicate-delivery design.

**Score:** 0 no execution/publication distinction; 1 retries/alerts only; 2 quality checks but no commit boundary; 3 staging/validation/publication; 4 also concurrency and duplicate delivery.

---

<a id="answer-q-aws-glue-vc-005"></a>
## Q-AWS-GLUE-VC-005 — Private JDBC Connection Fails After Deployment
[Back to question](#q-aws-glue-vc-005)

**Expected diagnostic sequence**
- **DNS:** resolve the database endpoint using the VPC DNS configuration.
- **Network:** verify VPC/subnet, route tables, security-group egress and database ingress, NACLs, return path, peering/TGW if relevant, and available subnet IP capacity. Glue creates ENIs in the configured subnet; IP exhaustion can prevent job networking. Also verify the Glue ENI security group has the required self-referencing inbound ALL TCP rule for driver/executor communication, scoped to that same security group rather than the world.
- **AWS service access:** if the job needs S3 from a private subnet, verify the required VPC endpoint or NAT path. Check Secrets Manager/KMS endpoint or NAT access as appropriate.
- **TLS/driver:** verify hostname/certificate trust, protocol compatibility, JDBC driver version and connection properties.
- **Authentication/authorization:** check secret rotation/retrieval, database login, grants, IAM role and KMS key policy.
- **Deployment parity:** compare environment-specific connection properties, subnet/security-group IDs, secret ARN, artifact version and job parameters.

**Answers to the probes**
1. Use error shape and evidence to isolate DNS resolution, connection timeout/refusal, TLS handshake/certificate, authentication failure and database authorization. Do not respond to every failure by opening all ports or granting broad permissions.
2. The **Glue job execution role** needs permission to retrieve the secret (for example, secretsmanager:GetSecretValue) and, when a customer-managed KMS key is used, permission to decrypt with that key (for example, kms:Decrypt), subject to the key policy/grant and any secret resource policy. The database credential separately needs appropriate database grants. A Glue Connection supplies connection/network properties such as VPC, subnet, security groups and JDBC details; it does not itself grant IAM, KMS or database privileges.
3. Manage repeatable jobs, roles/policies, connections, networking and triggers in CloudFormation. Keep secret values out of templates, job arguments and logs; reference a secret. Promote immutable script/dependency artifacts and detect console drift. CloudFormation rollback does not rewind bookmark state or undo data already written/published.

**Red flags:** AdministratorAccess as first response; confuses Glue Connection with database grants; cannot distinguish timeout/DNS/TLS/auth; stores plaintext secrets; assumes infrastructure rollback reverses runtime/data state.

**Score:** 0 broad permission fix; 1 generic IAM; 2 partial diagnosis; 3 least-privilege sequence; 4 includes deployment parity, drift and runtime-state separation.

---

## Elimination signals
Not senior-ready for independent Glue ownership if, after neutral clarification, the candidate claims end-to-end exactly-once bookmarks, cannot explain source/context effects, treats job success as dataset publication, has no replay/reconciliation strategy, routinely proposes AdministratorAccess, or cannot identify personal implementation ownership.

One forgotten API name is not decisive. Look for causal reasoning, safe assumptions and willingness to correct a hypothesis.

## Official references
- [Glue bookmarks overview and state behavior](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html)
- [Bookmarks in Glue scripts and transformation context](https://docs.aws.amazon.com/glue/latest/dg/programming-etl-connect-bookmarks.html)
- [Glue DynamicFrame toDF and ResolveOption behavior](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-api-crawler-pyspark-extensions-dynamic-frame.html)
- [Glue Data Quality](https://docs.aws.amazon.com/glue/latest/dg/glue-data-quality.html)
- [DQDL rule reference](https://docs.aws.amazon.com/glue/latest/dg/dqdl.html)
- [DQDL ReferentialIntegrity rule](https://docs.aws.amazon.com/glue/latest/dg/dqdl-rule-types-ReferentialIntegrity.html)
- [Glue network access to data stores](https://docs.aws.amazon.com/glue/latest/dg/start-connecting.html)
- [Troubleshooting Glue connection issues and self-referencing security groups](https://docs.aws.amazon.com/glue/latest/dg/troubleshooting-connection.html)
- [DynamicFrame toDF and ResolveOption behavior](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-api-crawler-pyspark-extensions-dynamic-frame.html)
- [Glue job properties](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [CloudFormation AWS::Glue::Job](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-job.html)

Verify feature availability against the selected Glue version and Region.