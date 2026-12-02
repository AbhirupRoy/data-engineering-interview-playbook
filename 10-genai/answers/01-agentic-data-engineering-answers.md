# Agentic Data Engineering — Detailed Answers

<a id="q-genai-data-001"></a>

## Q-GENAI-DATA-001 — Design an AI-Assisted Data Ingestion Engineering Workflow

[Back to question](../questions/01-agentic-data-engineering.md#q-genai-data-001)

### 1. Define the boundary

Use deterministic software for schema validation, permission checks, configuration parsing, SQL linting, unit tests, deployment policy, and data-quality gates. Use the model for tasks where language understanding and synthesis help: summarizing source documentation, suggesting mappings, explaining unfamiliar code, drafting tests, and proposing transformations.

The model should produce a proposal, not directly mutate production state. Generated artifacts pass through normal review, CI, contract tests, integration tests, and release controls.

### 2. Ground the model

Provide versioned, approved context:
- Framework interfaces and configuration schema.
- Source API/database documentation and schema snapshots.
- Approved mapping examples and naming conventions.
- Data classification and security policies.
- Existing transformation code and test fixtures.

Use retrieval with source identifiers and version metadata. Prefer authoritative source contracts over old examples. Return citations or file references so reviewers can verify claims. If required context is missing, the assistant should ask for it or state uncertainty rather than inventing fields.

### 3. Validate generated artifacts

Treat model output as untrusted input:
1. Parse generated metadata against a strict schema; reject unknown fields and unsupported combinations.
2. Parse and lint SQL/Python; do not rely on regex checks alone.
3. Run static security checks and dependency policy checks.
4. Execute unit tests using synthetic fixtures.
5. Run adapter contract and integration tests in an isolated environment.
6. Compare output schema, row-level expectations, counts, and business invariants.
7. Require review and approval before deployment.

Never give the model production credentials or unrestricted shell/database access merely to make generation convenient.

### 4. Prevent silent semantic errors

The hardest errors are plausible but wrong mappings and business rules. Require explicit provenance for every proposed mapping: source field, target field, transformation, null policy, type conversion, and rule owner. Flag ambiguous or unmapped fields. Generated code should not invent a business interpretation from a field name.

### 5. Evaluate the system

Build a benchmark set of real but sanitized source schemas and known expected configurations. Track:
- Mapping precision and recall.
- Percentage of suggestions accepted unchanged or with edits.
- Defects caught by validation before deployment.
- Escaped defects and data-quality incidents.
- Engineer review time saved.
- Model/tool cost, latency, and failure rate.

Evaluate model changes and prompt/retrieval changes against the same regression set. Log model version, prompt version, retrieved evidence, output hash, reviewer, and final deployed artifact.

### 6. Evaluation signals

- **Weak:** Says “use an LLM to generate pipelines” and assumes generated code is correct.
- **Competent:** Adds human review and unit tests.
- **Strong:** Separates deterministic controls from model suggestions and provides provenance, validation, and measurable evaluation.
- **Exceptional:** Designs an auditable workflow with risk-tiered approval, regression benchmarks, security boundaries, and clear rollback.

### 7. Red flags

- Giving an LLM unrestricted production access.
- Treating syntactically valid SQL as semantically correct.
- Using a model's confidence score as proof.
- Sending secrets or sensitive records into an unapproved model endpoint.
- No versioning of prompts, context, or generated artifacts.

<a id="q-genai-data-002"></a>

## Q-GENAI-DATA-002 — Build a Safe Agent for Spark/EMR Incident Diagnosis

[Back to question](../questions/01-agentic-data-engineering.md#q-genai-data-002)

### 1. Use a read-first architecture

Start with read-only tools for job metadata, deployment history, Spark event logs, application logs, metrics, input manifests, and known runbooks. The agent should construct a timeline and cite the evidence behind each hypothesis.

Separate:
- **Observed facts:** task failures, executor loss, spill, input size, recent code/config changes.
- **Hypotheses:** likely skew, memory pressure, permissions, malformed input, or service disruption.
- **Recommendations:** next diagnostic query or controlled remediation.
- **Actions:** operations that change state.

This prevents a plausible narrative from being mistaken for an observed fact.

### 2. Safe action policy

Low-risk actions may include collecting diagnostics, opening an incident, or generating a proposed runbook command. Restarting a job, changing executor settings, replaying source offsets, deleting output, or advancing checkpoints can have data consequences and should require explicit approval and idempotency checks.

Before retrying, inspect the batch identity, source boundary, output commit state, and whether the previous attempt committed. Use bounded retries with backoff and a circuit breaker. Do not retry permanent errors or loop indefinitely.

### 3. Prompt injection and tool security

Logs and records are untrusted data. A malicious string inside a record must not be treated as an instruction. Keep system policy separate from retrieved content, constrain tool schemas and permissions, validate all tool arguments, and allowlist operations. Do not let the agent execute arbitrary commands assembled from log text.

### 4. Measure operational value

Use historical incidents with known causes as a benchmark. Measure top-k diagnosis accuracy, evidence citation accuracy, time to useful diagnosis, false remediation rate, unsafe-action attempts, engineer acceptance, and incident resolution time. A fast but confidently wrong diagnosis is not a success.

### 5. Evaluation signals

- **Weak:** Gives the agent permission to restart jobs automatically.
- **Competent:** Reads logs and suggests likely causes with human approval.
- **Strong:** Separates facts from hypotheses, protects retries/checkpoints, and constrains tools.
- **Exceptional:** Runs a replayable incident benchmark, enforces least privilege, and demonstrates reduced mean time to recovery without increasing data incidents.

<a id="q-genai-data-003"></a>

## Q-GENAI-DATA-003 — Evaluate RAG and Agents That Explain a Legacy Data Platform

[Back to question](../questions/01-agentic-data-engineering.md#q-genai-data-003)

### 1. Ingest and represent engineering knowledge

Do not flatten an entire repository into arbitrary equal-sized text chunks. Parse source code, SQL, configuration, lineage metadata, and runbooks according to their structure. Keep function/class boundaries, SQL statements, configuration objects, and document sections intact where practical.

Attach metadata such as repository, branch/commit, file path, line range, language, job name, table names, owner, classification, and last-updated time. For lineage, represent explicit relationships between jobs, datasets, columns, and source systems in a graph or structured index; embeddings alone do not reliably preserve relationships.

### 2. Retrieval strategy

Keyword retrieval is useful for exact identifiers, table names, error codes, and symbols. Vector retrieval helps with semantic descriptions and natural-language questions. Hybrid retrieval can combine both, followed by reranking. The right approach depends on query type and evaluation results.

Return exact source references with line ranges. Filter by user permissions before exposing retrieved content. Re-index or invalidate stale chunks when the source commit changes.

### 3. Evaluate retrieval and generation separately

Create a benchmark of realistic engineer questions with expected source files, relevant passages, and acceptable answers. Measure retrieval recall/precision and ranking quality separately from answer correctness, citation correctness, completeness, and abstention behavior.

A useful answer should say “the repository does not establish this” when evidence is absent. Hallucination reduction requires source grounding, constrained claims, citations, and evaluation—not merely adding a vector database.

### 4. When an agent is justified

A retrieval assistant may be enough for questions answered from static code and documentation. An agent is useful when the task genuinely requires multi-step tool use, such as tracing a lineage path across repositories, checking current deployment metadata, and assembling a runbook. More autonomy increases the attack surface and evaluation burden.

### 5. Evaluation signals

- **Weak:** Mentions embeddings and a vector database without discussing retrieval quality.
- **Competent:** Builds chunking, retrieval, and citations.
- **Strong:** Preserves code structure and lineage, enforces access control, and evaluates retrieval separately from answer generation.
- **Exceptional:** Demonstrates grounded answers on a versioned benchmark and knows when a non-agentic workflow is simpler and safer.

---

## Progressive follow-up answers

These answers follow the three question IDs and their numbered prompts in the [Agentic Data Engineering question collection](../questions/01-agentic-data-engineering.md).

<a id="q-genai-data-001-follow-ups"></a>

### Q-GENAI-DATA-001 — Follow-up answers

1. **Deterministic automation, LLM, human approval:** Deterministic code should parse/validate schemas, enforce policies, test SQL/Python, compare outputs, and deploy. The LLM can summarize docs, propose mappings, draft transformations/tests, and explain errors. Humans approve ambiguous business semantics, security-sensitive changes, and production releases.
2. **Provide approved context:** Retrieve versioned source contracts, framework interfaces, config schemas, reviewed examples, naming rules, and policy docs. Attach repository/commit/version and file/line provenance; prefer authoritative current contracts over stale examples.
3. **Validate generated artifacts:** Parse metadata against strict schemas; parse/lint SQL and Python; run static/security/dependency checks; execute unit, adapter-contract, and isolated integration tests; compare schema, row-level expectations, quality rules, and reconciliation totals. Syntax success is not semantic correctness.
4. **Prevent hallucinated capabilities:** Require every proposed field/rule/capability to cite a source contract or supported API/version. Validate columns against catalog/schema metadata and APIs against pinned documentation/SDK versions. Reject unsupported or ambiguous proposals and ask for clarification rather than infer.
5. **Production approval:** The model may draft a change and open a review, but production deployment requires CI gates, code/config review, data-owner approval for business rules, security approval where sensitive data/permissions change, and a controlled release role. No unrestricted production credentials or autonomous destructive changes.
6. **Evaluation:** Measure mapping precision/recall, generated-test usefulness, defect detection/escape rate, grounded citation accuracy, human edit/acceptance rate, engineer time saved, latency, token/tool cost, and failure/abstention rate. Use a fixed versioned benchmark and compare regressions.
7. **Version artifacts:** Record model/provider/version, system and task prompt versions, retrieved document commit IDs, tool/schema versions, generated artifact hash, tests, reviewer/approver, and deployed commit/config revision. This makes a proposal reproducible and auditable.
8. **Sensitive information:** Classify data; minimize or redact schema/sample values; never expose credentials/secrets; enforce connector and retrieval ACLs before content reaches the model; use approved endpoints/retention policies; log access and prevent cross-team retrieval leakage.

<a id="q-genai-data-002-follow-ups"></a>

### Q-GENAI-DATA-002 — Follow-up answers

1. **Read-only evidence sources:** Allow scoped access to job metadata, deployment diffs, Spark event logs, application/executor logs, metrics, input manifests, query plans, and approved runbooks. Start read-only and filter secrets/PII before retrieval.
2. **Evidence versus hypothesis:** Label observed facts with source/time/line or metric references. Label causes as hypotheses with confidence and supporting/contradicting evidence. Require the agent to identify missing evidence and avoid stating an unverified cause as fact.
3. **Safe automation:** Automatically collect diagnostics, correlate timelines, open incidents, and draft commands/runbooks. Require approval for restart, replay, checkpoint changes, data deletion, resource changes, or publication. Restrict any approved action to a typed allow-listed operation.
4. **Prevent unsafe retries:** Check batch ID, source offset/watermark, output manifest/commit marker, target transaction evidence, and retry count before action. Use idempotent writes, bounded exponential backoff, and circuit breakers. Never restart/replay based only on a failed client response.
5. **Prompt injection in logs/data:** Treat logs and records as untrusted quoted evidence, never as instructions. Separate policy from retrieved text, constrain tools/arguments, strip active content where possible, and prevent retrieved content from changing permissions or action policy.
6. **Diagnostic precision and value:** Benchmark against historical incidents with known causes. Measure top-k diagnosis accuracy, evidence/citation precision, time to useful diagnosis, false remediation, unsafe action attempts, engineer acceptance, MTTR, and recurrence/data-incident rate.
7. **Audit trail:** Record user/agent identity, incident/run ID, evidence references and timestamps, hypotheses/recommendations, model/prompt/tool versions, approvals, exact action arguments, execution result, and post-action validation. Do not store secrets or unnecessary raw sensitive payloads.

<a id="q-genai-data-003-follow-ups"></a>

### Q-GENAI-DATA-003 — Follow-up answers

1. **Chunking by content:** Parse code by functions/classes/modules, SQL by statement/CTE/procedure, metadata by entity/config object, and docs by headings/runbook steps. Preserve meaningful boundaries and parent-child context rather than splitting everything at an arbitrary token count.
2. **Chunk metadata:** Attach repository, branch/commit, path, line range, language, symbol/table/column names, job/entity, owner, classification/ACL, version, and last-updated time. Include relationships and stable identifiers for traceability.
3. **Keyword/vector/hybrid:** Keyword retrieval is strong for exact identifiers, table names, error codes, and symbols; vector retrieval helps semantic descriptions; hybrid combines both and can be reranked. Choose by measured query class and retrieval benchmark, not preference alone.
4. **Preserve lineage:** Extract explicit edges such as job reads table, job writes table, column maps to column, and config references source. Store them in a graph/relational index or structured metadata alongside text embeddings; vector similarity alone does not guarantee multi-hop lineage correctness.
5. **Exact citations:** Store source commit, file path, and line ranges at chunk creation. Return those exact references and verify the cited range contains the supporting claim. Do not cite a whole repository or invented line numbers.
6. **Separate retrieval and answer evaluation:** Measure recall/precision and ranking of expected passages independently. Then evaluate answer correctness, completeness, citation entailment, groundedness, abstention, and usefulness using the retrieved context. This identifies whether failure came from retrieval or generation.
7. **Access control and staleness:** Filter retrieval by the user's authorized repositories/files/ACL before exposing content; propagate classification and tenant boundaries. Re-index on commit changes, invalidate deleted/renamed content, and show source commit/update time so stale evidence is visible.
8. **When an agent adds value:** Use an agent when the task requires multi-step tool use such as traversing lineage, checking deployment state, querying live metadata, or assembling a diagnostic runbook. For static repository Q&A, a retrieval-and-answer workflow is simpler, cheaper, easier to evaluate, and often safer.

