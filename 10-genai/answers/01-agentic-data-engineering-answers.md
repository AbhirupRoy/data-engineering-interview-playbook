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
