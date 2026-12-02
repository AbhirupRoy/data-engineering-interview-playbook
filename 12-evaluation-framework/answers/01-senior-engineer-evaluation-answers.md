# Senior Data Engineer Evaluation — Detailed Answers

<a id="q-eval-senior-001"></a>

## Q-EVAL-SENIOR-001 — Demonstrate Independent Engineering Ownership Beyond Tool Familiarity

[Back to question](../questions/01-senior-engineer-evaluation.md#q-eval-senior-001)

### 1. What the interviewer is testing

The candidate's ability to turn an ambiguous engineering problem into a measured, safe, maintainable result. Tool familiarity is supporting evidence, not the outcome. Ask for one project and drill into the candidate's own decisions.

### 2. Evidence sequence

A credible answer should establish:
1. **Context:** data volume, latency/SLA, source and target systems, constraints, team boundaries.
2. **Baseline:** failure rate, runtime, cost, data quality defects, operational toil, or another measurable problem.
3. **Ownership:** the candidate's exact contribution and interfaces with other teams.
4. **Design:** alternatives, assumptions, failure modes, security, and trade-offs.
5. **Implementation:** code, configuration, data contracts, deployment, and migration strategy.
6. **Verification:** unit, integration, contract, performance, and failure-injection tests as appropriate.
7. **Operations:** monitoring, alerts, runbooks, rollback, support ownership, and recovery.
8. **Outcome:** comparable before/after measurements and remaining limitations.

### 3. Suggested scorecard

Score each dimension from 1 to 5 using concrete evidence:

| Dimension | Weight | Strong evidence |
|---|---:|---|
| Distributed processing and performance | 20% | Explains execution, skew, shuffle, memory, and measured tuning |
| Python/software engineering | 15% | Clear interfaces, tests, packaging, reliability, and maintainability |
| Cloud/platform operations | 15% | Understands IAM, networking, compute, observability, and cost |
| Storage, formats, and table semantics | 15% | Explains schema, transactions, file layout, and interoperability |
| Architecture and ingestion correctness | 15% | Idempotency, checkpoints, CDC ordering, reconciliation, recovery |
| GenAI/automation judgment | 10% | Grounding, evaluation, approval boundaries, and safe tool use |
| Ownership and communication | 10% | Personal contribution, trade-offs, incident learning, measurable results |

Calculate a weighted score consistently. Do not let a high score in one area compensate for inability to implement or debug the core role's essential work.

Suggested interpretation:
- **85–100:** exceptional; can lead complex engineering and raise team standards.
- **75–84:** strong senior engineer; independently delivers and operates substantial work.
- **65–74:** capable, but has identifiable gaps requiring support.
- **50–64:** needs substantial guidance for senior-level ownership.
- **Below 50:** insufficient evidence for the role.

Treat the score bands as a calibration aid, not a scientifically validated predictor. Calibrate against role expectations and interviewer evidence.

### 4. Practical qualification gate

Require at least one practical exercise: coding, SQL, Spark debugging, or architecture with failure scenarios. A candidate who speaks fluently but cannot reason through a small implementation should not pass solely on verbal confidence.

Useful high-signal scenarios include:
- Optimize a multi-terabyte Spark workload while preserving SLA and correctness.
- Design a metadata-driven ingestion framework for many heterogeneous sources.
- Diagnose a large Delta MERGE and prove replay safety.
- Design an agent that diagnoses production failures without unsafe autonomous actions.
- Reconcile a large source/target discrepancy and explain how to isolate missing records.

### 5. Red flags

- Cannot distinguish personal work from team accomplishments.
- Uses only tool names and generic architecture diagrams.
- Cannot explain a failure they personally investigated.
- Reports percentage improvements without baseline, measurement method, or workload context.
- Claims exactly-once behavior without describing source, processing, and sink boundaries.
- Uses GenAI-generated code without being able to explain or test it.
- Blames other teams without describing the evidence or collaboration used to resolve the issue.

### 6. Interviewer discipline

Ask consistent core questions across candidates, then adapt follow-ups to their answers. Give candidates room to use a justified alternative design. Record evidence and uncertainty separately; do not convert confidence, accent, or presentation style into a technical score.

A strong hire is someone who can explain, implement, validate, troubleshoot, and own what they build—not merely name the tools used.

---

## Progressive follow-up answers

These answers follow the numbered prompts in the [senior engineer evaluation question](../questions/01-senior-engineer-evaluation.md).

<a id="q-eval-senior-001-follow-ups"></a>

### Q-EVAL-SENIOR-001 — Follow-up answers

1. **Baseline problem:** Quantify the original symptom using workload size, runtime, failure rate, freshness, cost, incident volume, or manual effort. Explain how the metric was collected and why it represented the business problem.
2. **Personal decisions:** Separate decisions personally made from team/platform defaults. Explain alternatives, constraints, rejected options, and the evidence/trade-offs behind the final choice.
3. **Hardest failure:** Describe a reproducible failure with trigger, expected/actual behavior, logs/metrics, root-cause evidence, and a regression test. Avoid a story that ends at "we increased resources."
4. **Proof of safety:** Identify unit/contract/integration tests, data-quality/reconciliation checks, rollout gates, monitoring, rollback, and failure-injection evidence. Explain what each proves and what remains untested.
5. **Performance, reliability, cost:** Compare before/after using the same or normalized workload and data snapshot. Report runtime, throughput, error rate, freshness, resource/credit cost, retries, and correctness; disclose measurement window and trade-offs.
6. **Decision that failed:** Own a concrete decision, explain the assumption that proved wrong, how it was detected, its impact, corrective action, and what guardrail or decision process changed.
7. **GenAI verification:** State what was delegated (drafting, explanation, tests, etc.), what was not delegated (business semantics, access, production approval), and how generated output was independently checked against source docs, code, tests, and runtime behavior.
8. **First 30/60/90 days:** First 30: understand architecture, owners, SLAs, data flows, incidents, access and release process. By 60: baseline reliability/cost/freshness, identify high-risk pipelines, validate top failure modes and quick wins. By 90: propose prioritized roadmap with owners, measurable outcomes, and a small safely delivered improvement. Adapt to team context rather than impose a generic rewrite.

