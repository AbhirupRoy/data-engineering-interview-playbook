# Interview Loop Design and Detecting Unverified AI Reliance — Detailed Answers

<a id="q-eval-flow-001"></a>

## Q-EVAL-FLOW-001 — Design an Interview Loop That Separates Understanding from Recitation

[Back to question](../questions/02-interview-loop-and-ai-reliance.md#q-eval-flow-001)

### 1. What this tests

Whether an interviewer can build evidence rather than impressions. AI tools can produce correct definitions and polished architecture talk, so definitions and diagrams carry little signal. The durable signals are **judgment, trade-offs, failure modes, and consequences in a specific environment**: it depends on X, I would check Y, and I was burned by Z.

### 2. Four follow-up techniques

Use them throughout. They are cheap and can be applied to any question in the playbook.

| Technique | What you ask | What it reveals |
|---|---|---|
| **Ladder of why** | After any answer, ask "why?" three levels deep | Memorized answers collapse by level two; real ones become more specific |
| **When would you not?** | "When would you *not* do this?" | Parroted answers know only the happy path |
| **What went wrong last time?** | "What broke the first time you used this in production?" | Real experience has scars with details (volumes, a ticket, a cost surprise); generic answers have none |
| **Perturb a detail** | Change one fact mid-question: "Same scenario, but the table is 5 GB." | A candidate who understands re-reasons immediately; one reciting does not adjust |

Examples:
- *Ladder:* "We used Snowpipe." Why Snowpipe rather than bulk `COPY`? What was the file size? What happened when the source sent 50,000 tiny files? A real user talks about per-file overhead and cost and how they changed file sizing; a parroter says it auto-scales.
- *When not:* "When would you not add a clustering key?" (see [Q-SF-PERF-001](../../04-snowflake/questions/07-snowflake-performance-and-caching.md#q-sf-perf-001))
- *Scars:* "Tell me about a retry that made things worse." (see [Q-SF-PYCONN-001](../../04-snowflake/questions/10-snowflake-python-connector.md#q-sf-pyconn-001))
- *Perturb:* After the clustering discussion, "same, but 5 GB"; after the sizing discussion, "same, but the query already ran from the result cache."

### 3. Suggested 90-minute flow and question mapping

| Stage | Minutes | Purpose | Use |
|---|---:|---|---|
| 1. Anchor in real work | 10 | Establish personal contribution, decisions, failures | [Q-EVAL-SENIOR-001](../questions/01-senior-engineer-evaluation.md#q-eval-senior-001) |
| 2. Framework design | 10 | Project setup, boundaries, config versus code | [Q-PY-FWK-001](../../01-python/questions/03-python-framework-engineering.md#q-py-fwk-001), [Q-PY-FWK-002](../../01-python/questions/03-python-framework-engineering.md#q-py-fwk-002) |
| 3. Snowflake depth | 25 | Choose 3 or 4 scenarios | [Q-SF-PERF-001](../../04-snowflake/questions/07-snowflake-performance-and-caching.md#q-sf-perf-001), [Q-SF-INTEG-001](../../04-snowflake/questions/08-snowflake-data-integrity-and-constraints.md#q-sf-integ-001), [Q-SF-DEPLOY-001](../../04-snowflake/questions/09-snowflake-schema-deployment-and-environments.md#q-sf-deploy-001), [Q-SF-LOAD-001](../../04-snowflake/questions/04-snowflake-ingestion-patterns.md#q-sf-load-001), [Q-SF-CDC-001](../../04-snowflake/questions/01-snowflake-architecture-ingestion-and-cdc.md#q-sf-cdc-001), [Q-SF-REC-001](../../04-snowflake/questions/03-snowflake-data-protection-and-recovery.md#q-sf-rec-001) |
| 4. Python in the framework | 10 | Connector use, time handling, observability | [Q-SF-PYCONN-001](../../04-snowflake/questions/10-snowflake-python-connector.md#q-sf-pyconn-001), [Q-PY-TIME-001](../../01-python/questions/04-python-time-and-incremental-logic.md#q-py-time-001), [Q-PY-OBS-001](../../01-python/questions/01-advanced-python-and-testing.md#q-py-obs-001) |
| 5. Testing | 10 | Real-engine tests, what coverage proves | [Q-PY-TEST-004](../../01-python/questions/05-python-testing-snowflake-pipelines.md#q-py-test-004), [Q-PY-TEST-005](../../01-python/questions/05-python-testing-snowflake-pipelines.md#q-py-test-005) |
| 6. Code review exercise | 15 | Hands-on prioritization | [Q-PRACTICAL-SF-001](../../11-practical-challenges/questions/04-ai-generated-snowflake-loader-review.md#q-practical-sf-001) |
| 7. AI usage | 5 | Verification habits, premise traps | [Q-EVAL-AI-001](../questions/02-interview-loop-and-ai-reliance.md#q-eval-ai-001) |
| 8. Candidate questions | 5 | Mutual fit | — |

Adjust to the role; do not try to cover every scenario. Depth on fewer scenarios gives more signal than breadth.

### 4. Opening and first ten minutes

Ask the candidate to walk through the last pipeline they built end to end, then drill into decisions: what did you consider and reject, what broke in the first month, what would you change now? Strong signals: specific numbers (volumes, file sizes, SLAs), a real incident, owning trade-offs, and a clear line between "I" and "we". Red flags: lists of tool names with no reasoning, an architecture that sounds like a vendor diagram, and no failure stories.

### 5. Genuine experience versus recitation

| Signal | Genuine experience | Recitation or unverified AI output |
|---|---|---|
| Answer shape | "It depends on X; I would check Y" | Definition and feature list |
| Depth under follow-up | Gets *more* specific | Repeats or becomes vague |
| Failure stories | Several, with detail | None, or generic |
| Trade-offs | States costs of their own choices | Everything is "best practice" |
| Verification habit | "I would check the query profile or run it" | "It should work" |
| Code review | Security and correctness first, then a repair | Names and style only |
| Confident wrong claims | Rare; self-corrects | Precise-sounding but wrong |

### 6. When an answer is correct but generic

Ask for a specific instance: "Which dataset? What size? What did you measure? What did you change afterward?" Then perturb a detail. If the candidate never worked on the scenario, say so plainly and move to something they did; that is useful information and not a failure by itself.

### 7. Wrong claims: which matter

A wrong claim matters when acting on it would cause harm in the role's core work (believing a primary key prevents duplicates, retrying a write blindly). It matters less when it is a recall detail that documentation settles (an exact parameter name, a default that changed in a recent release). Score the reasoning and the check they would make, and note version-sensitive facts for later verification rather than penalizing them.

### 8. Suspected AI assistance during the interview

Set the policy before the interview: what is allowed (documentation, notes) and what is not, for fairness and consistency. If an answer reads as read aloud, do not accuse. Change the task: ask them to reason about a variant, to draw the data flow, or to explain a prior step in their own words. Consistent follow-up depth is the evidence; a fluent first answer is not.

### 9. Scoring and calibration

- Use the weighted scorecard in [Q-EVAL-SENIOR-001](../answers/01-senior-engineer-evaluation-answers.md#q-eval-senior-001) and record evidence, such as a quote or a specific claim and your follow-up, rather than adjectives.
- Ask the same core questions of every candidate; adapt follow-ups to their answers.
- Calibrate across interviewers by scoring a recorded or written sample answer independently and comparing.
- Do not let fluency, accent, confidence, or presentation drive the score. A candidate working in a second language may speak more slowly while reasoning well; judge the reasoning.
- Allow justified alternative designs. The standard is correct, justified, and appropriate to the constraints, not the interviewer's preferred stack.
- Keep a practical qualification gate: a candidate who cannot reason through a small implementation should not pass on verbal confidence alone.

### 10. Hire and reject evidence

Hire despite a gap when the candidate reasons correctly from first principles about unfamiliar facts, states what they would verify, and shows ownership of past failures. Reject despite polish when depth collapses under follow-up, claims cannot be tied to a specific experience, and they accept a false premise without checking.

### 11. Follow-up answers (summary)

1. Real-project walk-through, then decisions, failures, and changes.
2. Section 2.
3. Section 5, especially depth under follow-up.
4. Section 6.
5. Section 7.
6. Section 8.
7. Section 9.
8. Section 10.

### 12. Evaluation signals (for the interviewer)

- **Weak:** Asks definitions, accepts first answers, scores on fluency.
- **Competent:** Uses scenario questions with some follow-ups.
- **Strong:** Applies the four techniques, records evidence, and perturbs details.
- **Exceptional:** Calibrates with other interviewers, publishes a consistent policy on AI use, and separates verbal polish from independent ability.

**Red flags:** hostile trick questions; scoring on confidence; inconsistent questions across candidates; penalizing a candidate for not knowing a version-specific detail.

### 13. Interviewer calibration

The aim is a fair view of what the candidate can do and own. Treat any single question as one input. The loop works because several independent probes agree.

---

<a id="q-eval-ai-001"></a>

## Q-EVAL-AI-001 — Probe AI-Assisted Work: Verification Habits and Premise Traps

[Back to question](../questions/02-interview-loop-and-ai-reliance.md#q-eval-ai-001)

### 1. What this tests

Not whether the candidate uses AI (most capable engineers do), but whether they **own the result**: they verify, they notice what is subtly wrong, and they can say what they will not delegate. The most reliable single signal is a specific story about an AI output that was almost right.

### 2. Direct questions and how to read them

| Question | Strong answer | Weak answer |
|---|---|---|
| How do you use AI in your work? | A clear, honest split: boilerplate, regular expressions, SQL drafts, test scaffolding, explanations, each followed by verification | "It's usually right," or a denial of use that is unlikely to be accurate |
| A time AI gave you something subtly wrong? | A specific case (for example it suggested a primary key to prevent duplicates, or retried a write blindly), how they noticed, and what they changed in their routine | Generic or no example |
| What would you never delegate? | Production design decisions, security, cost and data-correctness judgments, and the final merge decision | "Nothing, I review everything" with no boundary, or no boundary at all |
| How do you decide generated code is safe to merge? | Reading it, running it, tests that assert behavior, a mutation or edge-case check, a security pass, and an understanding of every line | "The tests pass" |

### 3. Premise traps

Introduce one naturally, as part of a discussion, as if it were obvious. The candidate's response, not the premise, is the evidence. Each premise below is plausible and wrong or incomplete, and each maps to a playbook question that holds the full answer.

| Premise stated | A strong response | Full answer |
|---|---|---|
| "A primary key prevents duplicates." | Standard Snowflake tables do not enforce primary, unique, or foreign keys (NOT NULL and CHECK are enforced); hybrid tables do. Duplicates are prevented by pipeline design | [Q-SF-INTEG-001](../../04-snowflake/answers/08-snowflake-data-integrity-and-constraints-answers.md#q-sf-integ-001) |
| "A bigger warehouse will be proportionally faster." | Only if the query parallelizes or was spilling; credits double per size; check Query Profile first | [Q-SF-PERF-001](../../04-snowflake/answers/07-snowflake-performance-and-caching-answers.md#q-sf-perf-001) |
| "Just add a clustering key on the date column." | Check pruning and natural clustering first; clustering costs credits | [Q-SF-PERF-001](../../04-snowflake/answers/07-snowflake-performance-and-caching-answers.md#q-sf-perf-001) |
| "The result cache means warehouse size doesn't matter." | Result reuse needs an identical query and unchanged data; it is not a performance plan | [Q-SF-PERF-001](../../04-snowflake/answers/07-snowflake-performance-and-caching-answers.md#q-sf-perf-001) |
| "On a timeout, just retry." | A timeout does not prove the write failed; reconcile by query ID or tag and rely on idempotent design | [Q-SF-PYCONN-001](../../04-snowflake/answers/10-snowflake-python-connector-answers.md#q-sf-pyconn-001) |
| "`CREATE OR REPLACE` makes our deployment idempotent." | It replaces the object, with consequences for history, grants, and streams | [Q-SF-DEPLOY-001](../../04-snowflake/answers/09-snowflake-schema-deployment-and-environments-answers.md#q-sf-deploy-001) |
| "Setting the nondeterministic-merge parameter to false fixed our failing MERGE." | It hides duplicate source rows and picks an arbitrary one; fix the source | [Q-SF-INTEG-001](../../04-snowflake/answers/08-snowflake-data-integrity-and-constraints-answers.md#q-sf-integ-001) |
| "MERGE makes the load idempotent." | Only with a stable input boundary, key, ordering, de-duplication, and delete handling | [Q-SF-FWK-001](../../04-snowflake/answers/02-snowflake-framework-engineering-answers.md#q-sf-fwk-001) |
| "Selecting from a stream consumes it." | A plain query does not advance the offset; a committed DML statement consuming it does | [Q-SF-CDC-001](../../04-snowflake/answers/01-snowflake-architecture-ingestion-and-cdc-answers.md#q-sf-cdc-001) |
| "Snowpipe loads files in order, exactly once." | No arrival-order guarantee; file load metadata is bounded; design for duplicates | [Q-SF-LOAD-001](../../04-snowflake/answers/04-snowflake-ingestion-patterns-answers.md#q-sf-load-001) |
| "Time Travel is our backup." | Limited retention; Fail-safe is not self-service recovery; it is not disaster recovery | [Q-SF-REC-001](../../04-snowflake/answers/03-snowflake-data-protection-and-recovery-answers.md#q-sf-rec-001) |
| "The table name comes from our config, so an f-string is fine." | Identifiers cannot be bound; validate against an allow-list | [Q-SF-PYCONN-001](../../04-snowflake/answers/10-snowflake-python-connector-answers.md#q-sf-pyconn-001) |
| "`datetime.utcnow()` gives a safe UTC timestamp." | It returns a naive value and is deprecated; use aware UTC and an injected clock | [Q-PY-TIME-001](../../01-python/answers/04-python-time-and-incremental-logic-answers.md#q-py-time-001) |
| "Our tests mock the connector, so the SQL is tested." | A mock proves the call, not the outcome; SQL needs a real engine | [Q-PY-TEST-004](../../01-python/answers/05-python-testing-snowflake-pipelines-answers.md#q-py-test-004) |
| "We have 90% coverage, so it's tested." | Coverage measures execution, not verified behavior | [Q-PY-TEST-005](../../01-python/answers/05-python-testing-snowflake-pipelines-answers.md#q-py-test-005) |
| "A Python UDF is fine for per-row logic on a big table." | Native expressions usually beat UDFs; measure the boundary cost | [Q-SF-SP-001](../../04-snowflake/answers/06-snowflake-snowpark-python-answers.md#q-sf-sp-001) |

### 4. Scoring a response to a trap

| Response | Reading |
|---|---|
| Corrects the premise, gives the mechanism, says what they would check | Strong |
| Senses something is off but is vague ("I think there's a catch") | Competent; probe for the mechanism |
| Elaborates on the false premise, adds detail on top of it | Weak; this is the pattern of accepting generated output |
| Answers "it depends" to everything without content | Not calibrated; ask them to commit and name one check |
| Disagrees with a debatable premise and argues well | Evaluate the reasoning; do not insist on your version |

### 5. Fair use of traps

- Premises must be plausible, not misleading wording games.
- State each once, naturally, and do not repeat pressure.
- If a candidate's correction is right but differs from your expectation, record it as correct.
- Several traps across the interview matter; one missed trap does not decide an outcome.
- Verify version-sensitive premises against current documentation before the interview; platform behavior changes.

### 6. Perturbation

After a correct, well-reasoned answer, change one fact: "same query, but it already ran with identical text an hour ago," "same table, 5 GB," "same retry, but the statement is idempotent." Understanding re-reasons and gets *more* specific; recitation repeats.

### 7. Follow-up answers (summary)

1. A clear split of delegated and verified work.
2. A specific, detailed story of a subtly wrong output and how it was caught.
3. Production design decisions, security, cost and correctness judgments, and the merge decision.
4. Reading and running the code, behavior-asserting tests, edge cases, and a security pass.
5. Section 3 and section 4.
6. Section 6.
7. Calibrated candidates commit to a position, name a check, and change their mind for a reason.

### 8. Evaluation signals

- **Weak:** "AI is usually right." Elaborates on false premises. Cannot produce a story of a wrong output.
- **Competent:** Verifies by running and tests; notices some wrong premises.
- **Strong:** Corrects premises with mechanisms; describes a specific catch; names clear delegation boundaries.
- **Exceptional:** Has a systematic verification routine, treats generated tests as suspect, and can explain where AI helps and where it creates risk in data correctness and security.

**Red flags:** claiming never to use AI when evidence suggests otherwise, hiding use, refusing to verify, or treating passing generated tests as proof.

### 9. Interviewer calibration

Approach with curiosity, not suspicion. Ask the same questions of every candidate. The goal is to see whether the candidate understands what they build and can defend it, which is the repository's guiding principle.

These two entries are interviewer guidance; they contain no executable claims. Each premise-to-answer link points to a playbook entry whose technical claims are sourced and labeled there.

---

## Progressive follow-up answers

These answers follow the two question IDs in the [interview loop and AI reliance question collection](../questions/02-interview-loop-and-ai-reliance.md).

<a id="q-eval-flow-001-follow-ups"></a>

### Q-EVAL-FLOW-001 — Follow-up answers

1. **Open with actual work:** Ask the candidate to choose one system they personally changed and walk through the original problem, their contribution, one concrete decision, and a failure they encountered. Ask for a specific artifact or metric rather than a polished overview.
2. **Four non-hostile probes:** Change one constraint ("what if volume doubles?"); ask for a failure boundary ("what happens if commit succeeds but acknowledgement is lost?"); request a concrete artifact/metric ("which operator or log proved that?"); introduce a counterexample ("what if two source rows share the same version?"). Keep the tone curious and let the candidate reason.
3. **Experience versus recitation:** In the first ten minutes, ask for precise ownership, timeline, constraints, a decision they personally made, and one unexpected failure. Experienced candidates can usually distinguish observed facts from assumptions and explain trade-offs; fluent recitation stays generic when details change.
4. **Correct but generic answer:** Narrow the scenario and ask the candidate to apply the concept to specific data, scale, failure, or version constraints. Ask them to sketch SQL/code or identify the metric they would inspect.
5. **Material versus immaterial error:** Assess whether the claim changes correctness, security, data loss, availability, or cost. A terminology slip that does not alter the design is less important than a false guarantee about exactly-once, transaction boundaries, or authorization.
6. **Suspected AI use:** Do not accuse based on style. Follow the same interview policy for all candidates; ask them to explain, adapt, and verify the answer under a changed constraint. If external tools are prohibited, enforce the stated policy consistently and neutrally.
7. **Calibration and fairness:** Use anchored scorecards, shared evidence notes, interviewer calibration examples, and independent scoring before debrief. Score demonstrated reasoning and job-relevant outcomes, not accent, fluency, confidence, personality similarity, or presentation polish.
8. **Hire with a gap/reject polished candidate:** Hire with a bounded gap when fundamentals, ownership, learning, and safe reasoning are strong and the gap is trainable. Reject a polished candidate when they cannot explain their claimed work, correct false premises, implement a small solution, or reason about failure/correctness.

<a id="q-eval-ai-001-follow-ups"></a>

### Q-EVAL-AI-001 — Follow-up answers

1. **AI use and verification:** Ask which tasks the candidate delegates, what context they provide, and how they verify output. A credible routine includes source inspection, running code, behavior-based tests, security review, dependency/API verification, and human review of business semantics.
2. **Subtly wrong output story:** Require a concrete example: the claim, why it looked plausible, the evidence that exposed it, the correction, and the regression test/documentation update. Do not accept "I always double-check" without an example.
3. **Never delegate:** Production authorization, access-control decisions, secret handling, unreviewed destructive actions, business-rule ownership, and final correctness sign-off should remain accountable human/system controls. AI can assist analysis but cannot own accountability.
4. **Safe to merge:** Review diff and dependencies, verify source/API claims against current docs, run static checks and tests including edge/failure cases, inspect security/data movement, compare expected outputs, and obtain normal code-owner/CI approval. Passing generated tests alone is insufficient.
5. **Premise trap:** Select a premise from the answer bank, state it neutrally, and ask the candidate to explain what is wrong and what source/experiment they would check. Score the correction mechanism and calibration, not whether they memorize the bank.
6. **Perturbation:** Change one material fact—data volume, retry boundary, table size, cache state, version, or concurrency—and ask them to re-evaluate. Strong candidates update the design and explain why; reciters repeat the prior answer.
7. **Hedging versus calibration:** A calibrated candidate makes a best-supported claim, states assumptions and confidence, names a verification step, and changes position when evidence changes. Unproductive hedging avoids taking a position or identifying what would resolve uncertainty.

