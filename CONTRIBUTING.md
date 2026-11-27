# Contributing

This guide describes the scope and quality expectations for contributions to the Data Engineering Interview Playbook. The detailed repository structure, question and answer formats, stable-ID conventions, and linking requirements are maintained in the [Organization and Linking Rules](00-index/organization-and-linking-rules.md), which is the canonical reference.

## Purpose and audience

The playbook serves two related audiences:

- **Interviewers** who need structured questions, progressive follow-ups, practical exercises, and evidence-based evaluation signals.
- **Practitioners** who want detailed explanations, examples, implementation guidance, and a deeper understanding of engineering trade-offs.

The central quality test is whether the material reveals genuine understanding of what an engineer builds. Prefer questions that require candidates to explain mechanisms, defend decisions, test assumptions, and reason about operational consequences.

## Contribution principles

### Technical depth

Useful contributions go beyond definitions. Where relevant, explain:

- The problem being solved and the underlying mechanism.
- How the behavior works internally.
- A practical implementation and a worked example.
- Edge cases, failure modes, recovery, and testing.
- Performance, scalability, resource use, and cost.
- Alternatives, trade-offs, and the conditions under which a design is appropriate.

Distinguish correctness from operational suitability. Identify assumptions, and call out version-specific behavior when it matters.

### Practical examples

Examples should be understandable and sufficiently complete to support independent learning.

- SQL exercises should include schema, representative data, expected output, and reasoning.
- Python examples should address correctness, edge cases, and meaningful tests.
- PySpark examples should explain execution behavior, data movement, partitioning, and resource implications where relevant.
- Distributed-system and ingestion scenarios should address retries, idempotency, consistency, recovery, and observability when those concerns apply.

Label illustrative code and assumptions clearly. Do not imply that a short example is production-ready when important operational concerns have been omitted.

### Interview usefulness

Questions should be clear enough to present to a candidate and rich enough to support progressive probing. Follow-ups should increase depth rather than restate the primary question. Answers should describe observable signals of weak, competent, and strong reasoning where useful.

Avoid trivia, duplicate questions, unexplained code, and claims that cannot be supported.

## Source provenance and consolidation

The repository is the maintained reference for consolidated playbook content. Some source material originated in earlier discussions in the ChatGPT project; a future contributor or tool may not have access to those discussions.

For that reason:

- Do not claim to have reviewed or recovered a source that is not actually available.
- Preserve useful original wording, examples, and follow-ups when source material is available.
- Distinguish recovered material from reconstructed, extended, or newly authored content when provenance could otherwise be unclear.
- Check the [source inventory](00-index/source-inventory.md) before making claims about historical coverage.
- Treat the checked-in repository as the current source of truth for its maintained content.

## Repository workflow

A typical contribution follows this sequence:

1. Review the relevant topic README, question collection, answer collection, and coverage entry.
2. Identify whether the proposed material is new, a useful extension, or a duplicate of existing content.
3. Add or revise a coherent question-and-answer pair.
4. Assign or preserve stable question IDs.
5. Add reciprocal links between the question and its detailed answer.
6. Update the topic README and coverage map when the change affects navigation or scope.
7. Review technical accuracy, examples, assumptions, duplication, and Markdown links.

Prefer small, complete topic increments over large batches of shallow placeholders. Preserve existing content and IDs when reorganizing files. When changing a shared file, review its latest version first so that concurrent edits are not overwritten.

## Before considering a contribution complete

- The question is understandable and has a clear competency being assessed.
- Follow-ups progress logically and add meaningful depth.
- The answer explains the reasoning, not just the final result.
- Examples and expected outputs are internally consistent.
- Relevant edge cases, tests, failure modes, and trade-offs are covered.
- Question and answer links work in both directions.
- Topic navigation and coverage information reflect the change.
- Historical or technical claims are not overstated.

For exact templates, ID conventions, file-splitting guidance, and link rules, use [Organization and Linking Rules](00-index/organization-and-linking-rules.md).
