# Organization and Linking Rules

This document is the canonical standard for creating, organizing, splitting, and maintaining playbook content.

## 1. Repository structure

Organize content by technical domain. Each topic has a README that acts as its local index. Create `questions/` and `answers/` directories when the first substantive content for that topic is added.

Recommended topic layout:

```text
01-python/
├── README.md
├── questions/
│   ├── 01-advanced-python-and-testing.md
│   └── 02-python-duck-typing.md
└── answers/
    ├── 01-advanced-python-and-testing-answers.md
    └── 02-python-duck-typing-answers.md
```

This is an illustrative pattern, not a mandate to create empty files. Use filenames that reflect the actual content. Keep topic numbering stable where practical; question IDs, not filenames, are the durable identifiers.

## 2. Question-first organization

- Put interview questions in categorized Markdown question files.
- Keep each primary question and its related progressive follow-ups together.
- Do not scatter a question's follow-ups across unrelated files.
- Keep the question statement concise enough to present to a candidate, while including necessary context, schema, constraints, or sample input.
- Add metadata such as difficulty, category, question type, and competencies assessed when it helps an interviewer.
- Every question entry must link directly to its detailed answer.
- Do not put the full detailed answer in the question file.

## 3. Stable question IDs

Assign each primary question a unique, permanent ID. Use a readable convention:

- `Q-PY-ADV-001` — advanced Python
- `Q-PY-TEST-001` — Python testing
- `Q-SQL-WIN-001` — SQL window functions
- `Q-SPARK-PERF-001` — Spark performance
- `Q-SF-CDC-001` — Snowflake CDC
- `Q-AWS-S3-001` — S3 and object storage
- `Q-ARCH-001` — architecture and system design

Use a short domain code, an optional subtopic code, and a zero-padded sequence. Choose a code that is understandable and consistent with the topic README.

Rules:

1. Never reuse an ID, even if a question is retired.
2. Do not renumber existing questions merely because a file is moved or sorted differently.
3. A materially distinct question receives its own ID.
4. Minor wording improvements do not require a new ID.
5. Follow-ups remain part of their parent question unless they become substantial standalone questions.

## 4. Question entry template

Use this structure as a starting point and omit fields that genuinely do not apply:

```markdown
<a id="q-py-adv-001"></a>

## Q-PY-ADV-001 — Mutable Default Arguments

**Difficulty:** Advanced  
**Category:** Python internals  
**Question type:** Conceptual + practical coding  
**Competencies:** Object references, mutability, debugging

**Primary question**

Consider the following function:

```python
def add_record(record, records=[]):
    records.append(record)
    return records
```

What happens when this function is called multiple times without explicitly passing `records`? Explain the behavior and show a safe implementation.

**Follow-up questions**

1. Why does the behavior persist across calls?
2. When are default argument expressions evaluated?
3. How does this differ from initializing an attribute inside `__init__`?
4. When is shared mutable state intentional, and how should it be managed?
5. How would you expose this bug through a test?

**Answer:** [Read the detailed answer](../answers/01-advanced-python-and-testing-answers.md#q-py-adv-001)
```

For coding or SQL questions, include a complete problem statement, input/output expectations, constraints, and schema/sample data as needed. Follow-ups should increase depth progressively rather than repeat the primary question.

## 5. Detailed answer organization

Answers live separately from question statements. An answer section must begin with the same question ID and link back to the question entry.

Example:

```markdown
<a id="q-py-adv-001"></a>

## Q-PY-ADV-001 — Mutable Default Arguments

[Back to question](../questions/01-advanced-python-and-testing.md#q-py-adv-001)

### 1. What problem is being tested?
...

### 2. Expected strong answer
...

### 3. Step-by-step example
...

### 4. Correct implementation
...

### 5. Edge cases, tests, and failure modes
...

### 6. Data engineering relevance
...

### 7. Follow-up answers
...

### 8. Evaluation signals
- **Weak:** ...
- **Competent:** ...
- **Strong:** ...
- **Exceptional:** ...

### 9. Red flags and misconceptions
...
```

Answer depth should be appropriate to the question. Do not mechanically force unrelated headings into every answer, but **every progressive follow-up and every challenge prompt in the question file must receive a direct, traceable answer** in the corresponding answer section.

For consistency:

1. Add a clearly labelled `### Follow-up answers` subsection to each answer section when the question has progressive follow-ups. Preserve the question file's numbering and order.
2. Answer each follow-up directly. A concise answer is acceptable when the main explanation already covers the detail; in that case, point to the exact answer subsection rather than repeating paragraphs.
3. Add a clearly labelled `### Challenge prompt answers` subsection when challenge prompts are present. Address each prompt in the same order and make the reasoning explicit.
4. Do not invent follow-ups or challenge prompts to fill a template. If the question has none, omit the corresponding subsection.
5. Treat the question file as the source of truth for prompt wording and order. If a prompt is revised, update its corresponding answer in the same change.
6. Keep the primary question ID, question-to-answer link, and answer-to-question backlink exact. A correct ID match alone is not enough if the answer discusses a different prompt.

The goal is complete coverage without duplicated prose: a reader should be able to move from any primary question, follow-up, or challenge prompt to its answer and back to the originating question.

## 6. Two-way linking is mandatory

For every primary question:

1. The question entry links to the exact answer heading or dedicated answer file.
2. The answer heading links back to the exact question anchor.
3. The question ID matches in both locations.
4. Links use relative paths so they work in the repository.
5. When moving or splitting files, update both directions and all affected topic indexes.

Prefer a direct heading anchor when several answers share one answer file. If an answer becomes large enough to deserve its own file, link directly to that file's question-ID heading.

## 7. When to split files

Split by meaningful subject boundaries, not arbitrary word counts.

- A small collection of closely related questions can share one question file and one answer file.
- Multiple related questions should remain together while the file is easy to navigate.
- Split a question collection when categories become hard to scan or maintain.
- Split an answer collection when explanations, examples, or code make it cumbersome to navigate.
- A question with unusually extensive implementation detail may receive a dedicated answer file.
- Keep a primary question and its progressive follow-ups together even if the answer is split into several files; make the links explicit.

After a split, preserve IDs, move content without loss, update backlinks and indexes, and check for broken or orphaned references.

## 8. Topic README responsibilities

Each topic README should provide:

- Scope and boundaries of the topic.
- Links to existing question files.
- Links to corresponding answer files or answer indexes.
- A brief coverage summary where useful.
- Any topic-specific conventions or prerequisites.

Update the topic README whenever a question or answer file is added, renamed, split, or retired. Update the master index only when topic navigation or top-level organization changes.

## 9. Content quality and technical rigor

- Explain why a behavior or design exists, not just what it is.
- Prefer practical engineering scenarios over definition-only trivia.
- Include examples with inputs, intermediate reasoning, and expected outputs.
- Explain edge cases, failure behavior, testing, performance, scalability, and trade-offs where relevant.
- Distinguish correctness from operational suitability.
- Be precise about distributed guarantees, retries, idempotency, transactions, consistency, and object-store semantics.
- Identify version-specific behavior and verify changing claims against authoritative documentation when necessary.
- Label assumptions and illustrative examples clearly.
- Do not present illustrative code as production-ready without discussing omitted operational concerns.

## 10. Consolidation and maintenance

When importing existing interview material:

1. Inventory the source material before changing it.
2. Identify duplicates and near-duplicates without discarding unique follow-ups or examples.
3. Merge only when the questions genuinely test the same concept.
4. Preserve valuable variants as follow-ups or separately identified questions when they test different reasoning.
5. Assign stable IDs.
6. Separate question statements from detailed answers.
7. Create and verify both-direction links.
8. Update topic and master indexes.
9. Check for duplicate IDs, broken links, missing answers, and orphaned answers.

Do not claim a migration or validation is complete until the repository content has actually been checked.



## 11. Explicit, stable Markdown anchors

GitHub heading slugs are generated from the complete heading text. A heading such as `## Q-PY-ADV-001 — Mutable Default Arguments` does not reliably produce the short fragment `#q-py-adv-001`.

To make question-ID links stable and independent of heading wording, add an explicit HTML anchor immediately before every primary question heading and every corresponding answer heading:

~~~markdown
<a id="q-py-adv-001"></a>

## Q-PY-ADV-001 — Mutable Default Arguments
~~~

Then use the exact lowercase ID fragment in both directions:

- From the question file: `../answers/01-advanced-python-and-testing-answers.md#q-py-adv-001`
- From the answer file: `../questions/01-advanced-python-and-testing.md#q-py-adv-001`

The anchor must be unique within its file, lowercase, and derived from the permanent question ID. Keep the visible heading text unchanged. Do not use an anchor for a non-question subheading unless there is a genuine cross-file link to it.

Before considering linking complete, verify all of the following:
1. The relative target file exists.
2. The target file contains the explicit anchor.
3. The question and answer use the same question ID.
4. Each question has exactly one corresponding answer section.
5. Each answer links back to exactly one question entry.
6. No internal link points to an obsolete filename or obsolete anchor.

GitHub's rendered view should be used to spot-check representative links after automated text/path checks.

## 12. Incremental workflow

Work in small, reviewable increments:

1. Choose one topic or subtopic.
2. Inspect existing material and its current structure.
3. Consolidate and categorize its questions.
4. Assign stable IDs.
5. Create or update the question file.
6. Create or update the detailed answer file.
7. Add and verify question-to-answer and answer-to-question links.
8. Update the topic README and coverage map.
9. Review technical accuracy, examples, and duplication before moving to the next topic.

Do not generate the entire playbook in one pass. Prefer complete, high-quality topic slices over a large set of shallow placeholders.


## 13. Automated repository checks

Before completing a contribution, run or perform equivalent checks for:

- Duplicate primary question IDs across all question files.
- A one-to-one match between primary question IDs and answer headings.
- Exactly one answer link per primary question, resolving to an existing file and explicit anchor.
- Exactly one backlink per answer section, resolving to the matching question file and anchor.
- Orphan answer headings and question entries without answers.
- Relative links in topic READMEs, the master index, and governance documents that resolve to existing files.
- Markdown code fences and tables that render correctly in GitHub.

A text-level link check does not prove that GitHub renders every anchor as expected. Spot-check representative rendered pages after automated checks. Record the scope of any validation honestly; do not imply CI or local tests ran when they did not.
