# Data Engineering Interview Playbook

A continuously evolving, practical interview and evaluation playbook for experienced data engineers and adjacent engineering roles.

The playbook is designed for two complementary uses:

1. **Interviewer reference** — structured questions, progressive follow-ups, evaluation signals, and practical exercises.
2. **Learning reference** — detailed explanations, worked examples, implementation patterns, failure modes, and trade-offs.

## Start here

- [Playbook index](00-index/README.md) — navigate topics, question collections, and answer collections.
- [Organization and contribution rules](00-index/organization-and-linking-rules.md) — the canonical rules for adding, splitting, and linking content.
- [Topic coverage map](00-index/topic-coverage.md) — planned technical coverage and incremental progress.

## How the content is organized

Each topic has its own directory. Within a topic:

- `questions/` contains categorized interview questions. Keep a primary question and its related follow-ups together.
- `answers/` contains the detailed answer material. Questions link directly to their answer section or file, and answers link back to the originating question.
- Split answer files by meaningful subtopic when navigation or maintenance becomes difficult. Do not split merely to satisfy an arbitrary word count.

Question files are the interviewer's navigation surface. Answer files are the detailed technical reference. A question should not need to repeat its full answer, and an answer should never be an orphan without a question backlink.

## Initial topic map

| Topic | Directory |
|---|---|
| Advanced Python | [01-python](01-python/README.md) |
| SQL and databases | [02-sql](02-sql/README.md) |
| PySpark and Apache Spark | [03-pyspark](03-pyspark/README.md) |
| Snowflake | [04-snowflake](04-snowflake/README.md) |
| AWS and cloud data platforms | [05-aws-cloud](05-aws-cloud/README.md) |
| Data ingestion and frameworks | [06-data-ingestion](06-data-ingestion/README.md) |
| Streaming and messaging | [07-streaming](07-streaming/README.md) |
| Data formats and lakehouse | [08-lakehouse](08-lakehouse/README.md) |
| Data architecture and system design | [09-system-design](09-system-design/README.md) |
| GenAI and agentic data engineering | [10-genai](10-genai/README.md) |
| Practical coding and design challenges | [11-practical-challenges](11-practical-challenges/README.md) |
| Interview evaluation framework | [12-evaluation-framework](12-evaluation-framework/README.md) |

These are topic entry points, not a requirement to populate every topic immediately. Add substantive questions and answers incrementally.

## Current question bank

The first consolidated tranche contains **26 primary questions** with separate detailed answers across Python/testing, SQL, PySpark, Snowflake, S3/object storage, and data ingestion.

Start with the [master index](00-index/README.md) or review the [source inventory and migration notes](00-index/source-inventory.md). The inventory distinguishes recovered historical prompts from reconstructed and extended scenarios. The bank is intentionally marked as in progress; it is not claimed to be a complete archive of every prior conversation.

## Interview philosophy

Prioritize practical engineering judgment over memorized definitions. Strong questions probe whether a candidate can explain mechanisms, implement a sound solution, reason about scale and failure, test their work, understand trade-offs, and demonstrate ownership of decisions.

Assess the demonstrated capability rather than relying on years of experience or exact memorized wording. GenAI-assisted work should be evaluated on the candidate's ability to validate assumptions, test outputs, recognize limitations, and take responsibility for the result.

## Content quality

- Use clear English and technically precise explanations.
- Progress from the problem and underlying concepts to internals, implementation, examples, edge cases, failure handling, performance, and trade-offs.
- Include runnable or clearly scoped examples where practical.
- For SQL, provide schemas, sample data, expected output, and reasoning.
- For Python and PySpark, explain correctness, tests, edge cases, and operational implications.
- Distinguish documented behavior from assumptions and recommendations; call out version-specific behavior.
- Avoid shallow trivia, unexplained code, duplicate questions, and unsupported claims.

See the [organization and linking rules](00-index/organization-and-linking-rules.md) before adding or moving content.
