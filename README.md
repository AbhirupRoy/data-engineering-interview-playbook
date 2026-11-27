# Data Engineering Interview Playbook

A practical interview and learning reference for experienced data engineers and adjacent engineering roles.

## Purpose

The playbook helps interviewers assess engineering judgment and gives practitioners a structured way to deepen their technical understanding.

**Guiding principle:** assess whether candidates understand what they build—not merely whether they can repeat definitions or accept generated answers without validation.

## How the playbook is organized

Each technical topic has its own directory with:
- `questions/` — candidate-facing prompts, context, constraints, and progressive follow-ups.
- `answers/` — detailed explanations, worked examples, implementation considerations, and evaluation signals.

Question entries link to their detailed answers, and answer sections link back to the originating questions. Stable question IDs support navigation as content evolves.

## Topics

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

## Start here

- [Master index](00-index/README.md) — question and answer navigation.
- [Contribution guide](CONTRIBUTING.md) — scope, quality expectations, and contribution workflow.
- [Organization and linking rules](00-index/organization-and-linking-rules.md) — canonical question, answer, ID, and linking conventions.
- [Topic coverage map](00-index/topic-coverage.md) — intended coverage and progress.
- [Source inventory](00-index/source-inventory.md) — source provenance and consolidation notes.

## Current status

The repository contains **45 primary questions across nine domains with substantive question collections**. This is a consolidated working inventory, not a claim that every historical chat prompt has been recovered verbatim. See the [source inventory](00-index/source-inventory.md) for provenance and remaining gaps.

## Content philosophy

Strong interview material probes mechanisms, implementation, testing, failure handling, scale, performance, trade-offs, and ownership. Explanations should be technically precise, practical, and supported by examples. See the canonical [organization and linking rules](00-index/organization-and-linking-rules.md) for the detailed content standard.
